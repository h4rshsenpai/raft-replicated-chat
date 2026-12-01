#include "raft.h"
#include "test_support.h"

#include <array>
#include <deque>
#include <memory>
#include <set>

namespace {

using namespace distchat;
using namespace distchat::test;
using namespace std::chrono_literals;

const std::array<std::string, 3> members{"a", "b", "c"};

v1::VoteRequest vote(std::string candidate, std::uint64_t term,
                     std::uint64_t last_index = 0, std::uint64_t last_term = 0) {
    v1::VoteRequest request;
    request.set_room_id("general");
    request.set_candidate_id(std::move(candidate));
    request.set_term(term);
    request.set_last_log_index(last_index);
    request.set_last_log_term(last_term);
    return request;
}

v1::AppendRequest append(std::uint64_t term, std::uint64_t previous_index,
                         std::uint64_t previous_term, std::uint64_t commit) {
    v1::AppendRequest request;
    request.set_room_id("general");
    request.set_leader_id("b");
    request.set_term(term);
    request.set_prev_log_index(previous_index);
    request.set_prev_log_term(previous_term);
    request.set_leader_commit(commit);
    return request;
}

struct Node {
    std::unique_ptr<Wal> wal;
    std::unique_ptr<Raft> raft;
};

class Network {
public:
    explicit Network(std::string room = "general") : room(std::move(room)) {
        for (const auto& id : members) {
            restart(id);
        }
    }

    void restart(const std::string& id) {
        auto& node = nodes[id];
        node.raft.reset();
        node.wal.reset();
        node.wal = std::make_unique<Wal>(temporary.path / (id + ".wal"));
        node.raft = std::make_unique<Raft>(*node.wal, id, room, members, now,
                                         static_cast<std::uint32_t>(id[0]));
    }

    Raft& at(const std::string& id) { return *nodes.at(id).raft; }

    void isolate(const std::string& id) {
        for (const auto& other : members) {
            if (id != other) {
                blocked.insert({id, other});
                blocked.insert({other, id});
            }
        }
    }

    void pump() {
        std::deque<std::pair<std::string, OutboundRpc>> pending;
        const auto collect = [&] {
            for (const auto& [id, node] : nodes) {
                for (auto& rpc : node.raft->take_outbound()) {
                    pending.emplace_back(id, std::move(rpc));
                }
            }
        };
        collect();
        int delivered = 0;
        while (!pending.empty()) {
            check(++delivered < 1000, "Replication did not converge");
            auto [source, rpc] = std::move(pending.front());
            pending.pop_front();
            std::optional<PeerReply> reply;
            if (!blocked.contains({source, rpc.peer_id})) {
                if (const auto* request = std::get_if<v1::VoteRequest>(&rpc.request)) {
                    reply = at(rpc.peer_id).receive_vote(*request, now);
                } else {
                    reply = at(rpc.peer_id).receive_append(std::get<v1::AppendRequest>(rpc.request), now);
                }
            }
            at(source).complete(rpc.peer_id, rpc.serial, reply, now);
            collect();
        }
    }

    void elect(const std::string& id) {
        now = at(id).next_deadline();
        at(id).tick(now);
        pump();
        check(at(id).status().ready, "Elected leader failed to activate");
    }

    std::uint64_t propose(const std::string& id, const std::string& text) {
        auto value = message(0, 0, 0, text).message();
        value.set_room_id(room);
        value.set_message_id(text);
        return at(id).propose(value, now);
    }

    const std::string room;
    TempDirectory temporary;
    Raft::Time now{};
    std::map<std::string, Node> nodes;
    std::set<std::pair<std::string, std::string>> blocked;
};

void activation() {
    Network network;
    auto& a = network.at("a");
    network.now = a.next_deadline();
    a.tick(network.now);
    check(a.status().role == Role::candidate, "Timeout did not start an election");
    check(network.nodes.at("a").wal->state().hard_state.voted_for() == "a",
          "Candidate vote was not durable before RPC emission");
    auto requests = a.take_outbound();
    check(requests.size() == 2, "Election must contact both peers");
    const auto& rpc = requests.front();
    auto reply = network.at(rpc.peer_id).receive_vote(std::get<v1::VoteRequest>(rpc.request), network.now);
    a.complete(rpc.peer_id, rpc.serial, PeerReply{reply}, network.now);
    check(a.status().role == Role::leader && !a.status().ready,
          "Election alone must not make a room ready");
    check(a.entries().size() == 1 && a.entries()[0].kind() == v1::LogEntry::NOOP,
          "Leader did not durably append its activation NOOP");
    check(a.status().commit_index == 0, "Local append incorrectly counted as a quorum");
    expect_throw<std::runtime_error>([&] { network.propose("a", "too early"); });
    network.pump();
    check(a.status().ready && a.status().commit_index == 1, "Quorum did not activate leader");
    check(a.status().last_committed_seq == 0, "NOOP consumed a visible sequence");
}

void durable_votes() {
    TempDirectory temporary;
    const auto path = temporary.path / "a.wal";
    {
        Wal wal(path);
        wal.persist_hard_state(2, "a");
        wal.append(std::array{noop(1, 2)});
        Raft a(wal, "a", "general", members, {}, 1);
        check(!a.receive_vote(vote("c", 3, 100, 1), {}).vote_granted(),
              "Longer but older-term log won a vote");
        check(a.receive_vote(vote("b", 3, 1, 2), {}).vote_granted(), "Fresh candidate was rejected");
    }
    Wal wal(path);
    Raft a(wal, "a", "general", members, {}, 1);
    check(!a.receive_vote(vote("c", 3, 1, 2), {}).vote_granted(),
          "Restart allowed a second vote in the same term");
    check(a.receive_vote(vote("b", 3, 1, 2), {}).vote_granted(),
          "Repeated request for the same durable vote was rejected");
}

void majority_commit() {
    Network network;
    network.elect("a");
    network.isolate("a");
    const auto index = network.propose("a", "one");
    network.pump();
    check(network.at("a").status().commit_index < index, "Minority committed a message");
    network.blocked.erase({"a", "b"});
    network.blocked.erase({"b", "a"});
    network.now += 100ms;
    network.at("a").tick(network.now);
    network.pump();
    check(network.at("a").status().commit_index == index, "Two durable replicas did not commit");
    check(network.at("a").status().last_committed_seq == 1, "Visible sequence is incorrect");
    check(network.at("b").entries().back().message().payload() == "one",
          "Follower did not store the proposed message");
    network.restart("b");
    check(network.at("b").status().commit_index == 0, "Restart inferred commitment from local disk");
    network.now += 100ms;
    network.at("a").tick(network.now);
    network.pump();
    check(network.at("b").status().commit_index == index, "Restarted follower did not learn commitment");
}

void current_term_commit() {
    TempDirectory temporary;
    Wal a_wal(temporary.path / "a.wal");
    Wal b_wal(temporary.path / "b.wal");
    a_wal.persist_hard_state(1, "a");
    std::vector<v1::LogEntry> old_entries;
    for (std::uint64_t index = 1; index <= 33; ++index) {
        old_entries.push_back(message(index, 1, index, "old-" + std::to_string(index)));
    }
    a_wal.append(old_entries);
    Raft a(a_wal, "a", "general", members, {}, 1);
    Raft b(b_wal, "b", "general", members, {}, 2);
    const auto now = a.next_deadline();
    a.tick(now);
    for (const auto& rpc : a.take_outbound()) {
        if (rpc.peer_id == "b") {
            a.complete("b", rpc.serial,
                       PeerReply{b.receive_vote(std::get<v1::VoteRequest>(rpc.request), now)}, now);
        }
    }
    bool saw_old_prefix = false;
    for (int iteration = 0; iteration < 50 && !a.status().ready; ++iteration) {
        for (const auto& rpc : a.take_outbound()) {
            if (rpc.peer_id != "b") {
                continue;
            }
            const auto response = b.receive_append(std::get<v1::AppendRequest>(rpc.request), now);
            a.complete("b", rpc.serial, PeerReply{response}, now);
            if (response.success() && response.match_index() == 32) {
                saw_old_prefix = true;
                check(a.status().commit_index == 0,
                      "An old-term prefix was committed directly by a new leader");
            }
        }
    }
    check(saw_old_prefix, "Test did not exercise old-term majority replication");
    check(a.status().ready && a.status().commit_index == 34, "Activation did not commit inherited prefix");
    check(a.status().last_committed_seq == 33, "Inherited message sequences changed");
}

void heartbeat_prefix() {
    TempDirectory temporary;
    Wal wal(temporary.path / "a.wal");
    wal.persist_hard_state(1, "a");
    wal.append(std::array{message(1, 1, 1, "first"), message(2, 1, 2, "unproven")});
    Raft a(wal, "a", "general", members, {}, 1);
    const auto response = a.receive_append(append(2, 1, 1, 2), {});
    check(response.success() && response.match_index() == 1, "Heartbeat returned an unproven match");
    check(a.status().commit_index == 1, "Heartbeat committed an unrelated suffix");
    check(a.entries().size() == 2, "Heartbeat removed a matching local suffix");
}

void conflict_repair() {
    TempDirectory temporary;
    const auto path = temporary.path / "a.wal";
    {
        Wal wal(path);
        wal.persist_hard_state(1, "a");
        wal.append(std::array{message(1, 1, 1, "keep"), message(2, 1, 2, "old")});
        Raft a(wal, "a", "general", members, {}, 1);
        a.receive_append(append(2, 1, 1, 1), {});
        auto replacement = append(2, 1, 1, 3);
        *replacement.add_entries() = message(2, 2, 2, "replacement");
        *replacement.add_entries() = noop(3, 2);
        check(a.receive_append(replacement, {}).success(), "Valid suffix repair failed");
        auto committed_conflict = append(3, 0, 0, 0);
        *committed_conflict.add_entries() = message(1, 3, 1, "forbidden");
        expect_throw<std::runtime_error>([&] { a.receive_append(committed_conflict, {}); });
        check(a.entries()[0].message().payload() == "keep", "Committed entry was overwritten");
    }
    Wal wal(path);
    check(wal.state().entries.size() == 3 &&
              wal.state().entries[1].message().payload() == "replacement",
          "Repaired suffix was not durable");
}

void stale_owner() {
    Network network;
    network.elect("a");
    network.propose("a", "committed");
    network.pump();
    network.isolate("a");
    network.elect("b");
    const auto old_commit = network.at("a").status().commit_index;
    network.propose("a", "minority");
    network.propose("b", "majority");
    network.pump();
    check(network.at("a").status().commit_index == old_commit, "Old owner committed in a minority");
    network.blocked.clear();
    network.now += 100ms;
    network.at("b").tick(network.now);
    network.pump();
    check(network.at("a").status().role == Role::follower, "Old owner was not fenced");
    check(network.at("a").status().last_committed_seq == 2, "Catch-up lost a committed sequence");
    check(network.at("a").entries().back().message().payload() == "majority",
          "Minority's uncommitted message survived suffix repair");
    network.propose("b", "next");
    network.pump();
    check(network.at("b").status().last_committed_seq == 3, "New owner reused a committed sequence");
}

void no_majority() {
    Network network;
    network.elect("a");
    const auto committed = network.at("a").status().commit_index;
    network.isolate("a");
    network.now += 1001ms;
    network.at("a").tick(network.now);
    network.pump();
    check(!network.at("a").status().ready, "Isolated leader kept advertising readiness");
    check(network.at("a").status().commit_index == committed, "Commit advanced without a majority");
    expect_throw<std::runtime_error>([&] { network.propose("a", "unavailable"); });
}

void room_isolation() {
    Network general;
    Network spam("spam");
    general.elect("a");
    spam.elect("b");
    general.propose("a", "general-first");
    spam.propose("b", "spam-first");
    general.pump();
    spam.pump();
    const auto spam_before = spam.at("b").status();
    const auto spam_log = spam.at("b").entries();
    const auto general_commit = general.at("a").status().commit_index;
    general.isolate("a");
    general.elect("b");
    general.propose("a", "stale-owner");
    general.propose("b", "new-owner");
    general.pump();
    check(general.at("a").status().commit_index == general_commit,
          "Stale room owner committed without a majority");
    check(spam.at("b").status().ready &&
              spam.at("b").status().term == spam_before.term &&
              spam.at("b").status().commit_index == spam_before.commit_index &&
              spam.at("b").entries().size() == spam_log.size(),
          "Another room's election changed this room's owner or commitment");
    for (std::size_t i = 0; i < spam_log.size(); ++i) {
        check(spam.at("b").entries()[i].SerializeAsString() == spam_log[i].SerializeAsString(),
              "Another room's election changed this room's log");
    }
    auto foreign = vote("b", general.at("b").status().term + 100);
    foreign.set_room_id("spam");
    expect_throw<std::invalid_argument>([&] {
        general.at("b").receive_vote(foreign, general.now);
    });
    general.blocked.clear();
    general.now += 100ms;
    general.at("b").tick(general.now);
    general.pump();
    check(general.at("a").status().role == Role::follower &&
              general.at("a").status().last_committed_seq == 2 &&
              general.at("a").entries().back().message().payload() == "new-owner",
          "Returning room owner was not fenced and repaired");
    general.propose("b", "general-next");
    spam.propose("b", "spam-next");
    general.pump();
    spam.pump();
    check(general.at("b").status().last_committed_seq == 3 &&
              spam.at("b").status().last_committed_seq == 2 &&
              spam.at("b").entries().back().message().room_id() == "spam",
          "Independent rooms shared a sequence counter");
}

void batching() {
    Network network;
    network.elect("a");
    auto first = message(0, 0, 0, "batch-first").message();
    auto second = message(0, 0, 0, "batch-second").message();
    second.set_message_id("second");
    const auto before = network.at("a").status();
    const auto index = network.at("a").propose_batch(std::array{first, second}, network.now);
    check(index == before.last_log_index + 1 &&
              network.at("a").status().last_log_index == index + 1 &&
              network.at("a").status().commit_index == before.commit_index,
          "Local batch append acknowledged itself or assigned incorrect indices");
    network.pump();
    check(network.at("a").status().last_committed_seq == 2 &&
              network.at("b").entries().back().message().room_seq() == 2,
          "Batch replication lost ordered messages");
    const auto size = network.at("a").entries().size();
    second.set_room_id("another-room");
    expect_throw<std::invalid_argument>([&] {
        network.at("a").propose_batch(std::array{first, second}, network.now);
    });
    check(network.at("a").entries().size() == size, "Invalid batch persisted a partial prefix");
    network.restart("b");
    check(network.at("b").entries().size() == size, "Batch was not durable on its follower");
}

void malformed_and_stale() {
    Network network;
    auto invalid = vote("outsider", 100);
    expect_throw<std::invalid_argument>([&] { network.at("a").receive_vote(invalid, {}); });
    check(network.at("a").status().term == 0, "Unknown member changed term");
    auto request = append(1, 0, 0, 0);
    *request.add_entries() = message(2, 1, 1, "gap");
    expect_throw<std::invalid_argument>([&] { network.at("a").receive_append(request, {}); });
    network.elect("a");
    v1::AppendResponse stale;
    stale.set_term(network.at("a").status().term);
    stale.set_success(true);
    stale.set_match_index(100);
    const auto commit = network.at("a").status().commit_index;
    network.at("a").complete("b", 999999, PeerReply{stale}, network.now);
    check(network.at("a").status().commit_index == commit, "Stale response advanced commitment");
    const auto before = network.at("a").status().last_log_index;
    auto oversized = message(0, 0, 0, std::string(Raft::max_message_bytes + 1, 'x')).message();
    oversized.set_message_id("oversized");
    expect_throw<std::invalid_argument>([&] {
        network.at("a").propose(oversized, network.now);
    });
    check(network.at("a").status().last_log_index == before,
          "Oversized message consumed a log index");
    auto maximum = message(0, 0, 0, std::string(Raft::max_message_bytes, 'x')).message();
    maximum.set_message_id("maximum");
    network.at("a").propose(maximum, network.now);
    auto requests = network.at("a").take_outbound();
    check(!requests.empty(), "Proposal did not emit replication requests");
    v1::AppendResponse impossible;
    impossible.set_term(network.at("a").status().term);
    impossible.set_success(true);
    impossible.set_match_index(network.at("a").status().last_log_index + 1);
    expect_throw<std::invalid_argument>([&] {
        network.at("a").complete(requests.front().peer_id, requests.front().serial,
                                 PeerReply{impossible}, network.now);
    });
    check(network.at("a").status().commit_index == commit,
          "Unrequested peer acknowledgment counted toward a quorum");
    stale.set_term(network.at("a").status().term + 1);
    network.at("a").complete("b", 999999, PeerReply{stale}, network.now);
    check(network.at("a").status().role == Role::follower, "Higher term in a stale response was ignored");
}

void storage_failure() {
    TempDirectory temporary;
    const auto path = temporary.path / "a.wal";
    Wal wal(path);
    Raft a(wal, "a", "general", members, {}, 1);
    {
        FileSizeLimit limit(static_cast<rlim_t>(std::filesystem::file_size(path)));
        expect_throw<std::system_error>([&] { a.receive_vote(vote("b", 1), {}); });
    }
    check(wal.state().hard_state.current_term() == 0, "Failed hard-state write granted a term");
    check(a.take_outbound().empty(), "Failed persistence emitted a protocol promise");
    expect_throw<std::runtime_error>([&] { a.receive_vote(vote("b", 1), {}); });
}

}

int main(int argc, char** argv) {
    const std::array<TestCase, 12> cases{{
        {"activation", activation},
        {"durable_votes", durable_votes},
        {"majority_commit", majority_commit},
        {"current_term_commit", current_term_commit},
        {"heartbeat_prefix", heartbeat_prefix},
        {"conflict_repair", conflict_repair},
        {"stale_owner", stale_owner},
        {"no_majority", no_majority},
        {"room_isolation", room_isolation},
        {"batching", batching},
        {"malformed_and_stale", malformed_and_stale},
        {"storage_failure", storage_failure},
    }};
    return run_tests(argc, argv, cases);
}
