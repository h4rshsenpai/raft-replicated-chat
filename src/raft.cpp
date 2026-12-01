#include "raft.h"

#include <algorithm>
#include <limits>
#include <stdexcept>
#include <utility>

namespace distchat {
namespace {

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::invalid_argument(message);
    }
}

std::uint64_t increment(std::uint64_t value) {
    if (value == std::numeric_limits<std::uint64_t>::max()) {
        throw std::overflow_error("Raft term, index or sequence exhausted");
    }
    return value + 1;
}

}

const char* role_name(Role role) {
    switch (role) {
    case Role::follower: return "follower";
    case Role::candidate: return "candidate";
    case Role::leader: return "leader";
    }
    throw std::logic_error("Unknown Raft role");
}

Raft::Raft(Wal& wal, std::string id, std::string room_id,
           std::array<std::string, 3> members, Time now,
           std::uint32_t seed, RaftTiming timing)
    : wal_(wal), id_(std::move(id)), room_id_(std::move(room_id)),
      timing_(timing), random_(seed) {
    require(!id_.empty() && !room_id_.empty() && room_id_.size() <= 64,
            "Server and room IDs must be nonempty");
    std::set<std::string> unique(members.begin(), members.end());
    require(unique.size() == 3 && unique.contains(id_), "Membership must contain self and two distinct peers");
    for (const auto& member : members) {
        require(!member.empty() && member.size() <= 64, "Invalid server ID");
        if (member != id_) {
            peers_.emplace(member, Progress{});
        }
    }
    require(timing_.heartbeat.count() > 0 && timing_.election_min > timing_.heartbeat * 3 &&
                timing_.election_max >= timing_.election_min,
            "Invalid heartbeat or election interval");
    std::uint64_t sequence = 0;
    for (const auto& entry : entries()) {
        if (entry.kind() == v1::LogEntry::MESSAGE) {
            validate_message(entry.message());
            require(entry.message().room_seq() == increment(sequence),
                    "Recovered room message sequence has a gap");
            sequence = entry.message().room_seq();
        }
    }
    reset_election(now);
}

void Raft::validate_identity(const std::string& room, const std::string& sender) const {
    require(room == room_id_, "Unknown room");
    require(sender == id_ || peers_.contains(sender), "Unknown cluster member");
}

void Raft::validate_message(const v1::ChatMessage& message) const {
    require(message.room_id() == room_id_, "Message belongs to another room");
    require(!message.client_id().empty() && message.client_id().size() <= max_identifier_bytes &&
                !message.message_id().empty() && message.message_id().size() <= max_identifier_bytes,
            "Message identifiers must contain 1-128 bytes");
    require(message.payload().size() <= max_message_bytes, "Message exceeds 16 KiB");
}

std::uint64_t Raft::term_at(std::uint64_t index) const {
    return index == 0 ? 0 : entries().at(static_cast<std::size_t>(index - 1)).term();
}

std::uint64_t Raft::sequence_at(std::uint64_t index) const {
    while (index > 0) {
        const auto& entry = entries().at(static_cast<std::size_t>(index - 1));
        if (entry.kind() == v1::LogEntry::MESSAGE) {
            return entry.message().room_seq();
        }
        --index;
    }
    return 0;
}

void Raft::reset_election(Time now) {
    std::uniform_int_distribution<std::int64_t> delay(timing_.election_min.count(),
                                                    timing_.election_max.count());
    election_deadline_ = now + std::chrono::milliseconds(delay(random_));
}

void Raft::step_down(std::uint64_t new_term, Time now) {
    if (new_term > term()) {
        wal_.persist_hard_state(new_term, "");
    }
    role_ = Role::follower;
    leader_id_.clear();
    activation_index_ = 0;
    votes_.clear();
    outbound_.clear();
    for (auto& [id, progress] : peers_) {
        progress = Progress{};
    }
    reset_election(now);
}

void Raft::start_election(Time now) {
    wal_.persist_hard_state(increment(term()), id_);
    role_ = Role::candidate;
    leader_id_.clear();
    activation_index_ = 0;
    votes_ = {id_};
    outbound_.clear();
    reset_election(now);
    for (auto& [peer, progress] : peers_) {
        progress = Progress{};
        progress.serial = serial_ = increment(serial_);
        progress.voting = true;
        v1::VoteRequest request;
        request.set_room_id(room_id_);
        request.set_candidate_id(id_);
        request.set_term(term());
        request.set_last_log_index(last_index());
        request.set_last_log_term(term_at(last_index()));
        outbound_.push_back({peer, progress.serial, std::move(request)});
    }
}

void Raft::become_leader(Time now) {
    role_ = Role::leader;
    leader_id_ = id_;
    outbound_.clear();
    last_quorum_ = now;
    activation_index_ = increment(last_index());
    for (auto& [id, progress] : peers_) {
        progress = Progress{};
        progress.next_index = activation_index_;
    }
    v1::LogEntry entry;
    entry.set_log_index(activation_index_);
    entry.set_term(term());
    entry.set_kind(v1::LogEntry::NOOP);
    wal_.append(std::array{entry});
    replicate(now);
}

void Raft::tick(Time now) {
    if (role_ == Role::leader) {
        if (now >= last_quorum_ + timing_.election_max) {
            step_down(term(), now);
        } else if (now >= heartbeat_deadline_) {
            replicate(now);
        }
    } else if (now >= election_deadline_) {
        start_election(now);
    }
}

v1::VoteResponse Raft::receive_vote(const v1::VoteRequest& request, Time now) {
    validate_identity(request.room_id(), request.candidate_id());
    require(request.term() > 0 && request.last_log_term() <= request.term() &&
                ((request.last_log_index() == 0) == (request.last_log_term() == 0)),
            "Invalid vote term or log metadata");
    if (request.term() > term()) {
        step_down(request.term(), now);
    }
    v1::VoteResponse response;
    response.set_term(term());
    if (request.term() < term()) {
        return response;
    }
    const auto& voted_for = wal_.state().hard_state.voted_for();
    const bool fresh = request.last_log_term() > term_at(last_index()) ||
        (request.last_log_term() == term_at(last_index()) && request.last_log_index() >= last_index());
    if (fresh && (voted_for.empty() || voted_for == request.candidate_id())) {
        wal_.persist_hard_state(term(), request.candidate_id());
        reset_election(now);
        response.set_vote_granted(true);
    }
    return response;
}

v1::AppendResponse Raft::receive_append(const v1::AppendRequest& request, Time now) {
    validate_identity(request.room_id(), request.leader_id());
    require(request.ByteSizeLong() <= max_rpc_bytes, "Replication request exceeds 1 MiB");
    require(request.term() > 0 && request.prev_log_term() <= request.term() &&
                ((request.prev_log_index() == 0) == (request.prev_log_term() == 0)),
            "Invalid append term or predecessor metadata");
    auto index = request.prev_log_index();
    auto previous_term = request.prev_log_term();
    for (const auto& entry : request.entries()) {
        require(entry.log_index() == increment(index) && entry.term() > 0 &&
                    entry.term() >= previous_term && entry.term() <= request.term(),
                "Append entries have inconsistent indices or terms");
        require((entry.kind() == v1::LogEntry::MESSAGE && entry.has_message()) ||
                    (entry.kind() == v1::LogEntry::NOOP && !entry.has_message()),
                "Invalid replicated entry kind");
        if (entry.has_message()) {
            validate_message(entry.message());
        }
        index = entry.log_index();
        previous_term = entry.term();
    }
    if (request.term() > term()) {
        step_down(request.term(), now);
    }
    v1::AppendResponse response;
    response.set_term(term());
    if (request.term() < term()) {
        return response;
    }
    if (role_ != Role::follower) {
        step_down(term(), now);
    }
    leader_id_ = request.leader_id();
    reset_election(now);
    if (request.prev_log_index() > last_index() ||
        term_at(request.prev_log_index()) != request.prev_log_term()) {
        return response;
    }

    auto sequence = sequence_at(request.prev_log_index());
    for (const auto& entry : request.entries()) {
        if (entry.has_message()) {
            require(entry.message().room_seq() == increment(sequence), "Replicated message sequence has a gap");
            sequence = entry.message().room_seq();
        }
    }
    int first_new = request.entries_size();
    for (int i = 0; i < request.entries_size(); ++i) {
        const auto& entry = request.entries(i);
        if (entry.log_index() > last_index()) {
            first_new = i;
            break;
        }
        if (term_at(entry.log_index()) != entry.term()) {
            if (entry.log_index() <= commit_index_) {
                throw std::runtime_error("Leader attempted to overwrite a committed log entry");
            }
            wal_.truncate_from(entry.log_index(), commit_index_);
            first_new = i;
            break;
        }
        if (entries()[static_cast<std::size_t>(entry.log_index() - 1)].SerializeAsString() !=
            entry.SerializeAsString()) {
            throw std::runtime_error("Equal log index and term contain conflicting data");
        }
    }
    if (first_new < request.entries_size()) {
        std::vector<v1::LogEntry> suffix;
        for (int i = first_new; i < request.entries_size(); ++i) {
            suffix.push_back(request.entries(i));
        }
        wal_.append(suffix);
    }
    const auto matched = request.prev_log_index() + static_cast<std::uint64_t>(request.entries_size());
    apply_commit(std::min(request.leader_commit(), matched));
    response.set_success(true);
    response.set_match_index(matched);
    return response;
}

void Raft::apply_commit(std::uint64_t index) {
    for (auto next = commit_index_ + 1; next <= index; ++next) {
        const auto& entry = entries().at(static_cast<std::size_t>(next - 1));
        if (entry.has_message()) {
            if (entry.message().room_seq() != increment(committed_seq_)) {
                throw std::runtime_error("Committed message sequence is not consecutive");
            }
            committed_seq_ = entry.message().room_seq();
        }
        commit_index_ = next;
    }
}

bool Raft::advance_commit() {
    std::array<std::uint64_t, 3> replicated{last_index(), 0, 0};
    std::size_t position = 1;
    for (const auto& [id, progress] : peers_) {
        replicated[position++] = progress.match_index;
    }
    std::sort(replicated.begin(), replicated.end());
    const auto majority_index = replicated[1];
    if (majority_index > commit_index_ && term_at(majority_index) == term()) {
        apply_commit(majority_index);
        return true;
    }
    return false;
}

void Raft::emit_append(const std::string& peer) {
    auto& progress = peers_.at(peer);
    if (progress.serial != 0) {
        return;
    }
    v1::AppendRequest request;
    request.set_room_id(room_id_);
    request.set_leader_id(id_);
    request.set_term(term());
    request.set_prev_log_index(progress.next_index - 1);
    request.set_prev_log_term(term_at(progress.next_index - 1));
    request.set_leader_commit(commit_index_);
    for (auto index = progress.next_index;
         index <= last_index() && request.entries_size() < max_append_entries; ++index) {
        *request.add_entries() = entries()[static_cast<std::size_t>(index - 1)];
        if (request.ByteSizeLong() > max_rpc_bytes) {
            request.mutable_entries()->RemoveLast();
            if (request.entries().empty()) {
                throw std::runtime_error("Stored entry exceeds replication size limit");
            }
            break;
        }
    }
    progress.serial = serial_ = increment(serial_);
    progress.voting = false;
    progress.sent_last_index = request.prev_log_index() +
        static_cast<std::uint64_t>(request.entries_size());
    outbound_.push_back({peer, progress.serial, std::move(request)});
}

void Raft::replicate(Time now) {
    heartbeat_deadline_ = now + timing_.heartbeat;
    for (const auto& [peer, progress] : peers_) {
        emit_append(peer);
    }
}

void Raft::complete(const std::string& peer, std::uint64_t serial,
                    const std::optional<PeerReply>& reply, Time now) {
    require(peers_.contains(peer), "Response came from an unknown peer");
    if (reply) {
        const auto reply_term = std::visit([](const auto& value) { return value.term(); }, *reply);
        if (reply_term > term()) {
            step_down(reply_term, now);
            return;
        }
    }
    auto& progress = peers_.at(peer);
    if (serial != progress.serial || progress.serial == 0) {
        return;
    }
    progress.serial = 0;
    if (!reply) {
        return;
    }
    if (progress.voting && role_ == Role::candidate) {
        require(std::holds_alternative<v1::VoteResponse>(*reply), "Unexpected response type for vote");
        const auto& response = std::get<v1::VoteResponse>(*reply);
        if (response.term() == term() && response.vote_granted()) {
            votes_.insert(peer);
            if (votes_.size() >= 2) {
                become_leader(now);
            }
        }
    } else if (!progress.voting && role_ == Role::leader) {
        require(std::holds_alternative<v1::AppendResponse>(*reply), "Unexpected response type for append");
        const auto& response = std::get<v1::AppendResponse>(*reply);
        if (response.term() != term()) {
            return;
        }
        last_quorum_ = now;
        if (response.success()) {
            require(response.match_index() == progress.sent_last_index &&
                        response.match_index() <= last_index(),
                    "Peer acknowledged an unrequested log index");
            progress.match_index = std::max(progress.match_index, response.match_index());
            progress.next_index = increment(progress.match_index);
            if (advance_commit()) {
                replicate(now);
            } else if (progress.match_index < last_index()) {
                emit_append(peer);
            }
        } else {
            if (progress.next_index <= progress.match_index + 1) {
                throw std::runtime_error("Peer rejected a previously proven log prefix");
            }
            --progress.next_index;
            emit_append(peer);
        }
    }
}

std::uint64_t Raft::propose(const v1::ChatMessage& message, Time now) {
    return propose_batch(std::span(&message, 1), now);
}

std::uint64_t Raft::propose_batch(std::span<const v1::ChatMessage> messages, Time now) {
    if (!ready()) {
        throw std::runtime_error("Room has no ready leader");
    }
    require(!messages.empty() && messages.size() <= max_append_entries, "Batch requires 1-32 messages");
    std::vector<v1::LogEntry> batch;
    auto sequence = sequence_at(last_index());
    auto index = last_index();
    for (const auto& message : messages) {
        validate_message(message);
        v1::LogEntry entry;
        entry.set_log_index(index = increment(index));
        entry.set_term(term());
        entry.set_kind(v1::LogEntry::MESSAGE);
        *entry.mutable_message() = message;
        entry.mutable_message()->set_room_seq(sequence = increment(sequence));
        batch.push_back(std::move(entry));
    }
    wal_.append(batch);
    replicate(now);
    return batch.front().log_index();
}

RaftStatus Raft::status() const {
    return {role_, term(), leader_id_, commit_index_, last_index(), committed_seq_, ready()};
}

Raft::Time Raft::next_deadline() const {
    return role_ == Role::leader
        ? std::min(heartbeat_deadline_, last_quorum_ + timing_.election_max)
        : election_deadline_;
}

std::vector<OutboundRpc> Raft::take_outbound() {
    return std::exchange(outbound_, {});
}

}
