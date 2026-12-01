#include "room.h"
#include "channel.h"

#include <grpcpp/grpcpp.h>

#include <chrono>
#include <algorithm>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <syncstream>
#include <type_traits>
#include <utility>

namespace distchat {
namespace {

constexpr std::size_t max_room_requests = 1024;
constexpr std::size_t max_queued_peer_rpcs = 64;
constexpr std::chrono::milliseconds peer_rpc_timeout{200};
constexpr std::chrono::seconds peer_down_report_interval{10};
constexpr std::size_t max_subscriptions = 64;
constexpr std::size_t max_pending_sends = 64;
constexpr std::size_t replay_chunk = 32;

v1::ServerEvent request_error(v1::Error::Code code, const char* description,
                              const std::string& id = {}) {
    v1::ServerEvent event;
    event.mutable_error()->set_code(code);
    event.mutable_error()->set_description(description);
    if (id.size() <= max_identifier_bytes) {
        event.mutable_error()->set_message_id(id);
    }
    return event;
}

v1::ServerEvent acknowledgement(const v1::ChatMessage& message) {
    v1::ServerEvent event;
    event.mutable_ack()->set_message_id(message.message_id());
    event.mutable_ack()->set_room_seq(message.room_seq());
    return event;
}

std::array<std::string, 3> identifiers(const std::array<PeerAddress, 3>& members) {
    return {members[0].id, members[1].id, members[2].id};
}

std::string count(std::uint64_t value, std::string_view noun) {
    return std::to_string(value) + ' ' + std::string(noun) + (value == 1 ? "" : "s");
}

std::string range(std::uint64_t first, std::uint64_t last) {
    return first == last ? std::to_string(first) : std::to_string(first) + '-' + std::to_string(last);
}

std::string seconds(Raft::Clock::duration duration) {
    return seconds_text(duration);
}

RoleBadge badge(Role role, bool ready) {
    switch (role) {
    case Role::leader:
        return ready ? RoleBadge{"LEADER*", Tone::good} : RoleBadge{"LEADER", Tone::warn};
    case Role::candidate:
        return {"CANDIDATE", Tone::accent};
    case Role::follower:
        break;
    }
    return {"FOLLOWER", Tone::info};
}

// Messages vs NOOPs among log entries (first, last], 1-based log indices.
struct EntrySummary {
    std::uint64_t messages = 0;
    std::uint64_t noops = 0;
    std::uint64_t first_seq = 0;
    std::uint64_t last_seq = 0;
    const v1::LogEntry* only_message = nullptr;

    std::string text() const {
        std::string result = count(messages, "message");
        if (messages > 0) {
            result += " (seq " + range(first_seq, last_seq) + ")";
        }
        if (noops == 0) {
            return result;
        }
        return (messages == 0 ? "" : result + " + ") + count(noops, "NOOP");
    }
};

EntrySummary summarize(const std::vector<v1::LogEntry>& entries, std::uint64_t after,
                       std::uint64_t through) {
    EntrySummary summary;
    for (auto index = after + 1; index <= through && index <= entries.size(); ++index) {
        const auto& entry = entries[static_cast<std::size_t>(index - 1)];
        if (entry.kind() == v1::LogEntry::NOOP) {
            ++summary.noops;
            continue;
        }
        if (summary.messages++ == 0) {
            summary.first_seq = entry.message().room_seq();
        }
        summary.last_seq = entry.message().room_seq();
        summary.only_message = &entry;
    }
    if (summary.messages != 1) {
        summary.only_message = nullptr;
    }
    return summary;
}

// gRPC details are long chains; the last clause names the actual cause.
std::string short_cause(const grpc::Status& status) {
    const auto& detail = status.error_message();
    const auto separator = detail.rfind(": ");
    const auto cause = separator == std::string::npos ? detail : detail.substr(separator + 2);
    return cause + ", gRPC " + std::to_string(status.error_code());
}

}

Room::Room(const std::filesystem::path& wal_path, std::string id, std::string room_id,
           const std::array<PeerAddress, 3>& members, const ServerLog& log, BatchOptions batching)
    : room_id_(std::move(room_id)), wal_(wal_path),
      raft_(wal_, id, room_id_, identifiers(members), Raft::Clock::now(), std::random_device{}()),
      batching_(batching), id_(std::move(id)), log_(log) {
    batching_.validate();
    history_.synchronize(raft_.entries(), 0);
    publish_view();
    const auto& entries = raft_.entries();
    if (entries.empty()) {
        say("loaded WAL: empty (new room)");
    } else {
        say("loaded WAL: " + std::to_string(entries.size()) +
            (entries.size() == 1 ? " entry" : " entries") +
            " = " + summarize(entries, 0, entries.size()).text() +
            ", last entry term " + std::to_string(entries.back().term()) +
            "; commit point unknown until a leader confirms it");
    }
    for (const auto& member : members) {
        addresses_.emplace(member.id, member.address);
        if (member.id != id_) {
            stubs_.emplace(member.id, v1::ReplicationService::NewStub(
                make_channel(member.address)));
        }
    }
    for (auto& sender : senders_) {
        sender = std::jthread([this](std::stop_token stop) {
            try {
                send(stop);
            } catch (const std::exception& error) {
                fail(std::current_exception(), error.what());
            }
        });
    }
    worker_ = std::jthread([this](std::stop_token stop) { run(stop); });
}

Room::~Room() {
    stop();
}

void Room::stop() {
    worker_.request_stop();
    for (auto& sender : senders_) {
        sender.request_stop();
    }
    stop_pending(std::make_exception_ptr(std::runtime_error("Room is stopping")));
    incoming_.notify_all();
    outgoing_.notify_all();
    if (worker_.joinable()) {
        worker_.join();
    }
    for (auto& sender : senders_) {
        if (sender.joinable()) {
            sender.join();
        }
    }
}

template <typename Function>
auto Room::call(Function function) -> std::invoke_result_t<Function, Raft&> {
    using Result = std::invoke_result_t<Function, Raft&>;
    auto promise = std::make_shared<std::promise<Result>>();
    auto future = promise->get_future();
    {
        std::lock_guard lock(mutex_);
        if (stopping_) {
            throw std::runtime_error("Room is unavailable");
        }
        if (tasks_.size() >= max_room_requests) {
            throw std::overflow_error("Room request queue is full");
        }
        tasks_.push_back({
            [promise, function = std::move(function)](Raft& raft) {
                if constexpr (std::is_void_v<Result>) {
                    function(raft);
                    promise->set_value();
                } else {
                    promise->set_value(function(raft));
                }
            },
            [promise](std::exception_ptr error) { promise->set_exception(error); },
            true,
        });
    }
    incoming_.notify_one();
    return future.get();
}

v1::RoomInfo Room::info() {
    return call([this](Raft& raft) {
        const auto state = raft.status();
        v1::RoomInfo info;
        info.set_room_id(room_id_);
        info.set_leader_id(state.leader_id);
        if (!state.leader_id.empty()) {
            info.set_leader_address(addresses_.at(state.leader_id));
        }
        info.set_term(state.term);
        info.set_ready(state.ready);
        info.set_commit_index(state.commit_index);
        info.set_last_log_index(state.last_log_index);
        info.set_last_committed_room_seq(state.last_committed_seq);
        return info;
    });
}

v1::VoteResponse Room::vote(const v1::VoteRequest& request) {
    return call([request](Raft& raft) { return raft.receive_vote(request, Raft::Clock::now()); });
}

v1::AppendResponse Room::append(const v1::AppendRequest& request) {
    return call([request](Raft& raft) { return raft.receive_append(request, Raft::Clock::now()); });
}

v1::ServerEvent Room::owner_hint() const {
    const auto state = raft_.status();
    if (!state.leader_id.empty() && state.leader_id != id_) {
        v1::ServerEvent event;
        auto* redirect = event.mutable_redirect();
        redirect->set_leader_id(state.leader_id);
        redirect->set_leader_address(addresses_.at(state.leader_id));
        redirect->set_term(state.term);
        return event;
    }
    return request_error(v1::Error::NOT_READY, "Room has no ready owner; retry discovery");
}

std::shared_ptr<ChatSession> Room::open(const v1::Open& request) {
    return call([this, request](Raft& raft) {
        auto session = std::make_shared<ChatSession>(request.client_id());
        const auto reject = [&](v1::ServerEvent event, grpc::StatusCode code) {
            const auto description = event.has_error()
                ? event.error().description() : "Connect to the room owner";
            session->enqueue(std::move(event));
            session->finish({code, description});
            return session;
        };
        if (request.room_id() != room_id_) {
            return reject(request_error(v1::Error::UNKNOWN_ROOM, "Unknown room"),
                          grpc::StatusCode::NOT_FOUND);
        }
        if (request.client_id().empty() || request.client_id().size() > max_identifier_bytes) {
            return reject(request_error(v1::Error::INVALID_REQUEST, "Client ID must contain 1-128 bytes"),
                          grpc::StatusCode::INVALID_ARGUMENT);
        }
        if (!raft.status().ready) {
            return reject(owner_hint(), grpc::StatusCode::UNAVAILABLE);
        }
        if (request.after_seq() > history_.last_sequence()) {
            return reject(request_error(v1::Error::INVALID_CURSOR, "Cursor exceeds committed history"),
                          grpc::StatusCode::INVALID_ARGUMENT);
        }
        std::erase_if(subscriptions_, [](const auto& value) { return value.session->closed(); });
        if (subscriptions_.size() >= max_subscriptions) {
            return reject(request_error(v1::Error::RESOURCE_EXHAUSTED, "Room subscriber limit reached"),
                          grpc::StatusCode::RESOURCE_EXHAUSTED);
        }
        subscriptions_.push_back({session, request.after_seq() + 1, history_.last_sequence(), {}});
        v1::ServerEvent event;
        event.mutable_ready()->set_room_id(room_id_);
        session->enqueue(std::move(event));
        return session;
    });
}

void Room::submit(const std::shared_ptr<ChatSession>& session, const v1::ClientEvent& event) {
    call([this, session, event](Raft& raft) {
        const auto it = std::find_if(subscriptions_.begin(), subscriptions_.end(),
                                    [&](const auto& value) { return value.session == session; });
        if (it == subscriptions_.end() || session->closed()) {
            return;
        }
        if (!raft.status().ready) {
            session->enqueue(owner_hint());
            session->finish({grpc::StatusCode::UNAVAILABLE, "Room ownership changed"});
            return;
        }
        if (!event.has_send()) {
            session->enqueue(request_error(v1::Error::INVALID_REQUEST, "Expected Send after Open"));
            return;
        }
        const auto& send = event.send();
        if (send.message_id().empty() || send.message_id().size() > max_identifier_bytes ||
            send.payload().size() > Raft::max_message_bytes) {
            session->enqueue(request_error(v1::Error::INVALID_REQUEST,
                "Send requires a 1-128 byte ID and at most 16 KiB of payload", send.message_id()));
            return;
        }
        auto index = history_.find(session->client_id, send.message_id());
        if (!index) {
            for (std::size_t n = 0; n < proposals_.size(); ++n) {
                const auto& queued = proposals_[n];
                if (queued.client_id() == session->client_id && queued.message_id() == send.message_id()) {
                    if (queued.payload() != send.payload()) {
                        session->enqueue(request_error(v1::Error::ID_CONFLICT,
                            "Retry ID already belongs to a different payload", send.message_id()));
                        return;
                    }
                    index = raft.entries().size() + n + 1;
                    break;
                }
            }
        }
        if (index && *index <= raft.entries().size()) {
            const auto& original = raft.entries().at(*index - 1).message();
            if (original.payload() != send.payload()) {
                session->enqueue(request_error(v1::Error::ID_CONFLICT,
                    "Retry ID already belongs to a different payload", send.message_id()));
                return;
            }
            if (*index <= raft.status().commit_index) {
                session->enqueue(acknowledgement(original));
                return;
            }
        }
        if (!it->waiting.contains(send.message_id()) && it->waiting.size() >= max_pending_sends) {
            session->enqueue(request_error(v1::Error::RESOURCE_EXHAUSTED,
                "Session has too many unacknowledged sends; retry later", send.message_id()));
            return;
        }
        if (!index) {
            v1::ChatMessage message;
            message.set_room_id(room_id_);
            message.set_client_id(session->client_id);
            message.set_message_id(send.message_id());
            message.set_payload(send.payload());
            // Reserve enough for maximum-width indices, term, sequence and protobuf framing.
            const auto bytes = message.ByteSizeLong() + 64;
            if (proposal_bytes_ + bytes > BatchOptions::max_bytes) {
                flush_proposals();
            }
            if (proposals_.empty()) {
                batch_deadline_ = Raft::Clock::now() + batching_.max_wait;
            }
            proposals_.push_back(std::move(message));
            proposal_bytes_ += bytes;
            index = raft.entries().size() + proposals_.size();
        }
        it->waiting.emplace(send.message_id(), *index);
    });
}

void Room::flush_proposals() {
    if (proposals_.empty()) {
        return;
    }
    const auto first = raft_.propose_batch(proposals_, Raft::Clock::now());
    const auto last = raft_.entries().size();
    const auto summary = summarize(raft_.entries(), first - 1, last);
    say("batch: " + count(summary.messages, "message") + " -> log " + range(first, last) +
        ", seq " + range(summary.first_seq, summary.last_seq) + " (" +
        std::to_string(proposal_bytes_) + " B), replicating");
    std::ostringstream event;
    event << "node=" << id_ << " room=" << room_id_
          << " event=batch entries=" << proposals_.size() << " reserved_bytes=" << proposal_bytes_;
    log_.event(event.str());
    proposals_.clear();
    proposal_bytes_ = 0;
}

void Room::close(const std::shared_ptr<ChatSession>& session) {
    session->finish(grpc::Status::OK);
    output_drained();
}

void Room::output_drained() {
    {
        std::lock_guard lock(mutex_);
        if (stopping_) {
            return;
        }
        output_drained_ = true;
    }
    incoming_.notify_one();
}

void Room::pump_sessions() {
    const auto state = raft_.status();
    for (auto& subscription : subscriptions_) {
        auto& session = subscription.session;
        if (session->closed()) {
            continue;
        }
        if (!state.ready) {
            session->enqueue(owner_hint());
            session->finish({grpc::StatusCode::UNAVAILABLE, "Room ownership changed"});
            continue;
        }
        const auto live_start = std::max(subscription.replay_end, subscription.next_sequence - 1);
        if (history_.last_sequence() - live_start > ChatSession::capacity) {
            session->abort({grpc::StatusCode::RESOURCE_EXHAUSTED, "Slow client fell behind live delivery"});
            continue;
        }
        for (auto it = subscription.waiting.begin(); it != subscription.waiting.end();) {
            if (it->second <= state.commit_index) {
                session->enqueue(acknowledgement(raft_.entries().at(it->second - 1).message()));
                it = subscription.waiting.erase(it);
            } else {
                ++it;
            }
        }
        for (std::size_t count = 0; count < replay_chunk && session->space() > 0 &&
             subscription.next_sequence <= history_.last_sequence(); ++count) {
            v1::ServerEvent event;
            *event.mutable_message() = history_.at_sequence(subscription.next_sequence, raft_.entries());
            if (!session->enqueue(std::move(event))) {
                break;
            }
            ++subscription.next_sequence;
        }
    }
    std::erase_if(subscriptions_, [](const auto& value) { return value.session->closed(); });
}

void Room::close_sessions() {
    for (auto& subscription : subscriptions_) {
        subscription.session->abort({grpc::StatusCode::UNAVAILABLE, "Room is stopping"});
    }
    subscriptions_.clear();
}

void Room::stop_pending(std::exception_ptr error) {
    std::deque<Task> pending;
    {
        std::lock_guard lock(mutex_);
        stopping_ = true;
        pending.swap(tasks_);
    }
    for (auto& task : pending) {
        task.reject(error);
    }
}

void Room::fail(std::exception_ptr error, const char* description) {
    failed_.store(true);
    say(std::string("FATAL: ") + description + "; room stopped, server is exiting", Tone::bad);
    log_.event("node=" + id_ + " room=" + room_id_ + " fatal=" + description);
    stop_pending(error);
    incoming_.notify_all();
    outgoing_.notify_all();
}

void Room::say(std::string_view text, Tone tone) const {
    log_.room(room_id_, view_term_.load(), badge(view_role_.load(), view_ready_.load()), text, tone);
}

void Room::publish_view() {
    const auto state = raft_.status();
    view_term_.store(state.term);
    view_role_.store(state.role);
    view_ready_.store(state.ready);
}

void Room::observe(const RaftStatus& before) {
    const auto after = raft_.status();
    if (before.role == after.role && before.term == after.term &&
        before.leader_id == after.leader_id && before.ready == after.ready &&
        before.commit_index == after.commit_index) {
        return;
    }
    const auto now = Raft::Clock::now();
    {
        std::ostringstream event;
        event << "monotonic_ns=" << std::chrono::duration_cast<std::chrono::nanoseconds>(
                     now.time_since_epoch()).count()
              << " node=" << id_ << " room=" << room_id_ << " term=" << after.term
              << " role=" << role_name(after.role) << " leader=" << after.leader_id
              << " ready=" << after.ready << " commit_index=" << after.commit_index
              << " room_seq=" << after.last_committed_seq;
        log_.event(event.str());
    }
    publish_view();
    const auto attempts = [this] {
        return campaign_.elections == 1 ? std::string("first attempt")
                                        : std::to_string(campaign_.elections) + " attempts";
    };

    if (after.role == Role::candidate) {
        if (before.role != Role::candidate) {
            campaign_ = {true, 1, now, now};
            std::string peers;
            for (const auto& [peer, address] : addresses_) {
                if (peer != id_) {
                    peers += (peers.empty() ? "" : ", ") + peer;
                }
            }
            say("no leader heard within the election timeout -> election started, asking " +
                peers + " for votes");
        } else if (after.term > before.term) {
            ++campaign_.elections;
            if (now - campaign_.last_report >= peer_down_report_interval) {
                campaign_.last_report = now;
                say("still no majority: " + count(campaign_.elections - 1, "election") +
                    " failed in " + seconds(now - campaign_.start), Tone::warn);
            }
        }
    } else if (after.role == Role::leader && before.role != Role::leader) {
        say("won election by majority (" + attempts() + ") -> appended activation NOOP at log " +
            std::to_string(after.last_log_index), Tone::good);
        campaign_ = {};
    } else if (before.role == Role::leader && after.role == Role::follower) {
        say(after.term > before.term
                ? "stepped down: saw higher term " + std::to_string(after.term) +
                      "; no longer accepting clients"
                : std::string("stepped down: no majority heard for 1 s; no longer accepting clients"),
            Tone::warn);
    } else if (before.role == Role::candidate && after.role == Role::follower) {
        say("election abandoned after " + attempts() + ": " +
            (after.term > before.term
                 ? "another server is campaigning in higher term " + std::to_string(after.term)
                 : "another server won term " + std::to_string(after.term)));
        campaign_ = {};
    } else if (after.role == Role::follower && after.term > before.term && after.leader_id.empty()) {
        say("new term " + std::to_string(after.term) + " started by another server's election");
    }

    if (after.role == Role::follower && !after.leader_id.empty() &&
        after.leader_id != before.leader_id) {
        say("following " + after.leader_id);
    }

    if (after.ready && !before.ready) {
        const auto history = summarize(raft_.entries(), 0, after.commit_index);
        say("READY: activation NOOP at log " + std::to_string(after.commit_index) +
            " committed; history = " + history.text() + "; next seq " +
            std::to_string(after.last_committed_seq + 1) + "; accepting clients", Tone::good);
    } else if (after.commit_index > before.commit_index) {
        const auto summary = summarize(raft_.entries(), before.commit_index, after.commit_index);
        const auto span = range(before.commit_index + 1, after.commit_index);
        if (const auto* entry = summary.only_message; entry != nullptr && summary.noops == 0) {
            const auto& message = entry->message();
            say("committed seq " + std::to_string(message.room_seq()) + " from " + message.client_id() +
                " (msg " + message.message_id().substr(0, 8) + ", log " + span + ")");
        } else if (summary.messages == 0) {
            say("committed " + count(summary.noops, "NOOP") + " at log " + span +
                " (leader activation marker, not a chat message)");
        } else {
            // A restarted replica learns the commit point from the leader all at once.
            const bool catch_up = after.role == Role::follower && before.commit_index == 0;
            say(std::string(catch_up ? "caught up: " : "") + "committed log " + span + " = " +
                summary.text());
        }
    }
}

void Room::flush_outbound() {
    auto batch = raft_.take_outbound();
    if (batch.empty()) {
        return;
    }
    {
        std::lock_guard lock(outgoing_mutex_);
        if (requests_.size() + batch.size() > max_queued_peer_rpcs) {
            throw std::runtime_error("Peer RPC queue is full");
        }
        for (auto& request : batch) {
            requests_.push_back(std::move(request));
        }
    }
    outgoing_.notify_all();
}

void Room::run(std::stop_token stop) {
    while (!stop.stop_requested()) {
        std::optional<Task> task;
        {
            std::unique_lock lock(mutex_);
            const auto deadline = proposals_.empty() ? raft_.next_deadline()
                : std::min(raft_.next_deadline(), batch_deadline_);
            incoming_.wait_until(lock, stop, deadline,
                                 [this] { return stopping_ || output_drained_ || !tasks_.empty(); });
            if (stopping_ || stop.stop_requested()) {
                break;
            }
            if (!tasks_.empty()) {
                task = std::move(tasks_.front());
                tasks_.pop_front();
            }
            output_drained_ = false;
        }
        const auto before = raft_.status();
        try {
            if (task) {
                try {
                    task->run(raft_);
                } catch (const std::invalid_argument&) {
                    if (!task->external) {
                        throw;
                    }
                    task->reject(std::current_exception());
                }
                task.reset();
            }
            raft_.tick(Raft::Clock::now());
            if (!raft_.status().ready) {
                proposals_.clear();
                proposal_bytes_ = 0;
            } else if (proposals_.size() >= batching_.max_messages ||
                       (!proposals_.empty() && Raft::Clock::now() >= batch_deadline_)) {
                flush_proposals();
            }
            history_.synchronize(raft_.entries(), raft_.status().commit_index);
            observe(before);
            pump_sessions();
            flush_outbound();
        } catch (const std::exception& error) {
            const auto failure = std::current_exception();
            if (task) {
                task->reject(failure);
            }
            fail(failure, error.what());
            break;
        }
    }
    close_sessions();
}

void Room::record_peer_result(const std::string& peer, const grpc::Status& result) {
    enum class Report { none, unreachable, still_unreachable, reachable };
    auto report = Report::none;
    std::uint64_t failures = 0;
    Raft::Time since{};
    const auto now = Raft::Clock::now();
    {
        std::lock_guard lock(health_mutex_);
        auto& health = health_[peer];
        if (!result.ok()) {
            ++health.failures;
            if (!health.down) {
                health.down = true;
                health.since = health.last_report = now;
                report = Report::unreachable;
            } else if (now - health.last_report >= peer_down_report_interval) {
                health.last_report = now;
                report = Report::still_unreachable;
            }
        } else if (health.down) {
            report = Report::reachable;
        }
        failures = health.failures;
        since = health.since;
        if (report == Report::reachable) {
            health = {};
        }
    }
    if (report == Report::none) {
        return;
    }
    std::ostringstream event;
    event << "node=" << id_ << " room=" << room_id_ << " peer=" << peer;
    const auto down_ms = std::chrono::duration_cast<std::chrono::milliseconds>(now - since).count();
    if (report == Report::unreachable) {
        event << " event=peer_unreachable rpc_error=" << result.error_code()
              << " detail=" << result.error_message();
        say("peer " + peer + " unreachable (" + short_cause(result) + "); retrying every heartbeat",
            Tone::warn);
    } else if (report == Report::still_unreachable) {
        event << " event=peer_still_unreachable failures=" << failures << " down_ms=" << down_ms
              << " rpc_error=" << result.error_code();
        say("peer " + peer + " still unreachable after " + seconds(now - since) + " (" +
            count(failures, "failed RPC") + ")", Tone::warn);
    } else {
        event << " event=peer_reachable failures=" << failures << " down_ms=" << down_ms;
        say("peer " + peer + " reachable again after " + seconds(now - since) + " (" +
            count(failures, "failed RPC") + ")", Tone::good);
    }
    log_.event(event.str());
}

void Room::send(std::stop_token stop) {
    while (!stop.stop_requested()) {
        OutboundRpc rpc{};
        {
            std::unique_lock lock(outgoing_mutex_);
            outgoing_.wait(lock, stop, [this] { return failed_.load() || !requests_.empty(); });
            if (failed_.load() || stop.stop_requested()) {
                break;
            }
            rpc = std::move(requests_.front());
            requests_.pop_front();
        }
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + peer_rpc_timeout);
        std::optional<PeerReply> reply;
        grpc::Status result;
        auto& stub = stubs_.at(rpc.peer_id);
        if (const auto* request = std::get_if<v1::VoteRequest>(&rpc.request)) {
            v1::VoteResponse response;
            result = stub->RequestVote(&context, *request, &response);
            if (result.ok()) {
                reply = std::move(response);
            }
        } else {
            v1::AppendResponse response;
            result = stub->AppendEntries(&context, std::get<v1::AppendRequest>(rpc.request), &response);
            if (result.ok()) {
                reply = std::move(response);
            }
        }
        record_peer_result(rpc.peer_id, result);
        {
            std::lock_guard lock(mutex_);
            if (stopping_) {
                return;
            }
            tasks_.push_back({
                [peer = rpc.peer_id, serial = rpc.serial, reply = std::move(reply)](Raft& raft) {
                    raft.complete(peer, serial, reply, Raft::Clock::now());
                },
                [](std::exception_ptr) {},
                false,
            });
        }
        incoming_.notify_one();
    }
}

}
