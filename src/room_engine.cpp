#include "room_engine.hpp"

#include <chrono>
#include <utility>

namespace distchat {

RoomEngine::RoomEngine(std::shared_ptr<ILogStore> log_store,
                       std::shared_ptr<IConsensusModule> consensus,
                       uint64_t drop_ack_every)
    : log_store_(std::move(log_store)),
      consensus_(std::move(consensus)),
      drop_ack_every_(drop_ack_every) {}

int64_t RoomEngine::now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

std::shared_ptr<RoomEngine::RoomState> RoomEngine::get_or_create_room(
    const std::string& room_id) {
    std::lock_guard<std::mutex> lk(rooms_mu_);
    auto it = rooms_.find(room_id);
    if (it != rooms_.end()) {
        return it->second;
    }
    auto state = std::make_shared<RoomState>();
    rooms_.emplace(room_id, state);
    return state;
}

uint64_t RoomEngine::subscribe_and_catchup(const std::string& room_id,
                                           const std::string& client_id,
                                           uint64_t last_seq,
                                           DeliveryCallback cb) {
    auto room = get_or_create_room(room_id);
    std::lock_guard<std::mutex> lk(room->mu);

    // Replay missed committed messages under the room lock so no live broadcast
    // can race between catch-up and subscription registration.
    std::vector<LogRecord> missed = log_store_->read_after_seq(room_id, last_seq);
    for (const auto& rec : missed) {
        cb(rec);
    }

    uint64_t token = next_sub_token_.fetch_add(1, std::memory_order_relaxed);
    room->subscribers.push_back(Subscriber{token, client_id, std::move(cb)});
    return token;
}

void RoomEngine::unsubscribe(const std::string& room_id, uint64_t subscriber_token) {
    auto room = get_or_create_room(room_id);
    std::lock_guard<std::mutex> lk(room->mu);
    auto& subs = room->subscribers;
    for (auto it = subs.begin(); it != subs.end(); ++it) {
        if (it->token == subscriber_token) {
            subs.erase(it);
            break;
        }
    }
}

uint64_t RoomEngine::peek_next_seq(const std::string& room_id) {
    auto room = get_or_create_room(room_id);
    std::lock_guard<std::mutex> lk(room->mu);
    if (!room->seq_initialized) {
        room->next_seq = log_store_->get_last_seq(room_id) + 1;
        room->seq_initialized = true;
    }
    return room->next_seq;
}

SendResult RoomEngine::handle_send(const std::string& room_id,
                                   const std::string& client_id,
                                   const std::string& msg_id,
                                   const std::string& body) {
    SendResult res;
    res.room_id = room_id;
    res.msg_id = msg_id;

    if (room_id.empty() || client_id.empty() || msg_id.empty()) {
        res.status = SendResult::Status::INVALID_REQUEST;
        res.detail = "room_id, client_id, and msg_id must be non-empty";
        return res;
    }

    // 1. Ownership check (fail fast if this server is not the room sequencer).
    if (!consensus_->is_room_owner(room_id)) {
        res.status = SendResult::Status::NOT_OWNER;
        res.owner_hint = consensus_->get_owner_hint(room_id);
        res.detail = "Server is not owner for room: " + room_id;
        return res;
    }

    auto room = get_or_create_room(room_id);
    std::vector<DeliveryCallback> fanout_targets;
    LogRecord committed_record;

    {
        std::lock_guard<std::mutex> lk(room->mu);

        // Re-check ownership under lock in case failover happened concurrently.
        if (!consensus_->is_room_owner(room_id)) {
            res.status = SendResult::Status::NOT_OWNER;
            res.owner_hint = consensus_->get_owner_hint(room_id);
            res.detail = "Lost ownership during send";
            return res;
        }

        // 2. Deduplication check: if msg_id was already committed, return cached seq
        // without re-storing or re-delivering to other clients.
        if (auto existing_seq = log_store_->find_seq_by_msg_id(room_id, msg_id)) {
            res.status = SendResult::Status::DUPLICATE;
            res.seq = *existing_seq;
            res.detail = "Duplicate msg_id; already committed";
            if (drop_ack_every_ > 0) {
                uint64_t n = ack_counter_.fetch_add(1, std::memory_order_relaxed) + 1;
                if (n % drop_ack_every_ == 0) {
                    res.ack_dropped_simulated = true;
                }
            }
            return res;
        }

        // 3. Initialize sequence counter from durable log on first use (never reuse
        // a committed sequence number after failover or restart).
        if (!room->seq_initialized) {
            room->next_seq = log_store_->get_last_seq(room_id) + 1;
            room->seq_initialized = true;
        }

        committed_record.room_id = room_id;
        committed_record.seq = room->next_seq;
        committed_record.epoch = consensus_->current_epoch(room_id);
        committed_record.msg_id = msg_id;
        committed_record.sender_id = client_id;
        committed_record.body = body;
        committed_record.server_timestamp_ms = now_ms();

        // 4. Replicate to majority (2 of 3) and fsync before confirming.
        CommitResult commit = consensus_->replicate_and_commit(committed_record);
        if (commit.outcome == CommitOutcome::NOT_OWNER) {
            res.status = SendResult::Status::NOT_OWNER;
            res.owner_hint = commit.owner_hint;
            res.detail = commit.detail;
            return res;
        }
        if (commit.outcome == CommitOutcome::NO_QUORUM) {
            res.status = SendResult::Status::NO_QUORUM;
            res.detail = commit.detail.empty() ? "No majority quorum" : commit.detail;
            return res;
        }
        if (commit.outcome != CommitOutcome::COMMITTED) {
            res.status = SendResult::Status::INTERNAL_ERROR;
            res.detail = commit.detail;
            return res;
        }

        // Advance sequence counter only after durable commit succeeds.
        room->next_seq = committed_record.seq + 1;

        fanout_targets.reserve(room->subscribers.size());
        for (const auto& sub : room->subscribers) {
            fanout_targets.push_back(sub.callback);
        }
    }

    // 5. Deliver to all connected room subscribers outside the room lock
    // so slow client queues do not stall sequence assignment.
    for (const auto& cb : fanout_targets) {
        cb(committed_record);
    }

    res.status = SendResult::Status::COMMITTED;
    res.seq = committed_record.seq;
    res.detail = "Committed by majority";

    // 6. Failure-injection hook: optionally drop ACK to test client retries.
    if (drop_ack_every_ > 0) {
        uint64_t n = ack_counter_.fetch_add(1, std::memory_order_relaxed) + 1;
        if (n % drop_ack_every_ == 0) {
            res.ack_dropped_simulated = true;
        }
    }

    return res;
}

} // namespace distchat
