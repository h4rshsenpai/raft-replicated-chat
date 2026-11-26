#pragma once

#include "interfaces.hpp"

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace distchat {

struct SendResult {
    enum class Status {
        COMMITTED,
        DUPLICATE,
        NOT_OWNER,
        NO_QUORUM,
        INVALID_REQUEST,
        INTERNAL_ERROR
    };

    Status status = Status::INTERNAL_ERROR;
    uint64_t seq = 0;
    std::string msg_id;
    std::string room_id;
    std::string owner_hint;
    std::string detail;
    bool ack_dropped_simulated = false;
};

// Callback invoked to push a committed message to a connected client stream.
using DeliveryCallback = std::function<void(const LogRecord&)>;

// Core per-room sequencer, deduplicator, catch-up, and subscriber fan-out engine.
// Pure C++17 (no gRPC dependency) so it can be unit-tested standalone.
class RoomEngine {
public:
    RoomEngine(std::shared_ptr<ILogStore> log_store,
               std::shared_ptr<IConsensusModule> consensus,
               uint64_t drop_ack_every = 0);

    // Subscribe a connected client to `room_id`.
    // Immediately replays all committed messages with seq > last_seq via `cb`
    // before registering `cb` for live broadcasts, preventing gaps or duplicates.
    uint64_t subscribe_and_catchup(const std::string& room_id,
                                   const std::string& client_id,
                                   uint64_t last_seq,
                                   DeliveryCallback cb);

    // Remove a client subscription when its stream closes.
    void unsubscribe(const std::string& room_id, uint64_t subscriber_token);

    // Process an incoming client message:
    // 1. Verify ownership via IConsensusModule.
    // 2. Check deduplication cache/log via ILogStore (idempotent retry).
    // 3. Assign next per-room sequence number.
    // 4. Persist locally (fsync) + replicate to majority (2/3).
    // 5. Broadcast to all active room subscribers.
    // 6. Optionally simulate ACK drop for retry testing.
    SendResult handle_send(const std::string& room_id,
                           const std::string& client_id,
                           const std::string& msg_id,
                           const std::string& body);

    // Inspect current next sequence number for a room (for diagnostics/tests).
    uint64_t peek_next_seq(const std::string& room_id);

private:
    struct Subscriber {
        uint64_t token;
        std::string client_id;
        DeliveryCallback callback;
    };

    struct RoomState {
        std::mutex mu; // Serializes sequence assignment & log order per room
        uint64_t next_seq = 0; // Initialized lazily from ILogStore::get_last_seq
        bool seq_initialized = false;
        std::vector<Subscriber> subscribers;
    };

    std::shared_ptr<RoomState> get_or_create_room(const std::string& room_id);
    static int64_t now_ms();

    std::shared_ptr<ILogStore> log_store_;
    std::shared_ptr<IConsensusModule> consensus_;

    std::mutex rooms_mu_;
    std::unordered_map<std::string, std::shared_ptr<RoomState>> rooms_;

    std::atomic<uint64_t> next_sub_token_{1};
    std::atomic<uint64_t> ack_counter_{0};
    uint64_t drop_ack_every_{0};
};

} // namespace distchat
