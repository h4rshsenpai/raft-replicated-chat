#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace distchat {

// Canonical in-memory representation of a sequenced chat message.
struct LogRecord {
    std::string room_id;
    uint64_t seq = 0;
    uint64_t epoch = 1;
    std::string msg_id;
    std::string sender_id;
    std::string body;
    int64_t server_timestamp_ms = 0;
};

enum class CommitOutcome {
    COMMITTED,
    NOT_OWNER,
    NO_QUORUM,
    STORAGE_ERROR
};

struct CommitResult {
    CommitOutcome outcome = CommitOutcome::STORAGE_ERROR;
    uint64_t committed_seq = 0;
    std::string owner_hint;
    std::string detail;
};

// ============================================================================
// Interface for Teammate #3: Append-Only Log Backup & Deduplication Cache
// ============================================================================
class ILogStore {
public:
    virtual ~ILogStore() = default;

    // Append a record to the room's log file and call fsync() before returning.
    // Must be thread-safe per room (or internally synchronized).
    virtual bool append_and_fsync(const LogRecord& record) = 0;

    // Return all committed records for `room_id` with seq > `last_seq`,
    // ordered by ascending `seq`. Used for client reconnection catch-up.
    virtual std::vector<LogRecord> read_after_seq(const std::string& room_id,
                                                  uint64_t last_seq) const = 0;

    // Highest sequence number durably saved for `room_id` (0 if empty).
    virtual uint64_t get_last_seq(const std::string& room_id) const = 0;

    // Deduplication lookup: if `msg_id` was already committed in `room_id`,
    // returns its assigned sequence number; otherwise std::nullopt.
    virtual std::optional<uint64_t> find_seq_by_msg_id(
        const std::string& room_id, const std::string& msg_id) const = 0;

    // Highest epoch seen for `room_id` (for fencing stale leaders).
    virtual uint64_t get_current_epoch(const std::string& room_id) const = 0;
};

// ============================================================================
// Interface for Utkarsh: Consensus, Replication & Failover Routine
// ============================================================================
class IConsensusModule {
public:
    virtual ~IConsensusModule() = default;

    // Returns true if this server currently owns `room_id` as sequencer.
    virtual bool is_room_owner(const std::string& room_id) const = 0;

    // Returns address (e.g., "10.0.0.2:50051") of current known owner if known.
    virtual std::string get_owner_hint(const std::string& room_id) const = 0;

    // Returns current fencing epoch for `room_id`.
    virtual uint64_t current_epoch(const std::string& room_id) const = 0;

    // Replicates `record` to peer servers and waits until a majority (2 of 3:
    // owner + at least 1 follower) have fsynced it to disk.
    virtual CommitResult replicate_and_commit(const LogRecord& record) = 0;
};

} // namespace distchat
