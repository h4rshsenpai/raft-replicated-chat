#pragma once

#include "interfaces.hpp"

#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace distchat {

// Runnable baseline implementation of ILogStore using POSIX append-only files
// with fsync() per room. Teammate #3 can replace or extend this with batching
// and bounded LRU deduplication caches.
class FileLogStore : public ILogStore {
public:
    explicit FileLogStore(std::string data_dir);

    bool append_and_fsync(const LogRecord& record) override;
    std::vector<LogRecord> read_after_seq(const std::string& room_id,
                                          uint64_t last_seq) const override;
    uint64_t get_last_seq(const std::string& room_id) const override;
    std::optional<uint64_t> find_seq_by_msg_id(
        const std::string& room_id, const std::string& msg_id) const override;
    uint64_t get_current_epoch(const std::string& room_id) const override;

private:
    struct RoomLog {
        std::vector<LogRecord> records;
        std::unordered_map<std::string, uint64_t> msg_id_to_seq;
        uint64_t last_seq = 0;
        uint64_t max_epoch = 1;
    };

    void load_existing_logs();
    void load_room_file(const std::string& room_id, const std::string& path);
    std::string room_file_path(const std::string& room_id) const;
    static std::string sanitize_room_name(const std::string& room_id);

    std::string data_dir_;
    mutable std::mutex mu_;
    std::unordered_map<std::string, RoomLog> rooms_;
};

// Runnable single-owner stub of IConsensusModule for standalone testing of
// Divyansh's client-server, sequencer, and ACK-retry pipeline before Utkarsh's
// 3-server Raft-style consensus module is integrated.
class SingleOwnerConsensusStub : public IConsensusModule {
public:
    SingleOwnerConsensusStub(std::string server_id,
                             std::shared_ptr<ILogStore> log_store,
                             bool simulate_no_quorum = false);

    bool is_room_owner(const std::string& room_id) const override;
    std::string get_owner_hint(const std::string& room_id) const override;
    uint64_t current_epoch(const std::string& room_id) const override;
    CommitResult replicate_and_commit(const LogRecord& record) override;

    void set_simulate_no_quorum(bool v) { simulate_no_quorum_ = v; }

private:
    std::string server_id_;
    std::shared_ptr<ILogStore> log_store_;
    bool simulate_no_quorum_;
};

} // namespace distchat
