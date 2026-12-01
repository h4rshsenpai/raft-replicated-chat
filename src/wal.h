#pragma once

#include "chat.pb.h"
#include "file_io.h"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <span>
#include <string>
#include <vector>

namespace distchat {

struct RecoveredState {
    v1::HardState hard_state;
    std::vector<v1::LogEntry> entries;
    std::uint64_t repaired_tail_bytes = 0;
};

// One room worker owns a WAL. Stored entries are not necessarily committed.
class Wal {
public:
    static constexpr std::size_t max_record_bytes = 1024 * 1024;

    enum class Access { read_write, read_only };
    explicit Wal(const std::filesystem::path& path, Access access = Access::read_write);
    ~Wal() = default;

    Wal(const Wal&) = delete;
    Wal& operator=(const Wal&) = delete;
    Wal(Wal&&) = delete;
    Wal& operator=(Wal&&) = delete;

    const RecoveredState& state() const noexcept { return state_; }

    void persist_hard_state(std::uint64_t term, const std::string& voted_for);
    void append(std::span<const v1::LogEntry> entries);
    void truncate_from(std::uint64_t first_index, std::uint64_t commit_index);

private:
    void persist(const v1::WalRecord& record);

    std::filesystem::path path_;
    FileDescriptor fd_;
    Access access_;
    bool failed_ = false;
    RecoveredState state_;
};

}
