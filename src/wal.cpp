#include "wal.h"
#include "file_io.h"

#include <array>
#include <cerrno>
#include <iostream>
#include <stdexcept>
#include <string_view>
#include <system_error>

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace distchat {
namespace {

constexpr std::string_view magic = "DCHATW01";

void write_all(int fd, std::string_view bytes) {
    std::size_t written = 0;
    while (written < bytes.size()) {
        const auto count = ::write(fd, bytes.data() + written, bytes.size() - written);
        if (count < 0) {
            if (errno == EINTR) {
                continue;
            }
            throw_io_error("write WAL");
        }
        if (count == 0) {
            throw std::system_error(EIO, std::generic_category(), "zero-length WAL write");
        }
        written += static_cast<std::size_t>(count);
    }
}

std::size_t read_up_to(int fd, char* bytes, std::size_t size, off_t offset) {
    std::size_t total = 0;
    while (total < size) {
        const auto count = ::pread(fd, bytes + total, size - total,
                                   offset + static_cast<off_t>(total));
        if (count < 0) {
            if (errno == EINTR) {
                continue;
            }
            throw_io_error("read WAL");
        }
        if (count == 0) {
            break;
        }
        total += static_cast<std::size_t>(count);
    }
    return total;
}

std::uint32_t crc32(std::string_view bytes) {
    std::uint32_t crc = 0xffffffffU;
    for (unsigned char byte : bytes) {
        crc ^= byte;
        for (int bit = 0; bit < 8; ++bit) {
            crc = (crc >> 1U) ^ ((crc & 1U) != 0 ? 0xedb88320U : 0U);
        }
    }
    return crc ^ 0xffffffffU;
}

void put_u32(std::string& bytes, std::uint32_t value) {
    for (unsigned shift = 0; shift < 32; shift += 8) {
        bytes.push_back(static_cast<char>((value >> shift) & 0xffU));
    }
}

std::uint32_t get_u32(const char* bytes) {
    std::uint32_t value = 0;
    for (unsigned i = 0; i < 4; ++i) {
        value |= static_cast<std::uint32_t>(static_cast<unsigned char>(bytes[i])) << (8U * i);
    }
    return value;
}

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::invalid_argument(message);
    }
}

void validate(const RecoveredState& state, const v1::WalRecord& record) {
    switch (record.operation_case()) {
    case v1::WalRecord::kHardState: {
        const auto& next = record.hard_state();
        const auto& previous = state.hard_state;
        require(next.current_term() >= previous.current_term(), "Term cannot decrease");
        require(next.current_term() > 0 || next.voted_for().empty(),
                "Term zero cannot contain a vote");
        if (next.current_term() == previous.current_term() && !previous.voted_for().empty()) {
            require(next.voted_for() == previous.voted_for(), "Cannot change a vote in the same term");
        }
        break;
    }
    case v1::WalRecord::kAppend: {
        require(!record.append().entries().empty(), "Cannot append an empty batch");
        std::uint64_t index = state.entries.size();
        std::uint64_t term = state.entries.empty() ? 0 : state.entries.back().term();
        for (const auto& entry : record.append().entries()) {
            require(entry.log_index() == index + 1, "Log indices must be consecutive");
            require(entry.term() > 0 && entry.term() >= term &&
                        entry.term() <= state.hard_state.current_term(),
                    "Entry term is inconsistent with durable state");
            require((entry.kind() == v1::LogEntry::MESSAGE && entry.has_message()) ||
                        (entry.kind() == v1::LogEntry::NOOP && !entry.has_message()),
                    "Log entry kind and message presence do not match");
            index = entry.log_index();
            term = entry.term();
        }
        break;
    }
    case v1::WalRecord::kTruncateFrom:
        require(record.truncate_from() > 0 &&
                    record.truncate_from() <= state.entries.size(),
                "Truncation must begin at an existing log index");
        break;
    case v1::WalRecord::OPERATION_NOT_SET:
        throw std::invalid_argument("WAL record is missing its operation");
    }
}

void apply(RecoveredState& state, const v1::WalRecord& record) {
    switch (record.operation_case()) {
    case v1::WalRecord::kHardState:
        state.hard_state = record.hard_state();
        break;
    case v1::WalRecord::kAppend:
        for (const auto& entry : record.append().entries()) {
            state.entries.push_back(entry);
        }
        break;
    case v1::WalRecord::kTruncateFrom:
        state.entries.resize(static_cast<std::size_t>(record.truncate_from() - 1));
        break;
    case v1::WalRecord::OPERATION_NOT_SET:
        throw std::logic_error("Cannot apply an unvalidated WAL operation");
    }
}

void repair_tail(int fd, off_t boundary, off_t original_size, RecoveredState& state) {
    if (::ftruncate(fd, boundary) < 0) {
        throw_io_error("truncate incomplete WAL tail");
    }
    sync_file(fd, "fsync repaired WAL");
    state.repaired_tail_bytes += static_cast<std::uint64_t>(original_size - boundary);
}

RecoveredState recover(int fd, bool read_only) {
    struct stat status {};
    if (::fstat(fd, &status) < 0) {
        throw_io_error("stat WAL");
    }
    if (!S_ISREG(status.st_mode)) {
        throw std::runtime_error("WAL path must identify a regular file");
    }

    RecoveredState state;
    const auto repair = [&](off_t boundary) {
        if (read_only) {
            throw std::runtime_error("Incomplete WAL tail; read-only verification never repairs data");
        }
        repair_tail(fd, boundary, status.st_size, state);
    };
    std::array<char, magic.size()> header {};
    const auto header_size = read_up_to(fd, header.data(), header.size(), 0);
    if (std::string_view(header.data(), header_size) != magic.substr(0, header_size)) {
        throw std::runtime_error("Unrecognized WAL format or damaged file header");
    }
    if (header_size < magic.size()) {
        repair(0);
        write_all(fd, magic);
        sync_file(fd, "fsync WAL header");
    }

    off_t offset = static_cast<off_t>(magic.size());
    while (true) {
        std::array<char, 8> frame_header {};
        const auto count = read_up_to(fd, frame_header.data(), frame_header.size(), offset);
        if (count == 0) {
            break;
        }
        if (count < frame_header.size()) {
            repair(offset);
            break;
        }
        if (get_u32(frame_header.data() + 4) != crc32(std::string_view(frame_header.data(), 4))) {
            throw std::runtime_error("WAL record length checksum mismatch");
        }
        const auto length = get_u32(frame_header.data());
        if (length == 0 || length > Wal::max_record_bytes) {
            throw std::runtime_error("WAL record length is invalid");
        }
        std::string bytes(static_cast<std::size_t>(length) + 4, '\0');
        if (read_up_to(fd, bytes.data(), bytes.size(), offset + 8) != bytes.size()) {
            repair(offset);
            break;
        }
        const std::string_view payload(bytes.data(), length);
        if (get_u32(bytes.data() + length) != crc32(payload)) {
            throw std::runtime_error("WAL record payload checksum mismatch");
        }
        v1::WalRecord record;
        if (!record.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
            throw std::runtime_error("Malformed WAL protobuf record");
        }
        try {
            validate(state, record);
        } catch (const std::invalid_argument& error) {
            throw std::runtime_error(std::string("Invalid persisted WAL operation: ") + error.what());
        }
        apply(state, record);
        offset += static_cast<off_t>(8 + bytes.size());
    }
    if (!read_only && ::lseek(fd, 0, SEEK_END) < 0) {
        throw_io_error("seek to WAL end");
    }
    return state;
}

}

Wal::Wal(const std::filesystem::path& path, Access access) : path_(path), access_(access) {
    const auto parent = path.parent_path().empty() ? std::filesystem::path(".") : path.parent_path();
    FileDescriptor directory(::open(parent.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
    if (directory.get() < 0) {
        throw_io_error("open WAL parent directory");
    }
    const bool read_only = access == Access::read_only;
    fd_.reset(::openat(directory.get(), path.filename().c_str(),
                       (read_only ? O_RDONLY : O_RDWR | O_CREAT) | O_CLOEXEC | O_NOFOLLOW, 0600));
    if (fd_.get() < 0) {
        throw_io_error("open WAL");
    }
    if (::flock(fd_.get(), (read_only ? LOCK_SH : LOCK_EX) | LOCK_NB) < 0) {
        throw_io_error("lock WAL; another process may own this room's data");
    }
    state_ = recover(fd_.get(), read_only);
    // A process restart can expose complete writes that never reached fsync.
    if (!read_only) {
        sync_file(fd_.get(), "fsync recovered WAL");
        sync_file(directory.get(), "fsync WAL parent directory");
    }
    if (state_.repaired_tail_bytes != 0) {
        std::clog << "WAL " << path_ << ": removed " << state_.repaired_tail_bytes
                  << " incomplete tail bytes\n";
    }
}

void Wal::persist_hard_state(std::uint64_t term, const std::string& voted_for) {
    v1::WalRecord record;
    record.mutable_hard_state()->set_current_term(term);
    record.mutable_hard_state()->set_voted_for(voted_for);
    persist(record);
}

void Wal::append(std::span<const v1::LogEntry> entries) {
    v1::WalRecord record;
    for (const auto& entry : entries) {
        *record.mutable_append()->add_entries() = entry;
    }
    require(!entries.empty(), "Cannot append an empty batch");
    persist(record);
}

void Wal::truncate_from(std::uint64_t first_index, std::uint64_t commit_index) {
    require(commit_index <= state_.entries.size(), "Commit index exceeds local log");
    require(first_index > commit_index, "Cannot truncate committed entries");
    v1::WalRecord record;
    record.set_truncate_from(first_index);
    persist(record);
}

void Wal::persist(const v1::WalRecord& record) {
    if (access_ == Access::read_only) {
        throw std::logic_error("Cannot mutate a read-only WAL");
    }
    if (failed_) {
        throw std::runtime_error("WAL is unusable after an I/O failure; stop the replica");
    }
    validate(state_, record);
    require(record.ByteSizeLong() <= max_record_bytes, "WAL record exceeds size limit");
    std::string payload;
    if (!record.SerializeToString(&payload)) {
        throw std::runtime_error("Could not serialize WAL record");
    }
    std::string frame;
    frame.reserve(payload.size() + 12);
    put_u32(frame, static_cast<std::uint32_t>(payload.size()));
    put_u32(frame, crc32(frame));
    frame += payload;
    put_u32(frame, crc32(payload));
    try {
        write_all(fd_.get(), frame);
        sync_file(fd_.get(), "fsync WAL record");
    } catch (const std::system_error&) {
        failed_ = true;
        throw;
    }
    apply(state_, record);
}

}
