#include "test_support.h"

#include <array>
#include <cerrno>
#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include <sys/resource.h>

namespace {

using namespace distchat::test;

void append_bytes(const std::filesystem::path& path, const std::string& bytes) {
    std::ofstream file(path, std::ios::binary | std::ios::app);
    file.exceptions(std::ios::badbit | std::ios::failbit);
    file.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    file.close();
}

void replay() {
    TempDirectory temporary;
    const auto path = temporary.path / "general.wal";
    const std::array entries{noop(1, 1), message(2, 1, 1, std::string("hello\0world", 11))};
    {
        distchat::Wal wal(path);
        check(wal.state().entries.empty(), "New WAL must be empty");
        wal.persist_hard_state(1, "server-a");
        wal.append(entries);
    }
    {
        distchat::Wal wal(path);
        check(wal.state().hard_state.current_term() == 1, "Term was not recovered");
        check(wal.state().hard_state.voted_for() == "server-a", "Vote was not recovered");
        check(wal.state().entries.size() == 2, "Batch was not recovered");
        check(wal.state().entries[0].kind() == distchat::v1::LogEntry::NOOP,
              "Internal NOOP was not retained");
        check(wal.state().entries[1].SerializeAsString() == entries[1].SerializeAsString(),
              "Message bytes or sequence changed after restart");
        check(wal.state().repaired_tail_bytes == 0, "Intact WAL unexpectedly repaired");
    }
}

void hard_state() {
    TempDirectory temporary;
    const auto path = temporary.path / "general.wal";
    {
        distchat::Wal wal(path);
        wal.persist_hard_state(3, "");
        wal.persist_hard_state(3, "server-a");
        expect_throw<std::invalid_argument>([&] { wal.persist_hard_state(2, "server-a"); });
        expect_throw<std::invalid_argument>([&] { wal.persist_hard_state(3, "server-b"); });
        expect_throw<std::invalid_argument>([&] { wal.persist_hard_state(3, ""); });
    }
    {
        distchat::Wal wal(path);
        expect_throw<std::invalid_argument>([&] { wal.persist_hard_state(3, "server-b"); });
        wal.persist_hard_state(4, "");
    }
    distchat::Wal wal(path);
    check(wal.state().hard_state.current_term() == 4, "Higher term was not durable");
    check(wal.state().hard_state.voted_for().empty(), "New term retained an old vote");
}

void suffix_replacement() {
    TempDirectory temporary;
    const auto path = temporary.path / "general.wal";
    {
        distchat::Wal wal(path);
        wal.persist_hard_state(1, "server-a");
        wal.append(std::array{message(1, 1, 1, "committed"), message(2, 1, 2, "old")});
        expect_throw<std::invalid_argument>([&] { wal.truncate_from(1, 1); });
        expect_throw<std::invalid_argument>([&] { wal.truncate_from(2, 3); });
        wal.persist_hard_state(2, "server-b");
        wal.truncate_from(2, 1);
    }
    {
        distchat::Wal wal(path);
        check(wal.state().entries.size() == 1, "Truncation alone must survive restart");
        wal.append(std::array{noop(2, 2), message(3, 2, 2, "replacement")});
    }
    distchat::Wal wal(path);
    check(wal.state().entries.size() == 3, "Replacement suffix not recovered");
    check(wal.state().entries[0].message().payload() == "committed",
          "Committed prefix was modified");
    check(wal.state().entries[2].message().room_seq() == 2,
          "Visible sequence must remain distinct from log index");
    check(wal.state().entries[2].message().payload() == "replacement",
          "Old conflicting entry survived");
}

void partial_tail() {
    TempDirectory temporary;
    const auto path = temporary.path / "general.wal";
    std::uintmax_t boundary = 0;
    {
        distchat::Wal wal(path);
        wal.persist_hard_state(1, "server-a");
        wal.append(std::array{noop(1, 1)});
        boundary = std::filesystem::file_size(path);
        wal.append(std::array{message(2, 1, 1, "tail")});
    }
    std::ifstream input(path, std::ios::binary);
    input.exceptions(std::ios::badbit);
    const std::string complete((std::istreambuf_iterator<char>(input)),
                               std::istreambuf_iterator<char>());
    input.close();
    const auto tail = complete.substr(static_cast<std::size_t>(boundary));
    std::filesystem::resize_file(path, boundary);
    for (std::size_t length = 1; length < tail.size(); ++length) {
        append_bytes(path, tail.substr(0, length));
        {
            distchat::Wal wal(path);
            check(wal.state().entries.size() == 1, "Partial record was applied");
            check(wal.state().repaired_tail_bytes == length, "Repair count is incorrect");
        }
        check(std::filesystem::file_size(path) == boundary, "Torn tail not removed");
    }
    {
        distchat::Wal wal(path);
        wal.append(std::array{message(2, 1, 1, "after repair")});
    }
    distchat::Wal wal(path);
    check(wal.state().entries.size() == 2, "Appending after repair failed");
}

void corruption() {
    TempDirectory temporary;
    const auto path = temporary.path / "general.wal";
    {
        distchat::Wal wal(path);
        wal.persist_hard_state(1, "server-a");
        wal.append(std::array{message(1, 1, 1, "keep")});
    }
    const auto size = std::filesystem::file_size(path);
    const auto header_path = temporary.path / "damaged-header.wal";
    std::filesystem::copy_file(path, header_path);
    {
        std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
        file.exceptions(std::ios::badbit | std::ios::failbit);
        file.seekg(-1, std::ios::end);
        char byte = 0;
        file.get(byte);
        file.seekp(-1, std::ios::end);
        file.put(static_cast<char>(static_cast<unsigned char>(byte) ^ 1U));
        file.close();
    }
    expect_throw<std::runtime_error>([&] { distchat::Wal wal(path); });
    check(std::filesystem::file_size(path) == size, "Corruption was silently truncated");
    {
        std::fstream file(header_path, std::ios::binary | std::ios::in | std::ios::out);
        file.exceptions(std::ios::badbit | std::ios::failbit);
        file.seekg(8);
        char byte = 0;
        file.get(byte);
        file.seekp(8);
        file.put(static_cast<char>(static_cast<unsigned char>(byte) ^ 1U));
        file.close();
    }
    expect_throw<std::runtime_error>([&] { distchat::Wal wal(header_path); });
    check(std::filesystem::file_size(header_path) == size,
          "Damaged length was mistaken for a torn tail");
}

std::string checksum_frame(const std::string& payload) {
    const auto checksum = [](const std::string& input) {
        std::uint32_t crc = 0xffffffffU;
        for (unsigned char byte : input) {
            crc ^= byte;
            for (int bit = 0; bit < 8; ++bit) {
                crc = (crc >> 1U) ^ ((crc & 1U) != 0 ? 0xedb88320U : 0U);
            }
        }
        return crc ^ 0xffffffffU;
    };
    std::string bytes;
    const auto put = [&](std::uint32_t value) {
        for (unsigned shift = 0; shift < 32; shift += 8) {
            bytes.push_back(static_cast<char>((value >> shift) & 0xffU));
        }
    };
    put(static_cast<std::uint32_t>(payload.size()));
    put(checksum(bytes));
    bytes += payload;
    put(checksum(payload));
    return bytes;
}

void invalid_records() {
    TempDirectory temporary;
    const auto base = temporary.path / "base.wal";
    {
        distchat::Wal wal(base);
        wal.persist_hard_state(2, "server-a");
    }
    std::vector<std::string> payloads{std::string(1, static_cast<char>(0xff))};
    distchat::v1::WalRecord missing_operation;
    missing_operation.GetReflection()->MutableUnknownFields(&missing_operation)->AddVarint(99, 1);
    payloads.push_back(missing_operation.SerializeAsString());
    distchat::v1::WalRecord bad_term;
    bad_term.mutable_hard_state()->set_current_term(1);
    payloads.push_back(bad_term.SerializeAsString());
    distchat::v1::WalRecord bad_index;
    *bad_index.mutable_append()->add_entries() = noop(2, 2);
    payloads.push_back(bad_index.SerializeAsString());
    for (std::size_t i = 0; i < payloads.size(); ++i) {
        const auto path = temporary.path / ("invalid-" + std::to_string(i) + ".wal");
        std::filesystem::copy_file(base, path);
        append_bytes(path, checksum_frame(payloads[i]));
        expect_throw<std::runtime_error>([&] { distchat::Wal wal(path); });
    }
}

void bounds() {
    TempDirectory temporary;
    const auto path = temporary.path / "general.wal";
    {
        distchat::Wal wal(path);
        wal.persist_hard_state(2, "server-a");
        const auto size = std::filesystem::file_size(path);
        expect_throw<std::invalid_argument>([&] { wal.append(std::array{noop(2, 2)}); });
        expect_throw<std::invalid_argument>([&] { wal.append(std::array{noop(1, 3)}); });
        expect_throw<std::invalid_argument>([&] { wal.truncate_from(0, 0); });
        expect_throw<std::invalid_argument>([&] { wal.truncate_from(2, 0); });
        expect_throw<std::invalid_argument>([&] { wal.append(std::span<const distchat::v1::LogEntry>{}); });
        expect_throw<std::invalid_argument>([&] {
            wal.append(std::array{message(1, 2, 1, std::string(distchat::Wal::max_record_bytes, 'x'))});
        });
        check(std::filesystem::file_size(path) == size, "Rejected operation wrote to disk");
        auto largest = message(1, 2, 1, std::string(distchat::Wal::max_record_bytes - 128, 'x'));
        distchat::v1::WalRecord record;
        *record.mutable_append()->add_entries() = largest;
        largest.mutable_message()->mutable_payload()->append(
            distchat::Wal::max_record_bytes - record.ByteSizeLong(), 'x');
        *record.mutable_append()->mutable_entries(0) = largest;
        check(record.ByteSizeLong() == distchat::Wal::max_record_bytes,
              "Boundary fixture must be exactly the maximum record size");
        wal.append(std::array{largest});
        wal.append(std::array{noop(2, 2)});
    }
    {
        distchat::Wal wal(path);
        check(wal.state().entries.size() == 2, "Maximum-sized record did not survive replay");
    }
    append_bytes(path, checksum_frame(
        std::string(distchat::Wal::max_record_bytes + 1, 'x')).substr(0, 8));
    expect_throw<std::runtime_error>([&] { distchat::Wal wal(path); });
}

void exclusive_open() {
    TempDirectory temporary;
    const auto path = temporary.path / "general.wal";
    {
        distchat::Wal owner(path);
        expect_throw<std::system_error>([&] { distchat::Wal duplicate(path); });
    }
    distchat::Wal reopened(path);
    check(reopened.state().entries.empty(), "Lock not released on close");
}

void write_failure() {
    TempDirectory temporary;
    const auto path = temporary.path / "general.wal";
    {
        distchat::Wal wal(path);
        wal.persist_hard_state(1, "server-a");
        const auto size = std::filesystem::file_size(path);
        {
            FileSizeLimit limit(static_cast<rlim_t>(size + 7));
            expect_throw<std::system_error>([&] {
                wal.append(std::array{message(1, 1, 1, "interrupted append")});
            });
        }
        check(wal.state().entries.empty(), "Failed write entered recovered state");
        expect_throw<std::runtime_error>([&] { wal.persist_hard_state(2, ""); });
    }
    distchat::Wal wal(path);
    check(wal.state().entries.empty(), "Partially written message survived");
    check(wal.state().repaired_tail_bytes == 7, "Partial failed write was not repaired");
    wal.append(std::array{message(1, 1, 1, "retry")});
}

}

int main(int argc, char** argv) {
    const std::array<std::pair<std::string_view, std::function<void()>>, 9> cases{{
        {"replay", replay},
        {"hard_state", hard_state},
        {"suffix_replacement", suffix_replacement},
        {"partial_tail", partial_tail},
        {"corruption", corruption},
        {"invalid_records", invalid_records},
        {"bounds", bounds},
        {"exclusive_open", exclusive_open},
        {"write_failure", write_failure},
    }};
    return distchat::test::run_tests(argc, argv, cases);
}
