#include "log_verifier.h"
#include "test_support.h"

#include <array>
#include <fstream>

namespace {

using namespace distchat;
using namespace distchat::test;

void write(const std::filesystem::path& path, std::span<const v1::LogEntry> entries) {
    Wal wal(path);
    wal.persist_hard_state(2, "a");
    wal.append(entries);
}

void prefix() {
    TempDirectory temporary;
    const std::array paths{temporary.path / "a.wal", temporary.path / "b.wal"};
    write(paths[0], std::array{message(1, 1, 1, "kept"), message(2, 1, 2, "local-only")});
    write(paths[1], std::array{message(1, 1, 1, "kept"), message(2, 2, 2, "different-suffix")});
    const auto verified = verify_logs(paths, "general", 1);
    check(verified.messages.size() == 1 && !verified.suffixes_equal &&
              verified.suffix_entries == std::vector<std::size_t>{1, 1},
          "Verifier treated an uncommitted suffix as an agreed prefix");
    expect_throw<std::runtime_error>([&] { verify_logs(paths, "general", 2); });
    expect_throw<std::runtime_error>([&] { verify_logs(paths, "general", 3); });
    const std::array duplicates{paths[0], paths[0]};
    expect_throw<std::invalid_argument>([&] { verify_logs(duplicates, "general", 1); });
}

void invalid_history() {
    TempDirectory temporary;
    for (unsigned scenario = 0; scenario < 3; ++scenario) {
        auto entries = std::array{message(1, 1, 1, "first"), message(2, 1, 2, "second")};
        if (scenario == 0) {
            entries[1].mutable_message()->set_room_seq(3);
        } else if (scenario == 1) {
            entries[1].mutable_message()->set_message_id("message-1");
        } else {
            entries[1].mutable_message()->set_room_id("spam");
        }
        const auto suffix = std::to_string(scenario);
        const std::array paths{temporary.path / ("a" + suffix + ".wal"),
                               temporary.path / ("b" + suffix + ".wal")};
        for (const auto& path : paths) {
            write(path, entries);
        }
        expect_throw<std::runtime_error>([&] { verify_logs(paths, "general", 2); });
    }
}

void read_only() {
    TempDirectory temporary;
    const auto path = temporary.path / "a.wal";
    write(path, std::array{message(1, 1, 1, "durable")});
    {
        Wal reader(path, Wal::Access::read_only);
        check(reader.state().entries.size() == 1, "Read-only replay lost a message");
        expect_throw<std::logic_error>([&] { reader.persist_hard_state(3, "a"); });
        expect_throw<std::system_error>([&] { Wal writer(path); });
    }
    const auto missing = temporary.path / "missing.wal";
    expect_throw<std::system_error>([&] { Wal reader(missing, Wal::Access::read_only); });
    check(!std::filesystem::exists(missing), "Read-only open created a missing WAL");
    {
        std::ofstream output(path, std::ios::app | std::ios::binary);
        output.exceptions(std::ios::badbit | std::ios::failbit);
        output << "partial";
    }
    const auto size = std::filesystem::file_size(path);
    expect_throw<std::runtime_error>([&] { Wal reader(path, Wal::Access::read_only); });
    check(std::filesystem::file_size(path) == size, "Read-only verification modified an incomplete tail");
}

}

int main(int argc, char** argv) {
    const std::array<TestCase, 3> cases{{
        {"prefix", prefix}, {"invalid_history", invalid_history}, {"read_only", read_only}
    }};
    return run_tests(argc, argv, cases);
}
