#include "cli.h"
#include "log_verifier.h"

#include <iostream>
#include <optional>

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--help") {
        std::cout << "Usage: distchat_verify --room name --commit-index N replica.wal replica.wal [replica.wal]\n"
                     "Stop writes, record a common applied commit_index, then stop/copy the replicas.\n"
                     "WAL length alone is not evidence of commitment. Verification is read-only.\n";
        return 0;
    }
    try {
        std::string room;
        std::optional<std::uint64_t> boundary;
        std::vector<std::filesystem::path> paths;
        for (int i = 1; i < argc; ++i) {
            const std::string_view flag(argv[i]);
            if (flag == "--room" || flag == "--commit-index") {
                if (i + 1 == argc) {
                    throw std::invalid_argument("Missing value for " + std::string(flag));
                }
                const std::string value(argv[++i]);
                if (flag == "--room") {
                    room = value;
                } else {
                    boundary = distchat::unsigned_argument(value);
                }
            } else if (flag.starts_with("--")) {
                throw std::invalid_argument("Unknown flag: " + std::string(flag));
            } else {
                paths.emplace_back(flag);
            }
        }
        if (!boundary || paths.size() < 2 || paths.size() > 3) {
            throw std::invalid_argument("Supply --commit-index and two or three distinct WAL paths");
        }
        const auto result = distchat::verify_logs(paths, room, *boundary);
        std::cout << "verified_commit_index=" << *boundary << " messages=" << result.messages.size()
                  << " checked_replicas=" << paths.size() << " unchecked_replicas=" << 3 - paths.size()
                  << " suffixes_equal=" << result.suffixes_equal << '\n';
        for (std::size_t i = 0; i < paths.size(); ++i) {
            std::cout << paths[i] << " unchecked_suffix_entries=" << result.suffix_entries[i] << '\n';
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Verification failed: " << error.what() << '\n';
        return 1;
    }
}
