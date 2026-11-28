#pragma once

#include "wal.h"

#include <cerrno>
#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <iostream>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>

#include <sys/resource.h>

namespace distchat::test {

inline void check(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

template <typename Exception, typename Function>
void expect_throw(Function&& function) {
    try {
        function();
    } catch (const Exception&) {
        return;
    }
    throw std::runtime_error("Expected operation to throw");
}

class TempDirectory {
public:
    TempDirectory() {
        auto pattern = (std::filesystem::temp_directory_path() / "distchat-test-XXXXXX").string();
        if (mkdtemp(pattern.data()) == nullptr) {
            throw std::system_error(errno, std::generic_category(), "mkdtemp");
        }
        path = pattern;
    }

    TempDirectory(const TempDirectory&) = delete;
    TempDirectory& operator=(const TempDirectory&) = delete;

    ~TempDirectory() {
        std::error_code error;
        std::filesystem::remove_all(path, error);
        if (error) {
            std::cerr << "Temporary directory cleanup failed: " << error.message() << '\n';
        }
    }

    std::filesystem::path path;
};

inline v1::LogEntry noop(std::uint64_t index, std::uint64_t term) {
    v1::LogEntry entry;
    entry.set_log_index(index);
    entry.set_term(term);
    entry.set_kind(v1::LogEntry::NOOP);
    return entry;
}

inline v1::LogEntry message(std::uint64_t index, std::uint64_t term,
                            std::uint64_t sequence, std::string payload) {
    auto entry = noop(index, term);
    entry.set_kind(v1::LogEntry::MESSAGE);
    auto* value = entry.mutable_message();
    value->set_room_id("general");
    value->set_client_id("client-1");
    value->set_message_id("message-" + std::to_string(sequence));
    value->set_room_seq(sequence);
    value->set_payload(std::move(payload));
    return entry;
}

class FileSizeLimit {
public:
    explicit FileSizeLimit(rlim_t bytes) {
        if (getrlimit(RLIMIT_FSIZE, &original_) != 0) {
            throw std::system_error(errno, std::generic_category(), "getrlimit");
        }
        struct sigaction action {};
        action.sa_handler = SIG_IGN;
        sigemptyset(&action.sa_mask);
        if (sigaction(SIGXFSZ, &action, &original_signal_) != 0) {
            throw std::system_error(errno, std::generic_category(), "sigaction");
        }
        auto limited = original_;
        limited.rlim_cur = bytes;
        if (setrlimit(RLIMIT_FSIZE, &limited) != 0) {
            const int error = errno;
            if (sigaction(SIGXFSZ, &original_signal_, nullptr) != 0) {
                std::cerr << "Failed to restore SIGXFSZ handler\n";
            }
            throw std::system_error(error, std::generic_category(), "setrlimit");
        }
    }

    ~FileSizeLimit() {
        if (setrlimit(RLIMIT_FSIZE, &original_) != 0 ||
            sigaction(SIGXFSZ, &original_signal_, nullptr) != 0) {
            std::cerr << "Failed to restore file-size limit or signal handler\n";
            std::abort();
        }
    }

    FileSizeLimit(const FileSizeLimit&) = delete;
    FileSizeLimit& operator=(const FileSizeLimit&) = delete;

private:
    struct rlimit original_ {};
    struct sigaction original_signal_ {};
};

using TestCase = std::pair<std::string_view, std::function<void()>>;

inline int run_tests(int argc, char** argv, std::span<const TestCase> cases) {
    if (argc != 2) {
        std::cerr << "Usage: " << argv[0] << " <case>\n";
        return 2;
    }
    for (const auto& [name, run] : cases) {
        if (name == argv[1]) {
            try {
                run();
                std::cout << name << " passed\n";
                return 0;
            } catch (const std::exception& error) {
                std::cerr << name << " failed: " << error.what() << '\n';
                return 1;
            }
        }
    }
    std::cerr << "Unknown test case: " << argv[1] << '\n';
    return 2;
}

}
