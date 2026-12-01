#pragma once

#include "file_io.h"

#include <array>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <arpa/inet.h>
#include <fcntl.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

extern char** environ;

namespace distchat::tools {

inline void ensure(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

class SpawnActions {
public:
    SpawnActions() {
        const int result = posix_spawn_file_actions_init(&actions);
        if (result != 0) {
            throw std::system_error(result, std::generic_category(), "initialize spawn actions");
        }
    }
    ~SpawnActions() { posix_spawn_file_actions_destroy(&actions); }
    SpawnActions(const SpawnActions&) = delete;
    SpawnActions& operator=(const SpawnActions&) = delete;
    posix_spawn_file_actions_t actions;
};

class Process {
public:
    Process() = default;
    ~Process() { stop(); }
    Process(const Process&) = delete;
    Process& operator=(const Process&) = delete;

    void start(std::vector<std::string> arguments, const std::filesystem::path& log,
               const std::optional<std::filesystem::path>& input = std::nullopt) {
        ensure(pid_ < 0 && !arguments.empty(), "Child already running or command is empty");
        FileDescriptor output(::open(log.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0600));
        if (output.get() < 0) {
            throw_io_error("open child log");
        }
        SpawnActions actions;
        FileDescriptor source;
        if (input) {
            source.reset(::open(input->c_str(), O_RDONLY | O_CLOEXEC));
            if (source.get() < 0) {
                throw_io_error("open child input");
            }
            const int result = posix_spawn_file_actions_adddup2(&actions.actions, source.get(), STDIN_FILENO);
            if (result != 0) {
                throw std::system_error(result, std::generic_category(), "redirect child input");
            }
        }
        for (int target : {STDOUT_FILENO, STDERR_FILENO}) {
            const int result = posix_spawn_file_actions_adddup2(&actions.actions, output.get(), target);
            if (result != 0) {
                throw std::system_error(result, std::generic_category(), "redirect child output");
            }
        }
        std::vector<char*> argv;
        for (auto& argument : arguments) {
            argv.push_back(argument.data());
        }
        argv.push_back(nullptr);
        const int result = posix_spawn(&pid_, arguments.front().c_str(), &actions.actions,
                                       nullptr, argv.data(), environ);
        if (result != 0) {
            pid_ = -1;
            throw std::system_error(result, std::generic_category(), "start child process");
        }
    }

    bool running() {
        if (pid_ < 0) {
            return false;
        }
        int status = 0;
        const auto result = ::waitpid(pid_, &status, WNOHANG);
        if (result == 0 || (result < 0 && errno == EINTR)) {
            return true;
        }
        if (result < 0) {
            throw_io_error("check child process");
        }
        pid_ = -1;
        throw std::runtime_error("Child exited unexpectedly; wait status=" + std::to_string(status));
    }

    int wait(std::chrono::seconds timeout) {
        ensure(pid_ > 0, "No child to wait for");
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            int status = 0;
            const auto result = ::waitpid(pid_, &status, WNOHANG);
            if (result == pid_) {
                pid_ = -1;
                return status;
            }
            if (result < 0 && errno != EINTR) {
                throw_io_error("wait for child");
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        throw std::runtime_error("Child did not finish before its deadline");
    }

    int stop(int signal = SIGKILL) noexcept {
        if (pid_ < 0) {
            return 0;
        }
        if (::kill(pid_, signal) < 0 && errno != ESRCH) {
            std::cerr << "Could not stop child PID " << pid_ << '\n';
            std::abort();
        }
        int status = 0;
        pid_t result = 0;
        do {
            result = ::waitpid(pid_, &status, 0);
        } while (result < 0 && errno == EINTR);
        if (result < 0) {
            std::cerr << "Could not reap child PID " << pid_ << '\n';
            std::abort();
        }
        pid_ = -1;
        return status;
    }

private:
    pid_t pid_ = -1;
};

inline std::array<std::string, 3> allocate_addresses() {
    std::array<FileDescriptor, 3> sockets;
    std::array<std::string, 3> addresses;
    for (std::size_t i = 0; i < sockets.size(); ++i) {
        sockets[i].reset(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
        if (sockets[i].get() < 0) {
            throw_io_error("open reservation socket");
        }
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        if (::bind(sockets[i].get(), reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) {
            throw_io_error("reserve port");
        }
        socklen_t size = sizeof(address);
        if (::getsockname(sockets[i].get(), reinterpret_cast<sockaddr*>(&address), &size) < 0) {
            throw_io_error("read reserved port");
        }
        addresses[i] = "127.0.0.1:" + std::to_string(ntohs(address.sin_port));
    }
    return addresses;
}

template <typename Predicate>
void wait_for(Predicate predicate, std::string_view failure,
              std::chrono::seconds timeout = std::chrono::seconds(30)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    throw std::runtime_error(std::string(failure));
}

}
