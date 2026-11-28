#include "client.h"
#include "chat_limits.h"
#include "file_io.h"

#include <array>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <syncstream>

#include <poll.h>
#include <unistd.h>

namespace {

volatile std::sig_atomic_t stopping = 0;

void stop_client(int) {
    stopping = 1;
}

distchat::ClientConfig parse(int argc, char** argv) {
    distchat::ClientConfig config;
    bool custom_servers = false;
    for (int i = 1; i < argc; ++i) {
        const std::string_view flag(argv[i]);
        if (i + 1 == argc) {
            throw std::invalid_argument("Missing value for " + std::string(flag));
        }
        const std::string value(argv[++i]);
        if (flag == "--server") {
            if (!custom_servers) {
                config.servers.clear();
                custom_servers = true;
            }
            config.servers.push_back(value);
        } else if (flag == "--room") {
            config.room = value;
        } else if (flag == "--client-id") {
            config.client_id = value;
        } else {
            throw std::invalid_argument("Unknown argument: " + std::string(flag));
        }
    }
    return config;
}

bool process_line(std::string line, distchat::Client& client, bool& rejected) {
    if (!line.empty() && line.back() == '\r') {
        line.pop_back();
    }
    if (line == "/quit") {
        return false;
    }
    if (line == "/disconnect") {
        client.disconnect();
    } else if (line == "/retry") {
        client.retry();
    } else {
        try {
            client.send(std::move(line));
        } catch (const std::invalid_argument& error) {
            std::osyncstream(std::cerr) << "input_error: " << error.what() << '\n';
            rejected = true;
        } catch (const std::overflow_error& error) {
            std::osyncstream(std::cerr) << "input_error: " << error.what() << '\n';
            rejected = true;
        }
    }
    return true;
}

bool read_input(distchat::Client& client) {
    bool rejected = false;
    std::string buffered;
    std::array<char, 4096> bytes{};
    while (!stopping && !client.failed()) {
        pollfd input{STDIN_FILENO, POLLIN, 0};
        const int ready = ::poll(&input, 1, 100);
        if (ready < 0) {
            if (errno == EINTR) {
                continue;
            }
            distchat::throw_io_error("poll client input");
        }
        if (ready == 0) {
            continue;
        }
        if ((input.revents & (POLLERR | POLLNVAL)) != 0) {
            throw std::runtime_error("Client input descriptor is unavailable");
        }
        const auto count = ::read(STDIN_FILENO, bytes.data(), bytes.size());
        if (count < 0) {
            if (errno == EINTR) {
                continue;
            }
            distchat::throw_io_error("read client input");
        }
        if (count == 0) {
            if (!buffered.empty()) {
                process_line(std::move(buffered), client, rejected);
            }
            break;
        }
        buffered.append(bytes.data(), static_cast<std::size_t>(count));
        std::size_t end = 0;
        while ((end = buffered.find('\n')) != std::string::npos) {
            if (!process_line(buffered.substr(0, end), client, rejected)) {
                return rejected;
            }
            buffered.erase(0, end + 1);
        }
        if (buffered.size() > distchat::max_message_bytes + 1) {
            throw std::invalid_argument("Input line exceeds 16 KiB");
        }
    }
    return rejected;
}

}

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--help") {
        std::cout << "Usage: distchat_client [--room general] [--client-id ID] "
                     "[--server host:port ...]\n"
                     "Enter messages; /retry retries pending IDs, /disconnect reconnects, /quit exits.\n";
        return 0;
    }
    try {
        std::signal(SIGINT, stop_client);
        std::signal(SIGTERM, stop_client);
        distchat::Client client(parse(argc, argv), std::cout, std::cerr);
        std::osyncstream(std::cerr) << "client=" << client.client_id()
                                   << " Commands: /retry /disconnect /quit\n";
        const bool rejected = read_input(client);
        const auto timeout = stopping ? std::chrono::seconds(0) : std::chrono::seconds(30);
        const bool complete = client.wait_for_idle(timeout);
        client.stop();
        if (!complete) {
            std::cerr << "Send outcome is unknown or delivery failed; pending IDs were not confirmed.\n";
            return 1;
        }
        return rejected ? 2 : 0;
    } catch (const std::exception& error) {
        std::cerr << "Client failed: " << error.what()
                  << ". Any pending sends have an unknown outcome.\n";
        return 1;
    }
}
