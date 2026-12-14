#include "client.h"
#include "chat_limits.h"
#include "cli.h"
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

bool process_line(std::string line, distchat::Client& client, const distchat::ClientLog& log,
                  bool& rejected) {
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
            log.status(distchat::ClientLog::Symbol::rejected, std::string("not sent: ") + error.what());
            rejected = true;
        } catch (const std::overflow_error& error) {
            log.status(distchat::ClientLog::Symbol::rejected, std::string("not sent: ") + error.what());
            rejected = true;
        }
    }
    return true;
}

bool read_input(distchat::Client& client, const distchat::ClientLog& log) {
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
                process_line(std::move(buffered), client, log, rejected);
            }
            break;
        }
        buffered.append(bytes.data(), static_cast<std::size_t>(count));
        std::size_t end = 0;
        while ((end = buffered.find('\n')) != std::string::npos) {
            if (!process_line(buffered.substr(0, end), client, log, rejected)) {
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
    if (distchat::wants_help(argc, argv)) {
        std::cout << "Usage: distchat_client [options]\n"
                     "\n"
                     "Terminal chat client: type a line and press Enter to send it.\n"
                     "\n"
                     "Options:\n"
                     "  --client-id ID       Your name in the room (default: generated). Reuse the\n"
                     "                       same ID to keep message identity across restarts\n"
                     "  --room NAME          Room to join (default: general)\n"
                     "  --server HOST:PORT   Server to contact; repeat for several. Giving any\n"
                     "                       --server replaces the defaults\n"
                     "                       (127.0.0.1:50051, :50052, :50053)\n"
                     "  -h, --help           Show this help and exit\n"
                     "\n"
                     "Commands while chatting:\n"
                     "  /retry               Resend messages that are still unconfirmed\n"
                     "  /disconnect          Drop the connection and reconnect\n"
                     "  /quit                Exit (waits up to 30 s for pending messages)\n"
                     "\n"
                     "Example:\n"
                     "  distchat_client --client-id alice --room spam\n";
        return 0;
    }
    try {
        std::signal(SIGINT, stop_client);
        std::signal(SIGTERM, stop_client);
        auto config = parse(argc, argv);
        config.color = distchat::stderr_is_terminal();
        std::string servers;
        for (const auto& server : config.servers) {
            if (!servers.empty()) {
                servers += ", ";
            }
            servers += server;
        }
        const auto room = config.room;
        const distchat::ClientLog log(std::cerr, config.color);
        distchat::Client client(std::move(config), std::cout, std::cerr);
        using Symbol = distchat::ClientLog::Symbol;
        log.status(Symbol::info, client.client_id() + " in room " + room + "; servers " + servers);
        log.status(Symbol::info, "type a line to send; /retry resends pending, /disconnect reconnects, "
                                 "/quit exits");
        const bool rejected = read_input(client, log);
        const auto pending = client.pending();
        if (!stopping && pending > 0) {
            log.status(Symbol::info, "/quit: waiting up to 30 s for " + std::to_string(pending) +
                       (pending == 1 ? " pending message" : " pending messages") + " to be confirmed");
        }
        const auto timeout = stopping ? std::chrono::seconds(0) : std::chrono::seconds(30);
        const bool complete = client.wait_for_idle(timeout);
        client.stop();
        if (!complete) {
            log.status(Symbol::rejected, "exiting with unconfirmed messages: they may or may not have "
                                         "been committed");
            return 1;
        }
        log.status(Symbol::success, "left room " + room + "; all sent messages confirmed");
        return rejected ? 2 : 0;
    } catch (const std::exception& error) {
        distchat::ClientLog(std::cerr, distchat::stderr_is_terminal()).status(
            distchat::ClientLog::Symbol::rejected, std::string("client failed: ") + error.what() +
            "; pending messages have an unknown outcome");
        return 1;
    }
}
