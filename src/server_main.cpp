#include "rpc.h"
#include "room.h"
#include "file_io.h"
#include "cli.h"

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <csignal>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <vector>

#include <fcntl.h>
#include <unistd.h>

namespace {

volatile std::sig_atomic_t stopping = 0;

void stop_server(int) {
    stopping = 1;
}

struct Config {
    std::string id;
    std::filesystem::path data_directory;
    std::filesystem::path event_log;
    std::string listen;
    std::array<distchat::PeerAddress, 3> members;
    std::vector<std::string> rooms{"general", "spam"};
    distchat::BatchOptions batching;
};

bool valid_id(const std::string& id) {
    return !id.empty() && id.size() <= 64 &&
        std::all_of(id.begin(), id.end(), [](unsigned char value) {
            return (value >= 'a' && value <= 'z') || (value >= 'A' && value <= 'Z') ||
                (value >= '0' && value <= '9') || value == '-' || value == '_';
        });
}

Config parse(int argc, char** argv) {
    Config config;
    std::map<std::string, std::string> peers{
        {"a", distchat::default_addresses[0]}, {"b", distchat::default_addresses[1]},
        {"c", distchat::default_addresses[2]}};
    bool custom_peers = false;
    bool custom_rooms = false;
    for (int i = 1; i < argc; ++i) {
        const std::string_view flag(argv[i]);
        if (i + 1 == argc) {
            throw std::invalid_argument("Missing value for " + std::string(flag));
        }
        const std::string value(argv[++i]);
        if (flag == "--id") {
            config.id = value;
        } else if (flag == "--data-dir") {
            config.data_directory = value;
        } else if (flag == "--event-log") {
            config.event_log = value;
        } else if (flag == "--listen") {
            config.listen = value;
        } else if (flag == "--room") {
            if (!custom_rooms) {
                config.rooms.clear();
                custom_rooms = true;
            }
            config.rooms.push_back(value);
        } else if (flag == "--batch-size") {
            const auto count = distchat::unsigned_argument(value);
            if (count < 1 || count > 32) {
                throw std::invalid_argument("Batch size must be 1-32");
            }
            config.batching.max_messages = static_cast<std::size_t>(count);
        } else if (flag == "--batch-wait-ms") {
            const auto wait = distchat::unsigned_argument(value);
            if (wait > 100) {
                throw std::invalid_argument("Batch wait must be 0-100 ms");
            }
            config.batching.max_wait = std::chrono::milliseconds(wait);
        } else if (flag == "--peer") {
            if (!custom_peers) {
                peers.clear();
                custom_peers = true;
            }
            const auto separator = value.find('=');
            if (separator == std::string::npos || !valid_id(value.substr(0, separator)) ||
                separator + 1 == value.size() ||
                !peers.emplace(value.substr(0, separator), value.substr(separator + 1)).second) {
                throw std::invalid_argument("Expected three distinct --peer id=host:port entries");
            }
        } else {
            throw std::invalid_argument("Unknown argument: " + std::string(flag));
        }
    }
    if (!valid_id(config.id) || peers.size() != 3 || !peers.contains(config.id)) {
        throw std::invalid_argument("Use --id a|b|c, or configure exactly three members including self");
    }
    std::set<std::string> room_names;
    for (const auto& room : config.rooms) {
        if (!valid_id(room) || !room_names.insert(room).second) {
            throw std::invalid_argument(
                "Room names must be distinct and contain 1-64 ASCII letters, digits, '-' or '_'");
        }
    }
    std::set<std::string> addresses;
    std::size_t index = 0;
    for (const auto& [id, address] : peers) {
        if (!distchat::valid_address(address)) {
            throw std::invalid_argument("Peer address must be host:port with port 1-65535");
        }
        if (!addresses.insert(address).second) {
            throw std::invalid_argument("Each cluster member needs a distinct address");
        }
        config.members[index++] = {id, address};
    }
    if (config.listen.empty()) {
        config.listen = peers.at(config.id);
    }
    if (!distchat::valid_address(config.listen)) {
        throw std::invalid_argument("Listen address must be host:port with port 1-65535");
    }
    if (config.data_directory.empty()) {
        config.data_directory = std::filesystem::path("data") / config.id;
    }
    return config;
}

void create_data_directory(const std::filesystem::path& path) {
    std::vector<std::filesystem::path> missing;
    auto current = std::filesystem::absolute(path).lexically_normal();
    while (!std::filesystem::exists(current)) {
        missing.push_back(current);
        current = current.parent_path();
    }
    std::filesystem::create_directories(path);
    for (const auto& created : missing) {
        distchat::FileDescriptor directory(
            ::open(created.parent_path().c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
        if (directory.get() < 0) {
            distchat::throw_io_error("open data directory parent");
        }
        distchat::sync_file(directory.get(), "fsync data directory parent");
    }
}

}

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--help") {
        std::cout << "Usage: distchat_server --id a|b|c [--data-dir directory] [--listen host:port]\n"
                     "Batching: --batch-size 1-32 --batch-wait-ms 0-100 (defaults: 32, 5).\n"
                     "Rooms: general and spam by default; repeat --room name to replace that list.\n"
                     "Custom cluster: repeat --peer id=host:port for all three members on every server.\n"
                     "Machine-readable key=value events: --event-log file (appended; the console is for people).\n";
        return 0;
    }
    try {
        const auto config = parse(argc, argv);
        create_data_directory(config.data_directory);
        const distchat::ServerLog log(config.id, config.event_log);
        std::string room_list;
        for (const auto& name : config.rooms) {
            room_list += (room_list.empty() ? "" : ", ") + name;
        }
        std::string peer_list;
        for (const auto& member : config.members) {
            peer_list += (peer_list.empty() ? "" : ", ") + member.id + "=" + member.address;
        }
        log.node_line("starting node " + config.id + ": data " + config.data_directory.string() +
                      ", rooms " + room_list + ", cluster " + peer_list + ", batching up to " +
                      std::to_string(config.batching.max_messages) + " messages / " +
                      std::to_string(config.batching.max_wait.count()) + " ms");
        log.node_line("legend: T<n> = Raft term (election epoch); LEADER* = ready room owner, "
                      "LEADER = owner still activating");
        log.node_line("legend: log = replicated entries (chat messages + NOOPs); seq = visible message "
                      "number; NOOP = marker a new leader commits to confirm earlier entries, never shown "
                      "to clients");
        distchat::RoomMap rooms;
        for (const auto& name : config.rooms) {
            rooms.emplace(name, std::make_unique<distchat::Room>(
                config.data_directory / (name + ".wal"), config.id, name, config.members, log,
                config.batching));
        }
        distchat::Services services(rooms);
        grpc::ServerBuilder builder;
        builder.SetMaxReceiveMessageSize(static_cast<int>(distchat::Raft::max_rpc_bytes));
        builder.SetMaxSendMessageSize(static_cast<int>(distchat::Raft::max_rpc_bytes));
        distchat::accept_client_keepalive(builder);
        int port = 0;
        builder.AddListeningPort(config.listen, grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(static_cast<distchat::v1::ChatService::Service*>(&services));
        builder.RegisterService(static_cast<distchat::v1::ReplicationService::Service*>(&services));
        auto server = builder.BuildAndStart();
        if (!server || port == 0) {
            throw std::runtime_error("Could not listen on " + config.listen);
        }
        std::signal(SIGINT, stop_server);
        std::signal(SIGTERM, stop_server);
        log.node_line("listening on " + config.listen + "; Ctrl+C to stop");
        for (const auto& name : config.rooms) {
            std::ostringstream event;
            event << "node=" << config.id << " listening=" << config.listen
                  << " room=" << name << " data=" << config.data_directory;
            log.event(event.str());
        }
        const auto failed = [&] {
            return std::any_of(rooms.begin(), rooms.end(),
                               [](const auto& entry) { return entry.second->failed(); });
        };
        while (!stopping && !failed()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        for (const auto& [name, room] : rooms) {
            room->stop();
        }
        server->Shutdown();
        server->Wait();
        log.node_line(failed() ? "stopped after a fatal room error" : "stopped cleanly",
                      failed() ? distchat::Tone::bad : distchat::Tone::normal);
        return failed() ? 1 : 0;
    } catch (const std::exception& error) {
        std::cerr << "Server failed: " << error.what() << '\n';
        return 1;
    }
}
