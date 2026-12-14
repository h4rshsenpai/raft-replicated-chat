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

using namespace std;
using namespace distchat;

namespace {

// set by the signal handler, main loop checks it to shut down
volatile sig_atomic_t stopping = 0;

void stop_server(int) {
    stopping = 1;
}

struct Config {
    string id;
    filesystem::path data_directory;
    filesystem::path event_log;
    string listen;
    array<PeerAddress, 3> members;
    vector<string> rooms{"general", "spam"};
    BatchOptions batching;
};

bool valid_id(const string& id) {
    return !id.empty() && id.size() <= 64 &&
        all_of(id.begin(), id.end(), [](unsigned char value) {
            return (value >= 'a' && value <= 'z') || (value >= 'A' && value <= 'Z') ||
                (value >= '0' && value <= '9') || value == '-' || value == '_';
        });
}

Config parse(int argc, char** argv) {
    Config config;
    map<string, string> peers{
        {"a", default_addresses[0]}, {"b", default_addresses[1]},
        {"c", default_addresses[2]}};
    bool custom_peers = false;
    bool custom_rooms = false;
    for (int i = 1; i < argc; ++i) {
        const string_view flag(argv[i]);
        if (i + 1 == argc) {
            throw invalid_argument("Missing value for " + string(flag));
        }
        const string value(argv[++i]);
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
            const auto count = unsigned_argument(value);
            if (count < 1 || count > 32) {
                throw invalid_argument("Batch size must be 1-32");
            }
            config.batching.max_messages = count;
        } else if (flag == "--batch-wait-ms") {
            const auto wait = unsigned_argument(value);
            if (wait > 100) {
                throw invalid_argument("Batch wait must be 0-100 ms");
            }
            config.batching.max_wait = chrono::milliseconds(wait);
        } else if (flag == "--peer") {
            if (!custom_peers) {
                peers.clear();
                custom_peers = true;
            }
            const auto separator = value.find('=');
            if (separator == string::npos || !valid_id(value.substr(0, separator)) ||
                separator + 1 == value.size() ||
                !peers.emplace(value.substr(0, separator), value.substr(separator + 1)).second) {
                throw invalid_argument("Expected three distinct --peer id=host:port entries");
            }
        } else {
            throw invalid_argument("Unknown argument: " + string(flag));
        }
    }
    if (!valid_id(config.id) || peers.size() != 3 || !peers.contains(config.id)) {
        throw invalid_argument("Use --id a|b|c, or configure exactly three members including self");
    }
    set<string> room_names;
    for (const auto& room : config.rooms) {
        if (!valid_id(room) || !room_names.insert(room).second) {
            throw invalid_argument(
                "Room names must be distinct and contain 1-64 ASCII letters, digits, '-' or '_'");
        }
    }
    set<string> addresses;
    size_t index = 0;
    for (const auto& [id, address] : peers) {
        if (!valid_address(address)) {
            throw invalid_argument("Peer address must be host:port with port 1-65535");
        }
        if (!addresses.insert(address).second) {
            throw invalid_argument("Each cluster member needs a distinct address");
        }
        config.members[index++] = {id, address};
    }
    if (config.listen.empty()) {
        config.listen = peers.at(config.id);
    }
    if (!valid_address(config.listen)) {
        throw invalid_argument("Listen address must be host:port with port 1-65535");
    }
    if (config.data_directory.empty()) {
        config.data_directory = filesystem::path("data") / config.id;
    }
    return config;
}

void create_data_directory(const filesystem::path& path) {
    vector<filesystem::path> missing;
    auto current = filesystem::absolute(path).lexically_normal();
    while (!filesystem::exists(current)) {
        missing.push_back(current);
        current = current.parent_path();
    }
    filesystem::create_directories(path);
    for (const auto& created : missing) {
        FileDescriptor directory(
            ::open(created.parent_path().c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
        if (directory.get() < 0) {
            throw_io_error("open data directory parent");
        }
        sync_file(directory.get(), "fsync data directory parent");
    }
}

}

int main(int argc, char** argv) {
    if (wants_help(argc, argv)) {
        cout << "Usage: distchat_server --id ID [options]\n"
                "\n"
                "Runs one member of a three-node chat cluster.\n"
                "\n"
                "Required:\n"
                "  --id ID              This node's id: a, b or c with the default cluster\n"
                "                       (1-64 letters, digits, '-' or '_' for a custom one)\n"
                "\n"
                "Options:\n"
                "  --data-dir DIR       Where room WALs are stored (default: data/<id>)\n"
                "  --listen HOST:PORT   Address to bind (default: this node's cluster address)\n"
                "  --room NAME          Chat room to host; repeat for several. Giving any --room\n"
                "                       replaces the defaults (general, spam)\n"
                "  --peer ID=HOST:PORT  Cluster member; repeat exactly three times, with the same\n"
                "                       values on every server. Default:\n"
                "                       a=127.0.0.1:50051 b=127.0.0.1:50052 c=127.0.0.1:50053\n"
                "  --batch-size N       Max messages per log write, 1-32 (default: 32)\n"
                "  --batch-wait-ms MS   Max wait to fill a batch, 0-100 (default: 5)\n"
                "  --event-log FILE     Append machine-readable key=value events to FILE\n"
                "                       (the console output is for people only)\n"
                "  -h, --help           Show this help and exit\n"
                "\n"
                "Example (three terminals):\n"
                "  distchat_server --id a\n"
                "  distchat_server --id b\n"
                "  distchat_server --id c\n"
                "Stop a server with Ctrl+C.\n";
        return 0;
    }
    try {
        const auto config = parse(argc, argv);
        create_data_directory(config.data_directory);
        const ServerLog log(config.id, config.event_log);
        string room_list;
        for (const auto& name : config.rooms) {
            room_list += (room_list.empty() ? "" : ", ") + name;
        }
        string peer_list;
        for (const auto& member : config.members) {
            peer_list += (peer_list.empty() ? "" : ", ") + member.id + "=" + member.address;
        }
        log.node_line("starting node " + config.id + ": data " + config.data_directory.string() +
                      ", rooms " + room_list + ", cluster " + peer_list + ", batching up to " +
                      to_string(config.batching.max_messages) + " messages / " +
                      to_string(config.batching.max_wait.count()) + " ms");
        log.node_line("legend: T<n> = Raft term (election epoch); LEADER* = ready room owner, "
                      "LEADER = owner still activating");
        log.node_line("legend: log = replicated entries (chat messages + NOOPs); seq = visible message "
                      "number; NOOP = marker a new leader commits to confirm earlier entries, never shown "
                      "to clients");
        RoomMap rooms;
        for (const auto& name : config.rooms) {
            rooms.emplace(name, make_unique<Room>(
                config.data_directory / (name + ".wal"), config.id, name, config.members, log,
                config.batching));
        }
        Services services(rooms);
        grpc::ServerBuilder builder;
        builder.SetMaxReceiveMessageSize(static_cast<int>(Raft::max_rpc_bytes));
        builder.SetMaxSendMessageSize(static_cast<int>(Raft::max_rpc_bytes));
        accept_client_keepalive(builder);
        int port = 0;
        builder.AddListeningPort(config.listen, grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(static_cast<v1::ChatService::Service*>(&services));
        builder.RegisterService(static_cast<v1::ReplicationService::Service*>(&services));
        auto server = builder.BuildAndStart();
        if (!server || port == 0) {
            throw runtime_error("Could not listen on " + config.listen);
        }
        signal(SIGINT, stop_server);
        signal(SIGTERM, stop_server);
        log.node_line("listening on " + config.listen + "; Ctrl+C to stop");
        for (const auto& name : config.rooms) {
            ostringstream event;
            event << "node=" << config.id << " listening=" << config.listen
                  << " room=" << name << " data=" << config.data_directory;
            log.event(event.str());
        }
        const auto failed = [&] {
            return any_of(rooms.begin(), rooms.end(),
                               [](const auto& entry) { return entry.second->failed(); });
        };
        while (!stopping && !failed()) {
            this_thread::sleep_for(chrono::milliseconds(50));
        }
        for (const auto& [name, room] : rooms) {
            room->stop();
        }
        server->Shutdown();
        server->Wait();
        log.node_line(failed() ? "stopped after a fatal room error" : "stopped cleanly",
                      failed() ? Tone::bad : Tone::normal);
        return failed() ? 1 : 0;
    } catch (const exception& error) {
        cerr << "Server failed: " << error.what() << '\n';
        return 1;
    }
}
