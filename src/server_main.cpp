#include "rpc.h"
#include "room.h"
#include "file_io.h"

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <csignal>
#include <filesystem>
#include <iostream>
#include <map>
#include <set>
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
    std::string listen;
    std::array<distchat::PeerAddress, 3> members;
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
        } else if (flag == "--listen") {
            config.listen = value;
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
                     "Custom cluster: repeat --peer id=host:port for all three members on every server.\n";
        return 0;
    }
    try {
        const auto config = parse(argc, argv);
        create_data_directory(config.data_directory);
        distchat::Room room(config.data_directory / "general.wal", config.id, config.members);
        distchat::Services services(room);
        grpc::ServerBuilder builder;
        builder.SetMaxReceiveMessageSize(static_cast<int>(distchat::Raft::max_rpc_bytes));
        builder.SetMaxSendMessageSize(static_cast<int>(distchat::Raft::max_rpc_bytes));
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
        std::cout << "node=" << config.id << " listening=" << config.listen
                  << " room=general data=" << config.data_directory << std::endl;
        while (!stopping && !room.failed()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        room.stop();
        server->Shutdown();
        server->Wait();
        return room.failed() ? 1 : 0;
    } catch (const std::exception& error) {
        std::cerr << "Server failed: " << error.what() << '\n';
        return 1;
    }
}
