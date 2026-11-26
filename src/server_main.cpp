#include "chat_service_impl.hpp"
#include "local_stubs.hpp"
#include "room_engine.hpp"

#include <csignal>
#include <cstdlib>
#include <grpcpp/grpcpp.h>
#include <iostream>
#include <memory>
#include <string>

namespace {

std::unique_ptr<grpc::Server> g_server;

void handle_signal(int /*sig*/) {
    if (g_server) {
        g_server->Shutdown();
    }
}

void print_usage(const char* prog) {
    std::cerr << "Usage: " << prog
              << " [--id <server_id>] [--port <port>] [--data-dir <dir>]"
              << " [--drop-ack-every <N>] [--no-quorum]\n";
}

} // namespace

int main(int argc, char** argv) {
    std::string server_id = "server-1";
    std::string port = "50051";
    std::string data_dir = "./data/server-1";
    uint64_t drop_ack_every = 0;
    bool simulate_no_quorum = false;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--id" && i + 1 < argc) {
            server_id = argv[++i];
        } else if (arg == "--port" && i + 1 < argc) {
            port = argv[++i];
        } else if (arg == "--data-dir" && i + 1 < argc) {
            data_dir = argv[++i];
        } else if (arg == "--drop-ack-every" && i + 1 < argc) {
            drop_ack_every = std::stoull(argv[++i]);
        } else if (arg == "--no-quorum") {
            simulate_no_quorum = true;
        } else if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            return 0;
        } else {
            std::cerr << "Unknown argument: " << arg << "\n";
            print_usage(argv[0]);
            return 1;
        }
    }

    auto log_store = std::make_shared<distchat::FileLogStore>(data_dir);
    auto consensus = std::make_shared<distchat::SingleOwnerConsensusStub>(
        server_id, log_store, simulate_no_quorum);
    auto engine = std::make_shared<distchat::RoomEngine>(
        log_store, consensus, drop_ack_every);

    distchat::ChatServiceImpl chat_service(engine);

    std::string listen_addr = "0.0.0.0:" + port;
    grpc::ServerBuilder builder;
    builder.AddListeningPort(listen_addr, grpc::InsecureServerCredentials());
    builder.RegisterService(&chat_service);

    g_server = builder.BuildAndStart();
    if (!g_server) {
        std::cerr << "Failed to start gRPC server on " << listen_addr << "\n";
        return 1;
    }

    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    std::cout << "[Server " << server_id << "] Listening on " << listen_addr
              << " | data_dir=" << data_dir
              << " | drop_ack_every=" << drop_ack_every << "\n";

    g_server->Wait();
    std::cout << "[Server " << server_id << "] Shutdown complete.\n";
    return 0;
}
