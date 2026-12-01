#pragma once

// Harness shared by distchat_demo and the cluster tests: a local three-server
// cluster and a raw Chat stream wrapper.

#include "chat.grpc.pb.h"
#include "channel.h"
#include "process.h"

#include <grpcpp/grpcpp.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace distchat::tools {

struct ClusterOptions {
    std::string server;                  // distchat_server executable
    std::filesystem::path directory;     // holds <id>/ data dirs, <id>.log and <id>.events
    std::vector<std::string> arguments;  // extra flags passed to every server (rooms, batching)
    bool event_logs = false;             // pass --event-log <directory>/<id>.events
};

// Three servers on reserved loopback ports. Nothing starts until start(index).
class LocalCluster {
public:
    explicit LocalCluster(ClusterOptions cluster_options)
        : options(std::move(cluster_options)), addresses(allocate_addresses()) {
        for (std::size_t i = 0; i < ids.size(); ++i) {
            std::filesystem::create_directory(options.directory / ids[i]);
            stubs[i] = v1::ChatService::NewStub(make_channel(addresses[i]));
        }
    }

    void start(std::size_t index) {
        std::vector<std::string> arguments{options.server, "--id", ids[index], "--data-dir",
                                           (options.directory / ids[index]).string()};
        for (std::size_t i = 0; i < ids.size(); ++i) {
            arguments.insert(arguments.end(), {"--peer", ids[i] + "=" + addresses[i]});
        }
        if (options.event_logs) {
            arguments.insert(arguments.end(),
                             {"--event-log", (options.directory / (ids[index] + ".events")).string()});
        }
        arguments.insert(arguments.end(), options.arguments.begin(), options.arguments.end());
        processes[index].start(std::move(arguments), options.directory / (ids[index] + ".log"));
    }

    std::optional<v1::RoomInfo> info(std::size_t index, const std::string& room = "general") {
        if (!processes[index].running()) {
            return std::nullopt;
        }
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(200));
        v1::RoomRequest request;
        request.set_room_id(room);
        v1::RoomInfo response;
        const auto result = stubs[index]->GetRoomInfo(&context, request, &response);
        if (!result.ok()) {
            ++discovery_errors;
            last_info[index] = "error=" + std::to_string(result.error_code()) + " " + result.error_message();
            return std::nullopt;
        }
        ensure(response.room_id() == room, "Room info was routed to another room");
        last_info[index] = response.ShortDebugString();
        return response;
    }

    // First replica reporting ready; does not wait for followers to catch up.
    std::size_t owner(const std::string& room = "general") {
        std::size_t result = 0;
        wait_for([&] {
            for (std::size_t i = 0; i < ids.size(); ++i) {
                const auto state = info(i, room);
                if (state && state->ready()) {
                    result = i;
                    return true;
                }
            }
            return false;
        }, "No ready owner; inspect server logs");
        return result;
    }

    // Waits until every running replica answers, exactly one is ready, and all agree on
    // term, commit index and (when given) the last committed room sequence.
    v1::RoomInfo converge(std::optional<std::uint64_t> sequence, const std::string& room = "general") {
        v1::RoomInfo result;
        wait_for([&] {
            std::array<std::optional<v1::RoomInfo>, 3> states;
            std::optional<std::size_t> owner;
            for (std::size_t i = 0; i < ids.size(); ++i) {
                if (!processes[i].running()) {
                    continue;
                }
                states[i] = info(i, room);
                if (!states[i]) {
                    return false;
                }
                if (states[i]->ready()) {
                    if (owner) {
                        return false;
                    }
                    ensure(states[i]->leader_id() == ids[i], "Follower advertised readiness");
                    owner = i;
                }
            }
            if (!owner) {
                return false;
            }
            const auto& leader_state = *states[*owner];
            if (sequence && leader_state.last_committed_room_seq() != *sequence) {
                return false;
            }
            for (const auto& state : states) {
                if (state && (state->term() != leader_state.term() ||
                              state->commit_index() != leader_state.commit_index() ||
                              state->last_committed_room_seq() != leader_state.last_committed_room_seq())) {
                    return false;
                }
            }
            result = leader_state;
            return true;
        }, "Replicas did not converge to the committed prefix; inspect server logs");
        return result;
    }

    std::size_t owner_index(const v1::RoomInfo& state) const {
        for (std::size_t i = 0; i < ids.size(); ++i) {
            if (ids[i] == state.leader_id()) {
                return i;
            }
        }
        throw std::runtime_error("Unknown elected leader");
    }

    const ClusterOptions options;
    const std::array<std::string, 3> ids{"a", "b", "c"};
    std::array<std::string, 3> addresses;
    std::array<std::unique_ptr<v1::ChatService::Stub>, 3> stubs;
    std::array<std::string, 3> last_info;
    unsigned discovery_errors = 0;
    std::array<Process, 3> processes;
};

// One raw bidi Chat stream past its Open/Ready handshake. Callers decide how to record events.
class ChatStream {
public:
    ChatStream(const std::string& address, std::string room, const std::string& client,
               std::uint64_t after, std::chrono::seconds deadline)
        : room_(std::move(room)), stub_(v1::ChatService::NewStub(make_channel(address))) {
        context_.set_deadline(std::chrono::system_clock::now() + deadline);
        stream_ = stub_->Chat(&context_);
        v1::ClientEvent event;
        event.mutable_open()->set_room_id(room_);
        event.mutable_open()->set_client_id(client);
        event.mutable_open()->set_after_seq(after);
        ensure(stream_->Write(event), "Could not write Open");
        v1::ServerEvent ready;
        ensure(stream_->Read(&ready) && ready.has_ready() && ready.ready().room_id() == room_,
               "Owner did not accept the requested room subscription");
    }

    ~ChatStream() { close(); }
    ChatStream(const ChatStream&) = delete;
    ChatStream& operator=(const ChatStream&) = delete;

    // False means the stream broke; the send's outcome is then unknown.
    bool write_send(const std::string& id, const std::string& payload) {
        v1::ClientEvent event;
        event.mutable_send()->set_message_id(id);
        event.mutable_send()->set_payload(payload);
        return stream_->Write(event);
    }

    bool read(v1::ServerEvent& event) { return stream_->Read(&event); }

    grpc::Status finish() {
        finished_ = true;
        return stream_->Finish();
    }

    void close() {
        if (!finished_) {
            context_.TryCancel();
            stream_->Finish();
            finished_ = true;
        }
    }

    const std::string& room() const { return room_; }

private:
    std::string room_;
    std::unique_ptr<v1::ChatService::Stub> stub_;
    grpc::ClientContext context_;
    std::unique_ptr<grpc::ClientReaderWriter<v1::ClientEvent, v1::ServerEvent>> stream_;
    bool finished_ = false;
};

}
