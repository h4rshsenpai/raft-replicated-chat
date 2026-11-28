#include "chat.grpc.pb.h"
#include "chat_limits.h"
#include "client.h"
#include "file_io.h"
#include "rpc.h"
#include "test_support.h"

#include <grpcpp/grpcpp.h>

#include <array>
#include <chrono>
#include <deque>
#include <fstream>
#include <memory>
#include <optional>
#include <sstream>
#include <set>
#include <thread>
#include <vector>

#include <arpa/inet.h>
#include <fcntl.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

extern char** environ;

namespace {

using namespace distchat;
using namespace distchat::test;
using namespace std::chrono_literals;

// Allow cold WSL startup plus gRPC's default 20-second connection attempt.
constexpr auto convergence_timeout = 30s;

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
    ~Process() { stop(); }
    Process() = default;
    Process(const Process&) = delete;
    Process& operator=(const Process&) = delete;

    void start(std::vector<std::string> arguments, const std::filesystem::path& log,
               const std::optional<std::filesystem::path>& input = std::nullopt) {
        check(pid_ < 0, "Process already running");
        FileDescriptor output(::open(log.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0600));
        if (output.get() < 0) {
            throw_io_error("open test server log");
        }
        SpawnActions actions;
        FileDescriptor source;
        if (input) {
            source.reset(::open(input->c_str(), O_RDONLY | O_CLOEXEC));
            if (source.get() < 0) {
                throw_io_error("open test client input");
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
            throw std::system_error(result, std::generic_category(), "start server process");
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
            throw std::system_error(errno, std::generic_category(), "check child process");
        }
        pid_ = -1;
        throw std::runtime_error("Test server exited unexpectedly; wait status=" + std::to_string(status));
    }

    int wait(std::chrono::seconds timeout) {
        check(pid_ > 0, "No test child to wait for");
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            int status = 0;
            const auto result = ::waitpid(pid_, &status, WNOHANG);
            if (result == pid_) {
                pid_ = -1;
                return status;
            }
            if (result < 0 && errno != EINTR) {
                throw_io_error("wait for test client");
            }
            std::this_thread::sleep_for(50ms);
        }
        throw std::runtime_error("Test client did not finish before its deadline");
    }

    int stop(int signal = SIGKILL) noexcept {
        if (pid_ < 0) {
            return 0;
        }
        if (::kill(pid_, signal) < 0 && errno != ESRCH) {
            std::cerr << "Could not stop test server PID " << pid_ << '\n';
            std::abort();
        }
        int status = 0;
        pid_t result = 0;
        do {
            result = ::waitpid(pid_, &status, 0);
        } while (result < 0 && errno == EINTR);
        if (result < 0) {
            std::cerr << "Could not reap test server PID " << pid_ << '\n';
            std::abort();
        }
        pid_ = -1;
        return status;
    }

private:
    pid_t pid_ = -1;
};

std::array<std::string, 3> allocate_addresses() {
    std::array<FileDescriptor, 3> sockets;
    std::array<std::string, 3> addresses;
    for (std::size_t i = 0; i < sockets.size(); ++i) {
        sockets[i].reset(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
        if (sockets[i].get() < 0) {
            throw_io_error("open test socket");
        }
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        if (::bind(sockets[i].get(), reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) {
            throw std::system_error(errno, std::generic_category(), "reserve test port");
        }
        socklen_t size = sizeof(address);
        if (::getsockname(sockets[i].get(), reinterpret_cast<sockaddr*>(&address), &size) < 0) {
            throw std::system_error(errno, std::generic_category(), "read test port");
        }
        addresses[i] = "127.0.0.1:" + std::to_string(ntohs(address.sin_port));
    }
    return addresses;
}

template <typename Predicate>
void wait_for(Predicate predicate, std::string_view failure,
              std::chrono::seconds timeout = convergence_timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return;
        }
        std::this_thread::sleep_for(50ms);
    }
    throw std::runtime_error(std::string(failure));
}

class Conversation {
public:
    Conversation(const std::string& address, std::string client, std::uint64_t after)
        : stub_(v1::ChatService::NewStub(make_channel(address))), cursor(after) {
        context_.set_deadline(std::chrono::system_clock::now() + 30s);
        stream_ = stub_->Chat(&context_);
        v1::ClientEvent event;
        event.mutable_open()->set_room_id("general");
        event.mutable_open()->set_client_id(std::move(client));
        event.mutable_open()->set_after_seq(after);
        check(stream_->Write(event), "Could not write Open");
        v1::ServerEvent ready;
        check(stream_->Read(&ready) && ready.has_ready(), "Owner did not accept chat subscription");
    }

    ~Conversation() { close(); }
    Conversation(const Conversation&) = delete;
    Conversation& operator=(const Conversation&) = delete;

    void send(const std::string& id, const std::string& payload) {
        v1::ClientEvent event;
        event.mutable_send()->set_message_id(id);
        event.mutable_send()->set_payload(payload);
        check(stream_->Write(event), "Could not write Send");
    }

    v1::ServerEvent next() {
        v1::ServerEvent event;
        check(stream_->Read(&event), "Chat ended before the expected event");
        record(event);
        return event;
    }

    std::uint64_t await(const std::string& id) {
        while (!acks.contains(id)) {
            const auto event = next();
            check(!event.has_error() && !event.has_redirect(), "Send was rejected: " + event.ShortDebugString());
        }
        const auto sequence = acks.at(id);
        receive_to(sequence);
        return sequence;
    }

    void receive_to(std::uint64_t sequence) {
        while (cursor < sequence) {
            const auto event = next();
            check(!event.has_error() && !event.has_redirect(), "Delivery was interrupted");
        }
    }

    v1::Error expect_error(v1::Error::Code code) {
        v1::ServerEvent event;
        do {
            event = next();
        } while (!event.has_error());
        check(event.error().code() == code, "Wrong request error");
        return event.error();
    }

    void no_ack(const std::string& id) {
        const auto started = std::chrono::steady_clock::now();
        v1::ServerEvent event;
        while (stream_->Read(&event)) {
            record(event);
            check(!event.has_ack() || event.ack().message_id() != id, "Minority acknowledged a send");
        }
        const auto status = stream_->Finish();
        finished_ = true;
        check(!status.ok() && status.error_code() != grpc::StatusCode::DEADLINE_EXCEEDED &&
                  std::chrono::steady_clock::now() - started < 5s,
              "Lost-majority stream did not close on step-down");
    }

    void close() {
        if (!finished_) {
            context_.TryCancel();
            stream_->Finish();
            finished_ = true;
        }
    }

private:
    void record(const v1::ServerEvent& event) {
        if (event.has_message()) {
            check(event.message().room_seq() == cursor + 1, "Stream duplicated or skipped a sequence");
            ++cursor;
            messages.push_back(event.message());
        }
        if (event.has_ack() && !discard_acks) {
            const auto& ack = event.ack();
            const auto [it, inserted] = acks.emplace(ack.message_id(), ack.room_seq());
            check(inserted || it->second == ack.room_seq(), "Retry changed its acknowledged sequence");
        }
    }

    std::unique_ptr<v1::ChatService::Stub> stub_;
    grpc::ClientContext context_;
    std::unique_ptr<grpc::ClientReaderWriter<v1::ClientEvent, v1::ServerEvent>> stream_;
    bool finished_ = false;

public:
    std::uint64_t cursor;
    bool discard_acks = false;
    std::map<std::string, std::uint64_t> acks;
    std::vector<v1::ChatMessage> messages;
};

void rejected_open(const std::string& address, const std::string& room, const std::string& client,
                   std::uint64_t cursor, v1::Error::Code expected) {
    auto stub = v1::ChatService::NewStub(make_channel(address));
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + 3s);
    auto stream = stub->Chat(&context);
    v1::ClientEvent open;
    open.mutable_open()->set_room_id(room);
    open.mutable_open()->set_client_id(client);
    open.mutable_open()->set_after_seq(cursor);
    check(stream->Write(open), "Could not write invalid Open");
    v1::ServerEvent event;
    check(stream->Read(&event) && event.has_error() && event.error().code() == expected,
          "Invalid Open did not report its specific error");
    while (stream->Read(&event)) {}
    check(!stream->Finish().ok(), "Invalid Open returned success");
}

class Cluster {
public:
    explicit Cluster(std::string server) : executable(std::move(server)), addresses(allocate_addresses()) {
        for (std::size_t i = 0; i < ids.size(); ++i) {
            std::filesystem::create_directory(temporary.path / ids[i]);
            Wal wal(temporary.path / ids[i] / "general.wal");
            if (i < 2) {
                wal.persist_hard_state(1, "a");
                wal.append(std::array{message(1, 1, 1, "durable-prefix")});
            }
            stubs[i] = v1::ChatService::NewStub(
                make_channel(addresses[i]));
        }
    }

    void start(std::size_t index) {
        std::vector<std::string> arguments{executable, "--id", ids[index], "--data-dir",
                                           (temporary.path / ids[index]).string()};
        for (std::size_t i = 0; i < ids.size(); ++i) {
            arguments.push_back("--peer");
            arguments.push_back(ids[i] + "=" + addresses[i]);
        }
        processes[index].start(std::move(arguments), temporary.path / (ids[index] + ".log"));
    }

    std::optional<v1::RoomInfo> info(std::size_t index) {
        if (!processes[index].running()) {
            return std::nullopt;
        }
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + 200ms);
        v1::RoomRequest request;
        request.set_room_id("general");
        v1::RoomInfo response;
        const auto result = stubs[index]->GetRoomInfo(&context, request, &response);
        if (!result.ok()) {
            last_info[index] = "error=" + std::to_string(result.error_code()) + " " + result.error_message();
            return std::nullopt;
        }
        last_info[index] = response.ShortDebugString();
        return response;
    }

    v1::RoomInfo converge(std::optional<std::uint64_t> sequence = 1) {
        v1::RoomInfo result;
        wait_for([&] {
            std::array<std::optional<v1::RoomInfo>, 3> states;
            std::optional<std::size_t> owner;
            for (std::size_t i = 0; i < ids.size(); ++i) {
                if (!processes[i].running()) {
                    continue;
                }
                states[i] = info(i);
                if (!states[i]) {
                    return false;
                }
                if (states[i]->ready()) {
                    if (owner) {
                        return false;
                    }
                    check(states[i]->leader_id() == ids[i], "Follower advertised readiness");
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
            for (std::size_t i = 0; i < ids.size(); ++i) {
                if (!states[i]) {
                    continue;
                }
                if (states[i]->term() != leader_state.term() ||
                    states[i]->commit_index() != leader_state.commit_index() ||
                    states[i]->last_committed_room_seq() != leader_state.last_committed_room_seq()) {
                    return false;
                }
            }
            result = leader_state;
            return true;
        }, "Replicas did not converge to the committed prefix");
        return result;
    }

    void dump_logs() {
        for (std::size_t i = 0; i < ids.size(); ++i) {
            const auto& id = ids[i];
            std::ifstream input(temporary.path / (id + ".log"));
            std::deque<std::string> tail;
            std::string line;
            while (std::getline(input, line)) {
                tail.push_back(line);
                if (tail.size() > 15) {
                    tail.pop_front();
                }
            }
            std::cerr << "--- " << id << " log tail ---\n";
            std::cerr << "last_info: " << last_info[i] << '\n';
            for (const auto& entry : tail) {
                std::cerr << entry << '\n';
            }
        }
    }

    void exercise() {
        for (std::size_t i = 0; i < ids.size(); ++i) {
            start(i);
        }
        const auto first = converge();
        const auto first_owner = owner_index(first);
        check(first.commit_index() >= 2, "Startup failed to commit inherited entries with a NOOP");

        grpc::ClientContext invalid_context;
        v1::RoomRequest missing;
        missing.set_room_id("missing");
        v1::RoomInfo response;
        invalid_context.set_deadline(std::chrono::system_clock::now() + 1s);
        check(stubs[first_owner]->GetRoomInfo(&invalid_context, missing, &response).error_code() ==
                  grpc::StatusCode::NOT_FOUND, "Unknown room did not return NOT_FOUND");
        auto replication = v1::ReplicationService::NewStub(
            make_channel(addresses[first_owner]));
        grpc::ClientContext vote_context;
        vote_context.set_deadline(std::chrono::system_clock::now() + 1s);
        v1::VoteRequest outsider;
        outsider.set_room_id("general");
        outsider.set_candidate_id("outsider");
        outsider.set_term(first.term() + 100);
        v1::VoteResponse vote_response;
        check(replication->RequestVote(&vote_context, outsider, &vote_response).error_code() ==
                  grpc::StatusCode::INVALID_ARGUMENT,
              "Unknown member did not return INVALID_ARGUMENT");
        const auto still_ready = info(first_owner);
        check(still_ready && still_ready->ready() && still_ready->term() == first.term(),
              "Malformed RPC changed state or stopped the room worker");

        processes[first_owner].stop();
        const auto second = converge();
        const auto replacement = owner_index(second);
        check(replacement != first_owner, "Stopped owner remained leader");
        check(second.term() > first.term() && second.commit_index() > first.commit_index(),
              "Failover did not establish a newer committed term");

        start(first_owner);
        const auto rejoined = converge();
        const auto remaining = owner_index(rejoined);
        const auto graceful_peer = (remaining + 1) % ids.size();
        const auto graceful = processes[graceful_peer].stop(SIGTERM);
        check(WIFEXITED(graceful) && WEXITSTATUS(graceful) == 0,
              "Server did not shut down cleanly on SIGTERM");
        for (std::size_t i = 0; i < ids.size(); ++i) {
            if (i != remaining) {
                processes[i].stop();
            }
        }
        wait_for([&] {
            const auto state = info(remaining);
            return state && !state->ready();
        }, "Leader kept advertising readiness without a majority", 5s);
        const auto isolated = info(remaining);
        check(isolated.has_value(), "Isolated server stopped responding");
        const auto until = std::chrono::steady_clock::now() + 1200ms;
        while (std::chrono::steady_clock::now() < until) {
            const auto state = info(remaining);
            check(state && !state->ready() && state->commit_index() == isolated->commit_index(),
                  "A lone server advanced commitment or regained readiness");
            std::this_thread::sleep_for(100ms);
        }
        for (std::size_t i = 0; i < ids.size(); ++i) {
            if (i != remaining) {
                start(i);
            }
        }
        converge();

        for (auto& process : processes) {
            process.stop();
        }
        for (std::size_t i = 0; i < ids.size(); ++i) {
            start(i);
        }
        const auto recovered = converge();
        for (auto& process : processes) {
            process.stop();
        }
        std::vector<v1::LogEntry> reference;
        for (const auto& id : ids) {
            Wal wal(temporary.path / id / "general.wal");
            check(wal.state().entries.size() >= recovered.commit_index(), "Committed log shortened after restart");
            if (reference.empty()) {
                reference = wal.state().entries;
            } else {
                for (std::size_t i = 0; i < recovered.commit_index(); ++i) {
                    check(reference[i].SerializeAsString() == wal.state().entries[i].SerializeAsString(),
                          "Durable committed prefixes disagree");
                }
            }
            check(wal.state().entries[0].message().payload() == "durable-prefix",
                  "Failover or restart lost the inherited message");
        }
    }

    void chat_exercise(const std::string& client_executable) {
        for (std::size_t i = 0; i < ids.size(); ++i) {
            start(i);
        }
        const auto initial = converge();
        const auto owner = owner_index(initial);
        const auto& address = addresses[owner];
        rejected_open(address, "missing", "alice", 0, v1::Error::UNKNOWN_ROOM);
        rejected_open(address, "general", "", 0, v1::Error::INVALID_REQUEST);
        rejected_open(address, "general", "alice", 999999, v1::Error::INVALID_CURSOR);
        {
            auto stub = v1::ChatService::NewStub(make_channel(addresses[(owner + 1) % ids.size()]));
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now() + 3s);
            auto stream = stub->Chat(&context);
            v1::ClientEvent open;
            open.mutable_open()->set_room_id("general");
            open.mutable_open()->set_client_id("observer");
            stream->Write(open);
            v1::ServerEvent event;
            check(stream->Read(&event) && event.has_redirect() &&
                      event.redirect().leader_address() == address,
                  "Follower served stale history instead of redirecting");
            while (stream->Read(&event)) {}
            stream->Finish();
        }
        Conversation alice(address, "alice", 0);
        alice.receive_to(1);
        alice.send("retry", "hello");
        alice.send("retry", "hello");
        check(alice.await("retry") == 2, "Retry consumed another visible sequence");
        Conversation overlapping(address, "alice", 2);
        overlapping.send("retry", "hello");
        check(overlapping.await("retry") == 2, "Retry mappings were isolated to a stream");
        overlapping.close();
        alice.send("retry", "changed");
        alice.expect_error(v1::Error::ID_CONFLICT);
        alice.send("oversized", std::string(max_message_bytes + 1, 'x'));
        alice.expect_error(v1::Error::INVALID_REQUEST);
        alice.send("", "missing-id");
        alice.expect_error(v1::Error::INVALID_REQUEST);
        alice.send(std::string(max_identifier_bytes + 1, 'i'), "invalid-id");
        check(alice.expect_error(v1::Error::INVALID_REQUEST).message_id().empty(),
              "Invalid oversized ID escaped into the output queue");
        alice.discard_acks = true;
        alice.send("lost", "lost-ack");
        alice.receive_to(3);
        check(!alice.acks.contains("lost"), "Fixture did not suppress ACK observation");
        alice.close();
        Conversation retry(address, "alice", 3);
        retry.send("lost", "lost-ack");
        check(retry.await("lost") == 3, "Lost ACK caused a duplicate commit");
        retry.close();

        Conversation bob(address, "bob", 3);
        bob.send("offline-x", "while disconnected");
        check(bob.await("offline-x") == 4, "Wrong sequence after disconnect");
        bob.send("offline-y", "still disconnected");
        check(bob.await("offline-y") == 5, "Second disconnected message was lost");
        Conversation resumed(address, "alice", 3);
        bob.send("live-z", "live during replay");
        check(bob.await("live-z") == 6, "Live send did not commit");
        resumed.receive_to(6);
        check(resumed.messages.size() == 3 &&
                  resumed.messages[2].payload() == "live during replay",
              "Replay/live handoff duplicated or omitted a message");
        bob.send("maximum", std::string(max_message_bytes, 'm'));
        check(bob.await("maximum") == 7, "Maximum valid payload was rejected");
        resumed.close();
        for (unsigned i = 0; i < 160; ++i) {
            const auto id = "bulk-" + std::to_string(i);
            bob.send(id, id);
            check(bob.await(id) == 8 + i, "Bulk send changed room order");
        }
        bob.close();
        Conversation history(address, "history-reader", 7);
        history.receive_to(167);
        check(history.messages.size() == 160, "Chunked replay lost history");
        history.close();
        converge(167);

        std::ostringstream output;
        std::ostringstream diagnostics;
        std::string before_id;
        std::string after_id;
        std::string pending_id;
        std::uint64_t quorum_sequence = 0;
        {
            Client automatic({{addresses.begin(), addresses.end()}, "general", "automatic"},
                             output, diagnostics);
            before_id = automatic.send("before-failover");
            const auto first_delivered = automatic.wait_for_idle(30s);
            if (!first_delivered) {
                automatic.stop();
                throw std::runtime_error("Client did not deliver: " + diagnostics.str());
            }
            const auto first = converge(168);
            const auto failed_owner = owner_index(first);
            processes[failed_owner].stop();
            after_id = automatic.send("during-failover");
            const auto second_delivered = automatic.wait_for_idle(30s);
            if (!second_delivered) {
                automatic.stop();
                throw std::runtime_error("Client did not recover: " + diagnostics.str());
            }
            converge(169);
            start(failed_owner);
            const auto rejoined = converge(169);
            const auto remaining = owner_index(rejoined);
            Conversation minority(addresses[remaining], "minority", 169);
            for (std::size_t i = 0; i < ids.size(); ++i) {
                if (i != remaining) {
                    processes[i].stop();
                }
            }
            minority.send("no-quorum", "pending-quorum");
            minority.send("no-quorum", "pending-quorum");
            minority.no_ack("no-quorum");
            pending_id = automatic.send("pending-client");
            check(!automatic.wait_for_idle(1200ms), "Client completed a send without a majority");
            const auto isolated = info(remaining);
            check(isolated && !isolated->ready() && isolated->last_committed_room_seq() == 169,
                  "Minority changed committed history");
            for (std::size_t i = 0; i < ids.size(); ++i) {
                if (i != remaining) {
                    start(i);
                }
            }
            const auto recovered = converge(std::nullopt);
            Conversation uncertain(addresses[owner_index(recovered)], "minority", 169);
            uncertain.send("no-quorum", "pending-quorum");
            const auto unknown_sequence = uncertain.await("no-quorum");
            check(unknown_sequence >= 170 && unknown_sequence <= 171,
                  "Uncertain retry reused a committed sequence");
            quorum_sequence = unknown_sequence;
            const auto third_delivered = automatic.wait_for_idle(30s);
            automatic.stop();
            check(third_delivered, "Pending client send did not recover: " + diagnostics.str());
            uncertain.close();
        }
        check(output.str().find("before-failover") != std::string::npos &&
                  output.str().find("during-failover") != std::string::npos &&
                  output.str().find("pending-client") != std::string::npos,
              "Resumable client did not display its committed sends");
        std::istringstream view(output.str());
        std::string line;
        std::uint64_t displayed = 0;
        while (std::getline(view, line)) {
            check(!line.empty() && line.front() == '[' && line.find(']') != std::string::npos,
                  "Unexpected client display format");
            check(std::stoull(line.substr(1, line.find(']') - 1)) == ++displayed,
                  "Real client displayed a duplicate or skipped a sequence");
        }
        converge(171);
        const auto input_path = temporary.path / "client-input.txt";
        {
            std::ofstream input(input_path);
            input.exceptions(std::ios::badbit | std::ios::failbit);
            input << "terminal-message\n";
        }
        const auto log = temporary.path / "client.log";
        Process terminal;
        std::vector<std::string> arguments{client_executable, "--client-id", "terminal"};
        for (const auto& peer : addresses) {
            arguments.insert(arguments.end(), {"--server", peer});
        }
        terminal.start(std::move(arguments), log, input_path);
        const auto status = terminal.wait(45s);
        std::ifstream transcript(log);
        const std::string text((std::istreambuf_iterator<char>(transcript)), {});
        check(WIFEXITED(status) && WEXITSTATUS(status) == 0,
              "Terminal client did not exit successfully: " + text);
        check(text.find("[172] terminal: terminal-message") != std::string::npos,
              "Terminal exited before displaying its ACKed message: " + text);
        const auto ack_start = text.find("ack id=");
        check(ack_start != std::string::npos, "Terminal did not report an ACK");
        const auto id_start = ack_start + std::string_view("ack id=").size();
        const auto id_end = text.find(' ', id_start);
        check(id_end != std::string::npos, "Malformed terminal ACK");
        const auto terminal_id = text.substr(id_start, id_end - id_start);
        converge(172);

        for (auto& process : processes) {
            process.stop();
        }
        for (std::size_t i = 0; i < ids.size(); ++i) {
            start(i);
        }
        const auto restarted = converge(172);
        const auto final_owner = owner_index(restarted);
        Conversation old_retry(addresses[final_owner], "alice", 172);
        old_retry.send("lost", "lost-ack");
        check(old_retry.await("lost") == 3, "Full restart lost committed retry IDs");
        old_retry.close();
        Conversation left(addresses[final_owner], "left", 172);
        Conversation right(addresses[final_owner], "right", 172);
        left.send("parallel-left", "parallel-left");
        right.send("parallel-right", "parallel-right");
        const auto left_sequence = left.await("parallel-left");
        const auto right_sequence = right.await("parallel-right");
        check(left_sequence != right_sequence &&
                  std::min(left_sequence, right_sequence) == 173 &&
                  std::max(left_sequence, right_sequence) == 174,
              "Concurrent senders did not receive a single total order");
        left.receive_to(174);
        right.receive_to(174);
        for (std::size_t i = 0; i < 2; ++i) {
            check(left.messages[i].SerializeAsString() == right.messages[i].SerializeAsString(),
                  "Concurrent clients observed different orders");
        }
        left.close();
        right.close();
        const auto settled = converge(174);
        const auto shutdown_owner = owner_index(settled);
        Conversation active(addresses[shutdown_owner], "shutdown-reader", 174);
        const auto graceful = processes[shutdown_owner].stop(SIGTERM);
        check(WIFEXITED(graceful) && WEXITSTATUS(graceful) == 0,
              "Server could not shut down with an active Chat stream");
        active.close();
        for (auto& process : processes) {
            process.stop();
        }
        using Key = std::pair<std::string, std::string>;
        std::map<Key, std::pair<std::uint64_t, std::string>> expected{
            {{"client-1", "message-1"}, {1, "durable-prefix"}},
            {{"alice", "retry"}, {2, "hello"}},
            {{"alice", "lost"}, {3, "lost-ack"}},
            {{"bob", "offline-x"}, {4, "while disconnected"}},
            {{"bob", "offline-y"}, {5, "still disconnected"}},
            {{"bob", "live-z"}, {6, "live during replay"}},
            {{"bob", "maximum"}, {7, std::string(max_message_bytes, 'm')}},
            {{"automatic", before_id}, {168, "before-failover"}},
            {{"automatic", after_id}, {169, "during-failover"}},
            {{"automatic", pending_id}, {170 + 171 - quorum_sequence, "pending-client"}},
            {{"minority", "no-quorum"}, {quorum_sequence, "pending-quorum"}},
            {{"terminal", terminal_id}, {172, "terminal-message"}},
            {{"left", "parallel-left"}, {left_sequence, "parallel-left"}},
            {{"right", "parallel-right"}, {right_sequence, "parallel-right"}},
        };
        for (unsigned i = 0; i < 160; ++i) {
            const auto id = "bulk-" + std::to_string(i);
            expected.emplace(Key{"bob", id}, std::make_pair(8 + i, id));
        }
        check(diagnostics.str().find("ack id=" + pending_id + " seq=" +
                  std::to_string(expected.at({"automatic", pending_id}).first)) != std::string::npos,
              "Client ACK did not identify its original committed message");
        std::vector<v1::LogEntry> reference;
        for (const auto& id : ids) {
            Wal wal(temporary.path / id / "general.wal");
            check(wal.state().entries.size() >= settled.commit_index(), "ACKed log was shortened");
            std::map<std::pair<std::string, std::string>, std::uint64_t> seen;
            std::uint64_t sequence = 0;
            for (std::size_t index = 0; index < settled.commit_index(); ++index) {
                const auto& entry = wal.state().entries[index];
                if (!reference.empty()) {
                    check(reference[index].SerializeAsString() == entry.SerializeAsString(),
                          "Durable committed chat prefixes disagree");
                }
                if (entry.kind() == v1::LogEntry::MESSAGE) {
                    const auto& message = entry.message();
                    const auto& original = expected.at({message.client_id(), message.message_id()});
                    check(message.room_id() == "general" && message.room_seq() == original.first &&
                              message.payload() == original.second,
                          "Committed message differs from the send/ACK oracle");
                    check(message.room_seq() == ++sequence, "Durable room sequence has a gap");
                    check(seen.emplace(std::make_pair(message.client_id(), message.message_id()),
                                       message.room_seq()).second, "Durable log contains a duplicate ID");
                }
            }
            check(sequence == 174 && seen.at({"alice", "lost"}) == 3 &&
                      seen.contains({"automatic", before_id}) && seen.contains({"automatic", after_id}) &&
                      seen.contains({"automatic", pending_id}) && seen.contains({"minority", "no-quorum"}),
                  "Acknowledged conversation did not survive failover/restart");
            reference = wal.state().entries;
        }
    }

    std::size_t owner_index(const v1::RoomInfo& state) const {
        for (std::size_t i = 0; i < ids.size(); ++i) {
            if (ids[i] == state.leader_id()) {
                return i;
            }
        }
        throw std::runtime_error("Unknown elected leader");
    }

    TempDirectory temporary;
    std::string executable;
    const std::array<std::string, 3> ids{"a", "b", "c"};
    std::array<std::string, 3> addresses;
    std::array<std::unique_ptr<v1::ChatService::Stub>, 3> stubs;
    std::array<std::string, 3> last_info;
    std::array<Process, 3> processes;
};

}

int main(int argc, char** argv) {
    if (argc != 2 && argc != 3) {
        std::cerr << "Usage: cluster_test <server-executable> [client-executable]\n";
        return 2;
    }
    try {
        Cluster cluster(argv[1]);
        try {
            if (argc == 3) {
                cluster.chat_exercise(argv[2]);
            } else {
                cluster.exercise();
            }
        } catch (const std::exception&) {
            cluster.dump_logs();
            throw;
        }
        std::cout << "Three-server election, failover, catch-up, no-majority and full restart passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Cluster test failed: " << error.what() << '\n';
        return 1;
    }
}
