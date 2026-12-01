#pragma once

#include "chat.grpc.pb.h"
#include "chat_history.h"
#include "chat_session.h"
#include "raft.h"
#include "batch_options.h"
#include "console_log.h"

#include <array>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <exception>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

namespace distchat {

struct PeerAddress {
    std::string id;
    std::string address;
};

class Room {
public:
    Room(const std::filesystem::path& wal_path, std::string id, std::string room_id,
         const std::array<PeerAddress, 3>& members, const ServerLog& log,
         BatchOptions batching = {});
    ~Room();
    Room(const Room&) = delete;
    Room& operator=(const Room&) = delete;

    v1::RoomInfo info();
    v1::VoteResponse vote(const v1::VoteRequest& request);
    v1::AppendResponse append(const v1::AppendRequest& request);
    std::shared_ptr<ChatSession> open(const v1::Open& request);
    void submit(const std::shared_ptr<ChatSession>& session, const v1::ClientEvent& event);
    void close(const std::shared_ptr<ChatSession>& session);
    void output_drained();
    // Called by the server lifecycle thread, never by a room or peer worker.
    void stop();
    bool failed() const noexcept { return failed_.load(); }

private:
    struct Subscription {
        std::shared_ptr<ChatSession> session;
        std::uint64_t next_sequence;
        std::uint64_t replay_end;
        std::map<std::string, std::uint64_t> waiting;
    };
    struct Task {
        std::function<void(Raft&)> run;
        std::function<void(std::exception_ptr)> reject;
        bool external = false;
    };
    struct PeerHealth {
        bool down = false;
        std::uint64_t failures = 0;
        Raft::Time since{};
        Raft::Time last_report{};
    };

    template <typename Function>
    auto call(Function function) -> std::invoke_result_t<Function, Raft&>;
    void run(std::stop_token stop);
    void send(std::stop_token stop);
    void record_peer_result(const std::string& peer, const grpc::Status& result);
    // Console line using the last published term/role; safe from any thread.
    void say(std::string_view text, Tone tone = Tone::normal) const;
    void publish_view();
    void flush_outbound();
    void flush_proposals();
    void observe(const RaftStatus& before);
    void stop_pending(std::exception_ptr error);
    void fail(std::exception_ptr error, const char* description);
    v1::ServerEvent owner_hint() const;
    void pump_sessions();
    void close_sessions();

    const std::string room_id_;
    Wal wal_;
    Raft raft_;
    ChatHistory history_;
    BatchOptions batching_;
    std::vector<v1::ChatMessage> proposals_;
    std::size_t proposal_bytes_ = 0;
    Raft::Time batch_deadline_{};
    std::vector<Subscription> subscriptions_;
    std::string id_;
    const ServerLog& log_;
    // Worker-thread only: collapses repeated failed elections into periodic summaries.
    struct Campaign {
        bool active = false;
        std::uint64_t elections = 0;
        Raft::Time start{};
        Raft::Time last_report{};
    } campaign_;
    // Snapshot of the worker's Raft state for lines written by sender threads.
    std::atomic<std::uint64_t> view_term_{0};
    std::atomic<Role> view_role_{Role::follower};
    std::atomic<bool> view_ready_{false};
    std::map<std::string, std::string> addresses_;
    std::map<std::string, std::unique_ptr<v1::ReplicationService::Stub>> stubs_;
    std::mutex mutex_;
    std::condition_variable_any incoming_;
    std::deque<Task> tasks_;
    bool stopping_ = false;
    bool output_drained_ = false;
    std::atomic<bool> failed_{false};
    std::mutex outgoing_mutex_;
    std::condition_variable_any outgoing_;
    std::deque<OutboundRpc> requests_;
    // Shared by both sender threads; logs reachability changes instead of every failed RPC.
    std::mutex health_mutex_;
    std::map<std::string, PeerHealth> health_;
    std::array<std::jthread, 2> senders_;
    std::jthread worker_;
};

}
