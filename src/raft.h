#pragma once

#include "wal.h"
#include "chat_limits.h"

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <variant>
#include <vector>

namespace distchat {

struct RaftTiming {
    std::chrono::milliseconds heartbeat{100};
    std::chrono::milliseconds election_min{600};
    std::chrono::milliseconds election_max{1000};
};

using PeerRequest = std::variant<v1::VoteRequest, v1::AppendRequest>;
using PeerReply = std::variant<v1::VoteResponse, v1::AppendResponse>;

struct OutboundRpc {
    std::string peer_id;
    std::uint64_t serial;
    PeerRequest request;
};

enum class Role { follower, candidate, leader };
const char* role_name(Role role);

struct RaftStatus {
    Role role;
    std::uint64_t term;
    std::string leader_id;
    std::uint64_t commit_index;
    std::uint64_t last_log_index;
    std::uint64_t last_committed_seq;
    bool ready;
};

// Called only by the room worker; tests supply their own clock and RPC delivery.
class Raft {
public:
    using Clock = std::chrono::steady_clock;
    using Time = Clock::time_point;
    static constexpr std::size_t max_rpc_bytes = 1024 * 1024;
    static constexpr std::size_t max_message_bytes = distchat::max_message_bytes;

    Raft(Wal& wal, std::string id, std::string room_id,
         std::array<std::string, 3> members, Time now,
         std::uint32_t seed, RaftTiming timing = {});

    void tick(Time now);
    v1::VoteResponse receive_vote(const v1::VoteRequest& request, Time now);
    v1::AppendResponse receive_append(const v1::AppendRequest& request, Time now);
    void complete(const std::string& peer, std::uint64_t serial,
                  const std::optional<PeerReply>& reply, Time now);
    std::vector<OutboundRpc> take_outbound();
    std::uint64_t propose(const v1::ChatMessage& message, Time now);
    std::uint64_t propose_batch(std::span<const v1::ChatMessage> messages, Time now);
    RaftStatus status() const;
    Time next_deadline() const;
    const std::vector<v1::LogEntry>& entries() const { return wal_.state().entries; }

private:
    static constexpr int max_append_entries = 32;

    struct Progress {
        std::uint64_t next_index = 1;
        std::uint64_t match_index = 0;
        std::uint64_t serial = 0;
        std::uint64_t sent_last_index = 0;
        bool voting = false;
    };

    std::uint64_t term() const { return wal_.state().hard_state.current_term(); }
    std::uint64_t last_index() const { return entries().size(); }
    bool ready() const noexcept {
        return role_ == Role::leader && activation_index_ != 0 && commit_index_ >= activation_index_;
    }
    std::uint64_t term_at(std::uint64_t index) const;
    std::uint64_t sequence_at(std::uint64_t index) const;
    void reset_election(Time now);
    void step_down(std::uint64_t term, Time now);
    void start_election(Time now);
    void become_leader(Time now);
    void emit_append(const std::string& peer);
    void replicate(Time now);
    bool advance_commit();
    void apply_commit(std::uint64_t index);
    void validate_message(const v1::ChatMessage& message) const;
    void validate_identity(const std::string& room, const std::string& sender) const;

    Wal& wal_;
    std::string id_;
    std::string room_id_;
    std::map<std::string, Progress> peers_;
    std::set<std::string> votes_;
    RaftTiming timing_;
    std::mt19937 random_;
    Role role_ = Role::follower;
    std::string leader_id_;
    std::uint64_t commit_index_ = 0;
    std::uint64_t committed_seq_ = 0;
    std::uint64_t activation_index_ = 0;
    std::uint64_t serial_ = 0;
    Time election_deadline_;
    Time heartbeat_deadline_;
    Time last_quorum_;
    std::vector<OutboundRpc> outbound_;
};

}
