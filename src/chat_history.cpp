#include "chat_history.h"

#include <stdexcept>

namespace distchat {

void ChatHistory::synchronize(std::span<const v1::LogEntry> entries, std::uint64_t commit_index) {
    if (commit_index < applied_ || commit_index > entries.size() || applied_ > entries.size()) {
        throw std::runtime_error("Chat history lost its committed prefix");
    }
    for (auto index = applied_; index < commit_index; ++index) {
        const auto& entry = entries[index];
        if (entry.kind() != v1::LogEntry::MESSAGE) {
            continue;
        }
        const auto& message = entry.message();
        if (message.room_seq() != sequences_.size() + 1 ||
            !committed_.emplace(Key{message.client_id(), message.message_id()}, index + 1).second) {
            throw std::runtime_error("Committed chat log has a sequence gap or duplicate ID");
        }
        sequences_.push_back(index + 1);
    }
    applied_ = commit_index;
    // A follower can replace an uncommitted suffix without changing its length.
    pending_.clear();
    for (auto index = commit_index; index < entries.size(); ++index) {
        const auto& entry = entries[index];
        if (entry.kind() != v1::LogEntry::MESSAGE) {
            continue;
        }
        const auto& message = entry.message();
        const Key key{message.client_id(), message.message_id()};
        if (committed_.contains(key) || !pending_.emplace(key, index + 1).second) {
            throw std::runtime_error("Logical chat log contains a duplicate retry ID");
        }
    }
}

std::optional<std::uint64_t> ChatHistory::find(const std::string& client,
                                             const std::string& id) const {
    const Key key{client, id};
    if (const auto it = committed_.find(key); it != committed_.end()) {
        return it->second;
    }
    if (const auto it = pending_.find(key); it != pending_.end()) {
        return it->second;
    }
    return std::nullopt;
}

const v1::ChatMessage& ChatHistory::at_sequence(
    std::uint64_t sequence, std::span<const v1::LogEntry> entries) const {
    if (sequence == 0 || sequence > sequences_.size()) {
        throw std::out_of_range("Replay cursor is outside committed history");
    }
    const auto index = sequences_.at(sequence - 1);
    if (index > entries.size()) {
        throw std::runtime_error("Committed replay index is missing from the log");
    }
    return entries[index - 1].message();
}

}
