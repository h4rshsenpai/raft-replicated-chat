#pragma once

#include "chat.pb.h"

#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace distchat {

// Log indices stay valid across vector reallocations; pointers do not.
class ChatHistory {
public:
    void synchronize(std::span<const v1::LogEntry> entries, std::uint64_t commit_index);
    std::optional<std::uint64_t> find(const std::string& client, const std::string& id) const;
    const v1::ChatMessage& at_sequence(std::uint64_t sequence,
                                     std::span<const v1::LogEntry> entries) const;
    std::uint64_t last_sequence() const { return sequences_.size(); }

private:
    using Key = std::pair<std::string, std::string>;
    std::uint64_t applied_ = 0;
    std::vector<std::uint64_t> sequences_;
    std::map<Key, std::uint64_t> committed_;
    std::map<Key, std::uint64_t> pending_;
};

}
