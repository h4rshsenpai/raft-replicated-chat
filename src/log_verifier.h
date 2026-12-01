#pragma once

#include "wal.h"

#include <span>

namespace distchat {

struct Verification {
    std::vector<v1::ChatMessage> messages;
    std::vector<std::size_t> suffix_entries;
    bool suffixes_equal = true;
};

// The boundary comes from a quiesced live cluster, not from WAL length.
Verification verify_logs(std::span<const std::filesystem::path> paths,
                         const std::string& room, std::uint64_t committed_index);

}
