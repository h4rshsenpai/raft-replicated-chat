#include "log_verifier.h"
#include "chat_limits.h"

#include <memory>
#include <set>
#include <stdexcept>

using namespace std;

namespace distchat {

Verification verify_logs(span<const filesystem::path> paths,
                         const string& room, uint64_t committed_index) {
    if (paths.size() < 2 || room.empty()) {
        throw invalid_argument("Verification requires a room and at least two replica WALs");
    }
    Verification result;
    vector<unique_ptr<Wal>> logs;
    for (const auto& path : paths) {
        try {
            logs.push_back(make_unique<Wal>(path, Wal::Access::read_only));
        } catch (const exception& error) {
            throw runtime_error("Cannot verify " + path.string() + ": " + error.what());
        }
        if (logs.back()->state().entries.size() < committed_index) {
            throw runtime_error("Replica is behind the supplied committed boundary: " + path.string());
        }
        result.suffix_entries.push_back(logs.back()->state().entries.size() - committed_index);
    }
    for (size_t i = 0; i < paths.size(); ++i) {
        for (size_t j = 0; j < i; ++j) {
            if (filesystem::equivalent(paths[i], paths[j])) {
                throw invalid_argument("Replica WAL paths must identify distinct files");
            }
        }
    }
    // committed part must match on every replica. the rest can differ, we just report it
    const auto& reference = logs.front()->state().entries;
    for (size_t replica = 1; replica < logs.size(); ++replica) {
        const auto& entries = logs[replica]->state().entries;
        result.suffixes_equal &= entries.size() == reference.size();
        for (size_t i = 0; i < entries.size() && i < reference.size(); ++i) {
            const bool equal = entries[i].SerializeAsString() == reference[i].SerializeAsString();
            if (i < committed_index && !equal) {
                throw runtime_error("Divergent committed prefix in " + paths[replica].string());
            }
            if (i >= committed_index) {
                result.suffixes_equal &= equal;
            }
        }
    }
    // committed messages need seq 1,2,3... with no gaps and no reused ids
    set<pair<string, string>> ids;
    for (size_t i = 0; i < committed_index; ++i) {
        if (!reference[i].has_message()) {
            continue;
        }
        const auto& message = reference[i].message();
        if (message.room_id() != room || message.room_seq() != result.messages.size() + 1 ||
            message.client_id().empty() || message.client_id().size() > max_identifier_bytes ||
            message.message_id().empty() || message.message_id().size() > max_identifier_bytes ||
            message.payload().size() > max_message_bytes ||
            !ids.emplace(message.client_id(), message.message_id()).second) {
            throw runtime_error("Committed room has a gap, duplicate ID or invalid message");
        }
        result.messages.push_back(message);
    }
    return result;
}

}
