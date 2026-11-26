#include "local_stubs.hpp"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <sys/stat.h>

#ifdef _WIN32
#include <io.h>
#else
#include <unistd.h>
#endif

namespace fs = std::filesystem;

namespace distchat {

namespace {

// Escape newlines/tabs/backslashes so each LogRecord is a single line in the
// plain-text append-only log (easy to inspect and verify with log verifier scripts).
std::string escape_field(const std::string& s) {
    std::string out;
    out.reserve(s.size());
    for (char c : s) {
        if (c == '\\') out += "\\\\";
        else if (c == '\n') out += "\\n";
        else if (c == '\r') out += "\\r";
        else if (c == '\t') out += "\\t";
        else out.push_back(c);
    }
    return out;
}

std::string unescape_field(const std::string& s) {
    std::string out;
    out.reserve(s.size());
    for (size_t i = 0; i < s.size(); ++i) {
        if (s[i] == '\\' && i + 1 < s.size()) {
            char nxt = s[i + 1];
            if (nxt == '\\') { out.push_back('\\'); ++i; continue; }
            if (nxt == 'n') { out.push_back('\n'); ++i; continue; }
            if (nxt == 'r') { out.push_back('\r'); ++i; continue; }
            if (nxt == 't') { out.push_back('\t'); ++i; continue; }
        }
        out.push_back(s[i]);
    }
    return out;
}

bool write_all(int fd, const char* data, size_t len) {
    size_t written = 0;
    while (written < len) {
#ifdef _WIN32
        int n = ::_write(fd, data + written, static_cast<unsigned int>(len - written));
#else
        ssize_t n = ::write(fd, data + written, len - written);
#endif
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        written += static_cast<size_t>(n);
    }
    return true;
}

bool flush_to_disk(int fd) {
#ifdef _WIN32
    return ::_commit(fd) == 0;
#else
    return ::fsync(fd) == 0;
#endif
}

} // namespace

FileLogStore::FileLogStore(std::string data_dir) : data_dir_(std::move(data_dir)) {
    std::error_code ec;
    fs::create_directories(data_dir_, ec);
    load_existing_logs();
}

std::string FileLogStore::sanitize_room_name(const std::string& room_id) {
    std::string safe;
    safe.reserve(room_id.size());
    for (unsigned char c : room_id) {
        if (std::isalnum(c) || c == '-' || c == '_') {
            safe.push_back(static_cast<char>(c));
        } else {
            safe.push_back('_');
        }
    }
    return safe.empty() ? "default" : safe;
}

std::string FileLogStore::room_file_path(const std::string& room_id) const {
    return (fs::path(data_dir_) / (sanitize_room_name(room_id) + ".log")).string();
}

void FileLogStore::load_existing_logs() {
    std::error_code ec;
    if (!fs::exists(data_dir_, ec)) return;

    for (const auto& entry : fs::directory_iterator(data_dir_, ec)) {
        if (!entry.is_regular_file()) continue;
        if (entry.path().extension() == ".log") {
            std::string room_id = entry.path().stem().string();
            load_room_file(room_id, entry.path().string());
        }
    }
}

void FileLogStore::load_room_file(const std::string& room_id, const std::string& path) {
    std::ifstream in(path);
    if (!in.is_open()) return;

    std::string line;
    while (std::getline(in, line)) {
        if (line.empty()) continue;
        std::vector<std::string> cols;
        std::stringstream ss(line);
        std::string item;
        while (std::getline(ss, item, '\t')) {
            cols.push_back(item);
        }
        // Format: seq \t epoch \t room_id \t msg_id \t sender_id \t ts_ms \t body
        if (cols.size() < 7) continue;

        LogRecord rec;
        rec.seq = std::stoull(cols[0]);
        rec.epoch = std::stoull(cols[1]);
        rec.room_id = unescape_field(cols[2]);
        rec.msg_id = unescape_field(cols[3]);
        rec.sender_id = unescape_field(cols[4]);
        rec.server_timestamp_ms = std::stoll(cols[5]);
        rec.body = unescape_field(cols[6]);

        const std::string& key = rec.room_id.empty() ? room_id : rec.room_id;
        auto& rl = rooms_[key];
        rl.records.push_back(rec);
        rl.msg_id_to_seq[rec.msg_id] = rec.seq;
        if (rec.seq > rl.last_seq) rl.last_seq = rec.seq;
        if (rec.epoch > rl.max_epoch) rl.max_epoch = rec.epoch;
    }
}

bool FileLogStore::append_and_fsync(const LogRecord& record) {
    std::lock_guard<std::mutex> lk(mu_);
    auto& rl = rooms_[record.room_id];

    if (rl.msg_id_to_seq.count(record.msg_id) > 0) {
        return true; // Idempotent
    }

    const std::string path = room_file_path(record.room_id);
#ifdef _WIN32
    int fd = ::_open(path.c_str(), _O_WRONLY | _O_CREAT | _O_APPEND | _O_BINARY, _S_IREAD | _S_IWRITE);
#else
    int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
#endif
    if (fd < 0) {
        return false;
    }

    std::ostringstream oss;
    oss << record.seq << '\t'
        << record.epoch << '\t'
        << escape_field(record.room_id) << '\t'
        << escape_field(record.msg_id) << '\t'
        << escape_field(record.sender_id) << '\t'
        << record.server_timestamp_ms << '\t'
        << escape_field(record.body) << '\n';
    const std::string line = oss.str();

    bool ok = write_all(fd, line.data(), line.size());
    if (ok && !flush_to_disk(fd)) {
        ok = false;
    }
#ifdef _WIN32
    ::_close(fd);
#else
    ::close(fd);
#endif

    if (!ok) {
        return false;
    }

    rl.records.push_back(record);
    rl.msg_id_to_seq[record.msg_id] = record.seq;
    if (record.seq > rl.last_seq) rl.last_seq = record.seq;
    if (record.epoch > rl.max_epoch) rl.max_epoch = record.epoch;
    return true;
}

std::vector<LogRecord> FileLogStore::read_after_seq(const std::string& room_id,
                                                    uint64_t last_seq) const {
    std::lock_guard<std::mutex> lk(mu_);
    std::vector<LogRecord> out;
    auto it = rooms_.find(room_id);
    if (it == rooms_.end()) return out;

    for (const auto& rec : it->second.records) {
        if (rec.seq > last_seq) {
            out.push_back(rec);
        }
    }
    return out;
}

uint64_t FileLogStore::get_last_seq(const std::string& room_id) const {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = rooms_.find(room_id);
    return it == rooms_.end() ? 0 : it->second.last_seq;
}

std::optional<uint64_t> FileLogStore::find_seq_by_msg_id(
    const std::string& room_id, const std::string& msg_id) const {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = rooms_.find(room_id);
    if (it == rooms_.end()) return std::nullopt;
    auto mit = it->second.msg_id_to_seq.find(msg_id);
    if (mit == it->second.msg_id_to_seq.end()) return std::nullopt;
    return mit->second;
}

uint64_t FileLogStore::get_current_epoch(const std::string& room_id) const {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = rooms_.find(room_id);
    return it == rooms_.end() ? 1 : it->second.max_epoch;
}

// ============================================================================
// SingleOwnerConsensusStub
// ============================================================================
SingleOwnerConsensusStub::SingleOwnerConsensusStub(
    std::string server_id,
    std::shared_ptr<ILogStore> log_store,
    bool simulate_no_quorum)
    : server_id_(std::move(server_id)),
      log_store_(std::move(log_store)),
      simulate_no_quorum_(simulate_no_quorum) {}

bool SingleOwnerConsensusStub::is_room_owner(const std::string& /*room_id*/) const {
    return true;
}

std::string SingleOwnerConsensusStub::get_owner_hint(const std::string& /*room_id*/) const {
    return server_id_;
}

uint64_t SingleOwnerConsensusStub::current_epoch(const std::string& room_id) const {
    return log_store_->get_current_epoch(room_id);
}

CommitResult SingleOwnerConsensusStub::replicate_and_commit(const LogRecord& record) {
    CommitResult res;
    if (simulate_no_quorum_) {
        res.outcome = CommitOutcome::NO_QUORUM;
        res.detail = "Simulated loss of majority quorum";
        return res;
    }

    if (!log_store_->append_and_fsync(record)) {
        res.outcome = CommitOutcome::STORAGE_ERROR;
        res.detail = "Failed to append_and_fsync to local room log";
        return res;
    }

    res.outcome = CommitOutcome::COMMITTED;
    res.committed_seq = record.seq;
    res.detail = "Committed locally (single-owner stub)";
    return res;
}

} // namespace distchat
