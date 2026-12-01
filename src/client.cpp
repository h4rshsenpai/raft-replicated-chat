#include "client.h"
#include "chat_limits.h"

#include <algorithm>
#include <iomanip>
#include <random>
#include <set>
#include <sstream>
#include <stdexcept>
#include <syncstream>
#include <utility>

namespace distchat {
namespace {

using namespace std::chrono_literals;
constexpr auto retry_delay = 2s;
constexpr auto discovery_timeout = 400ms;
constexpr std::size_t outbox_capacity = 64;

std::string uuid() {
    std::random_device random;
    std::uniform_int_distribution<unsigned> byte(0, 255);
    std::array<unsigned, 16> bytes{};
    for (auto& value : bytes) {
        value = byte(random);
    }
    bytes[6] = (bytes[6] & 0x0fU) | 0x40U;
    bytes[8] = (bytes[8] & 0x3fU) | 0x80U;
    std::ostringstream text;
    text << std::hex << std::setfill('0');
    for (std::size_t i = 0; i < bytes.size(); ++i) {
        if (i == 4 || i == 6 || i == 8 || i == 10) {
            text << '-';
        }
        text << std::setw(2) << bytes[i];
    }
    return text.str();
}

std::string short_id(const std::string& id) {
    return id.substr(0, 8);
}

std::string preview(const std::string& payload) {
    constexpr std::size_t limit = 32;
    return '"' + (payload.size() <= limit ? payload : payload.substr(0, limit) + "...") + '"';
}

std::string plural(std::size_t count, std::string_view noun) {
    return std::to_string(count) + ' ' + std::string(noun) + (count == 1 ? "" : "s");
}

const char* code_name(grpc::StatusCode code) {
    switch (code) {
    case grpc::StatusCode::OK: return "OK";
    case grpc::StatusCode::CANCELLED: return "CANCELLED";
    case grpc::StatusCode::DEADLINE_EXCEEDED: return "DEADLINE_EXCEEDED";
    case grpc::StatusCode::NOT_FOUND: return "NOT_FOUND";
    case grpc::StatusCode::INVALID_ARGUMENT: return "INVALID_ARGUMENT";
    case grpc::StatusCode::RESOURCE_EXHAUSTED: return "RESOURCE_EXHAUSTED";
    case grpc::StatusCode::UNAVAILABLE: return "UNAVAILABLE";
    case grpc::StatusCode::INTERNAL: return "INTERNAL";
    default: return "gRPC error";
    }
}

// gRPC details are long chains; the last clause names the actual cause.
std::string cause(const grpc::Status& status) {
    const auto& detail = status.error_message();
    const auto separator = detail.rfind(": ");
    const auto text = separator == std::string::npos ? detail : detail.substr(separator + 2);
    if (text.empty()) {
        return code_name(status.error_code());
    }
    return text + " (" + code_name(status.error_code()) + ")";
}

struct CancelCall {
    std::shared_ptr<grpc::ClientContext> context;
    ~CancelCall() { context->TryCancel(); }
};

}

Client::Client(ClientConfig config, std::ostream& output, std::ostream& diagnostics)
    : config_(std::move(config)), output_(output), diagnostics_(diagnostics),
      log_(diagnostics, config_.color) {
    if (config_.client_id.empty()) {
        config_.client_id = uuid();
    }
    if (config_.client_id.size() > max_identifier_bytes || config_.room.empty() ||
        config_.room.size() > 64 || config_.servers.empty() || config_.servers.size() > 3) {
        throw std::invalid_argument("Use a room, a 1-128 byte client ID and one to three server addresses");
    }
    std::set<std::string> unique;
    for (const auto& address : config_.servers) {
        if (!valid_address(address) || !unique.insert(address).second) {
            throw std::invalid_argument("Server addresses must be distinct host:port values");
        }
        stubs_.push_back(v1::ChatService::NewStub(make_client_channel(address)));
    }
    worker_ = std::jthread([this](std::stop_token stop) {
        try {
            run(stop);
        } catch (const std::exception& error) {
            fail(error.what());
        }
    });
}

Client::~Client() {
    stop();
}

void Client::report(ClientLog::Symbol symbol, const std::string& message) const {
    log_.status(symbol, message);
}

void Client::fail(const char* description) {
    failed_.store(true);
    report(ClientLog::Symbol::rejected, std::string("client error: ") + description +
           "; pending messages have an unknown outcome");
    changed_.notify_all();
}

// Called after each failed discovery round: one line when the outage starts,
// then a summary every 10 seconds until an owner is connected again.
void Client::report_outage(const std::string& summary) {
    const auto now = Clock::now();
    ++outage_attempts_;
    if (!outage_start_) {
        outage_start_ = now;
    }
    if (outage_attempts_ == 1) {
        last_outage_report_ = now;
        report(ClientLog::Symbol::waiting, "looking for room owner: " + summary);
    } else if (now - last_outage_report_ >= std::chrono::seconds(10)) {
        last_outage_report_ = now;
        report(ClientLog::Symbol::waiting, "still looking after " + seconds_text(now - *outage_start_) +
               " (" + plural(outage_attempts_, "attempt") + "): " + summary);
    }
}

std::string Client::send(std::string payload) {
    if (payload.size() > max_message_bytes) {
        throw std::invalid_argument("Message exceeds 16 KiB");
    }
    auto id = uuid();
    {
        std::lock_guard lock(mutex_);
        if (stopping_ || failed()) {
            throw std::runtime_error("Client is unavailable");
        }
        if (pending_.size() >= outbox_capacity) {
            throw std::overflow_error("Client outbox is full; wait for ACKs before sending more");
        }
        if (!ready_) {
            report(ClientLog::Symbol::waiting, "queued " + preview(payload) + " (msg " + short_id(id) +
                   "); not connected yet, will send when an owner is found");
        }
        pending_.push_back({id, std::move(payload), {}});
    }
    changed_.notify_all();
    return id;
}

void Client::retry() {
    {
        std::lock_guard lock(mutex_);
        if (pending_.empty()) {
            report(ClientLog::Symbol::info, "/retry: nothing pending");
        } else {
            report(ClientLog::Symbol::info,
                   "/retry: resending " + plural(pending_.size(), "pending message") + " with original IDs");
        }
        for (auto& pending : pending_) {
            pending.sent = {};
        }
    }
    changed_.notify_all();
}

void Client::disconnect() {
    std::shared_ptr<grpc::ClientContext> context;
    {
        std::lock_guard lock(mutex_);
        context = active_;
        disconnect_requested_ = context != nullptr;
    }
    if (!context) {
        report(ClientLog::Symbol::info, "/disconnect: not connected; nothing to drop");
        return;
    }
    context->TryCancel();
}

void Client::stop() {
    worker_.request_stop();
    std::shared_ptr<grpc::ClientContext> context;
    {
        std::lock_guard lock(mutex_);
        stopping_ = true;
        context = active_;
    }
    changed_.notify_all();
    if (context) {
        context->TryCancel();
    }
    if (worker_.joinable()) {
        worker_.join();
    }
    std::lock_guard lock(mutex_);
    active_.reset();
}

std::uint64_t Client::cursor() const {
    std::lock_guard lock(mutex_);
    return cursor_;
}

std::size_t Client::pending() const {
    std::lock_guard lock(mutex_);
    return pending_.size();
}

bool Client::wait_for_idle(std::chrono::milliseconds timeout) {
    std::unique_lock lock(mutex_);
    changed_.wait_for(lock, timeout, [this] {
        return failed() || stopping_ || (pending_.empty() && cursor_ >= last_ack_);
    });
    return !failed() && pending_.empty() && cursor_ >= last_ack_;
}

std::optional<std::size_t> Client::discover(std::stop_token stop) {
    const auto start = preferred_;
    std::string last_error;
    std::size_t reachable = 0;
    for (std::size_t offset = 0; offset < stubs_.size(); ++offset) {
        if (stop.stop_requested()) {
            return std::nullopt;
        }
        const auto index = (start + offset) % stubs_.size();
        grpc::ClientContext context;
        context.set_wait_for_ready(true);
        context.set_deadline(std::chrono::system_clock::now() + discovery_timeout);
        v1::RoomRequest request;
        request.set_room_id(config_.room);
        v1::RoomInfo info;
        const auto status = stubs_[index]->GetRoomInfo(&context, request, &info);
        if (status.error_code() == grpc::StatusCode::NOT_FOUND) {
            throw std::runtime_error("Unknown room: " + config_.room);
        }
        if (!status.ok()) {
            last_error = config_.servers[index] + " " + cause(status);
            continue;
        }
        ++reachable;
        if (info.room_id() != config_.room) {
            throw std::runtime_error("Discovery returned a different room");
        }
        if (info.ready()) {
            preferred_ = index;
            return index;
        }
        const auto hint = std::find(config_.servers.begin(), config_.servers.end(), info.leader_address());
        if (hint != config_.servers.end()) {
            preferred_ = static_cast<std::size_t>(hint - config_.servers.begin());
        }
    }
    if (!stop.stop_requested()) {
        report_outage(reachable == 0
            ? "no server reachable (last: " + last_error + ")"
            : std::to_string(reachable) + " of " + std::to_string(stubs_.size()) +
                  " servers reachable, none is a ready owner (election in progress or no majority)");
    }
    return std::nullopt;
}

void Client::run(std::stop_token stop) {
    std::mt19937 random(std::random_device{}());
    std::uniform_int_distribution<int> jitter(80, 120);
    unsigned failures = 0;
    while (!stop.stop_requested() && !failed()) {
        if (const auto server = discover(stop); server && !stop.stop_requested()) {
            if (connect(*server, stop)) {
                failures = 0;
            }
        }
        if (stop.stop_requested() || failed()) {
            break;
        }
        const auto base = std::min(2000U, 200U << failures);
        failures = std::min(failures + 1, 4U);
        const auto backoff = std::chrono::milliseconds(base * jitter(random) / 100);
        std::unique_lock lock(mutex_);
        changed_.wait_for(lock, stop, backoff, [this] { return stopping_ || failed(); });
    }
}

bool Client::connect(std::size_t server, std::stop_token stop) {
    // No deadline: channel keepalive (make_client_channel) ends the blocking
    // Read below if the server stops responding.
    auto context = std::make_shared<grpc::ClientContext>();
    {
        std::lock_guard lock(mutex_);
        if (stopping_) {
            return false;
        }
        ready_ = false;
        server_ = server;
        active_ = context;
        for (auto& pending : pending_) {
            pending.sent = {};
        }
    }
    close_reason_.clear();
    auto stream = stubs_[server]->Chat(context.get());
    std::atomic<bool> ready_timeout{false};
    std::jthread writer([&](std::stop_token stop) {
        try {
            if (!write(*stream, context, stop)) {
                ready_timeout.store(true);
            }
        } catch (const std::exception& error) {
            fail(error.what());
            context->TryCancel();
        }
    });
    CancelCall cancel{context};
    v1::ServerEvent event;
    bool client_ended = false;
    while (stream->Read(&event)) {
        if (!receive(event)) {
            client_ended = true;
            break;
        }
    }
    // When the server or network ended the call, its status is already final:
    // collect it before cancelling so the reported reason is the real one.
    if (client_ended) {
        context->TryCancel();
    }
    writer.request_stop();
    changed_.notify_all();
    writer.join();
    const auto status = stream->Finish();
    bool was_ready = false;
    bool requested = false;
    std::size_t pending = 0;
    std::uint64_t resume = 0;
    {
        std::lock_guard lock(mutex_);
        was_ready = ready_;
        ready_ = false;
        active_.reset();
        requested = std::exchange(disconnect_requested_, false);
        pending = pending_.size();
        resume = cursor_;
    }
    if (stop.stop_requested() || failed()) {
        return was_ready;
    }
    const auto& address = config_.servers[server];
    const auto waiting = pending == 0 ? std::string() : "; " + plural(pending, "message") + " pending";
    if (requested) {
        report(ClientLog::Symbol::info, "/disconnect: dropped stream to " + address +
               "; will resume after #" + std::to_string(resume) + waiting);
    } else if (!close_reason_.empty()) {
        report(ClientLog::Symbol::problem, close_reason_ + waiting);
    } else if (ready_timeout.load()) {
        report(ClientLog::Symbol::problem, address + " did not confirm it owns the room within 2 s; "
               "looking again" + waiting);
    } else {
        report(ClientLog::Symbol::problem, "lost owner " + address + ": " + cause(status) + waiting);
    }
    if (!outage_start_) {
        outage_start_ = Clock::now();
        outage_attempts_ = 0;
    }
    return was_ready;
}

bool Client::write(grpc::ClientReaderWriter<v1::ClientEvent, v1::ServerEvent>& stream,
                   const std::shared_ptr<grpc::ClientContext>& context, std::stop_token stop) {
    v1::ClientEvent open;
    open.mutable_open()->set_room_id(config_.room);
    open.mutable_open()->set_client_id(config_.client_id);
    open.mutable_open()->set_after_seq(cursor());
    if (!stream.Write(open)) {
        context->TryCancel();
        return true;
    }
    {
        std::unique_lock lock(mutex_);
        changed_.wait_for(lock, stop, retry_delay, [this] { return ready_ || stopping_ || failed(); });
        if (!ready_ || stopping_ || failed() || stop.stop_requested()) {
            const bool timed_out = !ready_ && !stopping_ && !failed() && !stop.stop_requested();
            context->TryCancel();
            return !timed_out;
        }
    }
    while (!stop.stop_requested()) {
        v1::ClientEvent event;
        {
            std::unique_lock lock(mutex_);
            if (stopping_ || failed()) {
                return true;
            }
            const auto now = Clock::now();
            auto next = Clock::time_point::max();
            for (auto& pending : pending_) {
                if (pending.sent == Clock::time_point{} || now - pending.sent >= retry_delay) {
                    if (pending.sent != Clock::time_point{} && !pending.resent) {
                        pending.resent = true;
                        report(ClientLog::Symbol::waiting, "no ACK for msg " + short_id(pending.id) +
                               " after 2 s; resending with the same ID (server deduplicates)");
                    }
                    event.mutable_send()->set_message_id(pending.id);
                    event.mutable_send()->set_payload(pending.payload);
                    pending.sent = now;
                    break;
                }
                next = std::min(next, pending.sent + retry_delay);
            }
            if (!event.has_send()) {
                changed_.wait_until(lock, stop, next, [this] {
                    return stopping_ || failed() || std::any_of(pending_.begin(), pending_.end(),
                        [](const auto& value) { return value.sent == Clock::time_point{}; });
                });
                continue;
            }
        }
        if (!stream.Write(event)) {
            context->TryCancel();
            return true;
        }
    }
    return true;
}

bool Client::receive(const v1::ServerEvent& event) {
    std::lock_guard lock(mutex_);
    switch (event.event_case()) {
    case v1::ServerEvent::kReady:
        if (ready_ || event.ready().room_id() != config_.room) {
            throw std::runtime_error("Invalid Ready event");
        }
        ready_ = true;
        {
            std::string text = "connected to room owner " + config_.servers[server_];
            if (outage_start_) {
                text += " after " + seconds_text(Clock::now() - *outage_start_);
            }
            text += "; receiving after #" + std::to_string(cursor_);
            if (pending_.empty()) {
                text += "; nothing pending";
            } else {
                text += "; resending " + plural(pending_.size(), "pending message") + " (same IDs)";
            }
            report(ClientLog::Symbol::success, text);
            outage_start_.reset();
            outage_attempts_ = 0;
        }
        changed_.notify_all();
        return true;
    case v1::ServerEvent::kMessage: {
        const auto& message = event.message();
        if (!ready_ || message.room_id() != config_.room || message.room_seq() == 0 ||
            message.client_id().empty() || message.message_id().empty() ||
            message.client_id().size() > max_identifier_bytes ||
            message.message_id().size() > max_identifier_bytes ||
            message.payload().size() > max_message_bytes) {
            throw std::runtime_error("Invalid delivered message");
        }
        if (message.room_seq() <= cursor_) {
            return true;
        }
        if (message.room_seq() - cursor_ != 1) {
            close_reason_ = "gap: received #" + std::to_string(message.room_seq()) + " after #" +
                std::to_string(cursor_) + "; reconnecting to replay from #" + std::to_string(cursor_);
            return false;
        }
        std::osyncstream output(output_);
        output << '[' << message.room_seq() << "] " << message.client_id()
               << ": " << message.payload() << '\n';
        output.emit();
        if (!output.good() || !output_.good()) {
            throw std::runtime_error("Could not display delivered message");
        }
        cursor_ = message.room_seq();
        changed_.notify_all();
        return true;
    }
    case v1::ServerEvent::kAck: {
        const auto& ack = event.ack();
        if (!ready_ || ack.message_id().empty() || ack.message_id().size() > max_identifier_bytes ||
            ack.room_seq() == 0) {
            throw std::runtime_error("Invalid ACK");
        }
        const auto it = std::find_if(pending_.begin(), pending_.end(),
                                    [&](const auto& value) { return value.id == ack.message_id(); });
        if (it == pending_.end()) {
            const auto known = acknowledged_.find(ack.message_id());
            if (known == acknowledged_.end() || known->second != ack.room_seq()) {
                throw std::runtime_error("ACK does not match a known send");
            }
            return true;
        }
        acknowledged_.emplace(ack.message_id(), ack.room_seq());
        pending_.erase(it);
        last_ack_ = std::max(last_ack_, ack.room_seq());
        report(ClientLog::Symbol::success, "#" + std::to_string(ack.room_seq()) +
               " committed on a majority (ack id=" + ack.message_id() + " seq=" +
               std::to_string(ack.room_seq()) + ")");
        changed_.notify_all();
        return true;
    }
    case v1::ServerEvent::kRedirect: {
        const auto hint = std::find(config_.servers.begin(), config_.servers.end(),
                                    event.redirect().leader_address());
        if (hint != config_.servers.end()) {
            preferred_ = static_cast<std::size_t>(hint - config_.servers.begin());
        }
        const auto& leader = event.redirect().leader_address();
        close_reason_ = config_.servers[server_] + " is not the room owner (ownership changed); " +
            (leader.empty() ? std::string("no new owner known yet") : "following hint " + leader);
        return false;
    }
    case v1::ServerEvent::kError: {
        const auto& error = event.error();
        const auto about = error.message_id().empty() ? std::string()
                                                      : " msg " + short_id(error.message_id());
        if (error.code() == v1::Error::RESOURCE_EXHAUSTED) {
            report(ClientLog::Symbol::problem, "server busy" + about + ": " + error.description());
            return ready_;
        }
        if (error.code() == v1::Error::NOT_READY) {
            close_reason_ = config_.servers[server_] + " is not ready to own the room: " +
                error.description();
            return false;
        }
        throw std::runtime_error("server rejected" + about + ": " + error.description());
    }
    default:
        throw std::runtime_error("Server sent an empty or unknown event");
    }
}

}
