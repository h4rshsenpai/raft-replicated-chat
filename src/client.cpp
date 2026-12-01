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

struct CancelCall {
    std::shared_ptr<grpc::ClientContext> context;
    ~CancelCall() { context->TryCancel(); }
};

}

Client::Client(ClientConfig config, std::ostream& output, std::ostream& diagnostics)
    : config_(std::move(config)), output_(output), diagnostics_(diagnostics) {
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

void Client::report(const std::string& message) {
    std::osyncstream(diagnostics_) << message << '\n';
}

void Client::fail(const char* description) {
    failed_.store(true);
    report(std::string("client_error: ") + description);
    changed_.notify_all();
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
        pending_.push_back({id, std::move(payload), {}});
    }
    changed_.notify_all();
    return id;
}

void Client::retry() {
    {
        std::lock_guard lock(mutex_);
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
    }
    report("disconnect_requested; retaining cursor and pending IDs");
    if (context) {
        context->TryCancel();
    }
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

bool Client::wait_for_idle(std::chrono::milliseconds timeout) {
    std::unique_lock lock(mutex_);
    changed_.wait_for(lock, timeout, [this] {
        return failed() || stopping_ || (pending_.empty() && cursor_ >= last_ack_);
    });
    return !failed() && pending_.empty() && cursor_ >= last_ack_;
}

std::optional<std::size_t> Client::discover(std::stop_token stop) {
    const auto start = preferred_;
    std::string last_error = "No replica reports a ready owner";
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
            last_error = config_.servers[index] + ": " + status.error_message();
            continue;
        }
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
        report("owner_unavailable: " + last_error + "; retrying");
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
    auto stream = stubs_[server]->Chat(context.get());
    std::jthread writer([&](std::stop_token stop) {
        try {
            write(*stream, context, stop);
        } catch (const std::exception& error) {
            fail(error.what());
            context->TryCancel();
        }
    });
    CancelCall cancel{context};
    v1::ServerEvent event;
    while (stream->Read(&event)) {
        if (!receive(event)) {
            break;
        }
    }
    context->TryCancel();
    writer.request_stop();
    changed_.notify_all();
    writer.join();
    const auto status = stream->Finish();
    bool was_ready = false;
    {
        std::lock_guard lock(mutex_);
        was_ready = ready_;
        ready_ = false;
        active_.reset();
    }
    if (!stop.stop_requested()) {
        report("stream_closed: " + std::to_string(status.error_code()) + " " +
               status.error_message() + "; retrying with saved cursor and IDs");
    }
    return was_ready;
}

void Client::write(grpc::ClientReaderWriter<v1::ClientEvent, v1::ServerEvent>& stream,
                   const std::shared_ptr<grpc::ClientContext>& context, std::stop_token stop) {
    v1::ClientEvent open;
    open.mutable_open()->set_room_id(config_.room);
    open.mutable_open()->set_client_id(config_.client_id);
    open.mutable_open()->set_after_seq(cursor());
    if (!stream.Write(open)) {
        context->TryCancel();
        return;
    }
    {
        std::unique_lock lock(mutex_);
        changed_.wait_for(lock, stop, retry_delay, [this] { return ready_ || stopping_ || failed(); });
        if (!ready_ || stopping_ || failed() || stop.stop_requested()) {
            context->TryCancel();
            return;
        }
    }
    while (!stop.stop_requested()) {
        v1::ClientEvent event;
        {
            std::unique_lock lock(mutex_);
            if (stopping_ || failed()) {
                return;
            }
            const auto now = Clock::now();
            auto next = Clock::time_point::max();
            for (auto& pending : pending_) {
                if (pending.sent == Clock::time_point{} || now - pending.sent >= retry_delay) {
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
            return;
        }
    }
}

bool Client::receive(const v1::ServerEvent& event) {
    std::lock_guard lock(mutex_);
    switch (event.event_case()) {
    case v1::ServerEvent::kReady:
        if (ready_ || event.ready().room_id() != config_.room) {
            throw std::runtime_error("Invalid Ready event");
        }
        ready_ = true;
        report("owner_ready: room=" + config_.room + " server=" + config_.servers[server_] +
               " cursor=" + std::to_string(cursor_) + " pending=" + std::to_string(pending_.size()));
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
            report("delivery_gap; reconnecting from sequence " + std::to_string(cursor_));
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
        report("ack id=" + ack.message_id() + " seq=" + std::to_string(ack.room_seq()));
        changed_.notify_all();
        return true;
    }
    case v1::ServerEvent::kRedirect: {
        const auto hint = std::find(config_.servers.begin(), config_.servers.end(),
                                    event.redirect().leader_address());
        if (hint != config_.servers.end()) {
            preferred_ = static_cast<std::size_t>(hint - config_.servers.begin());
        }
        return false;
    }
    case v1::ServerEvent::kError:
        report("server_error: " + event.error().description());
        if (event.error().code() == v1::Error::RESOURCE_EXHAUSTED) {
            return ready_;
        }
        if (event.error().code() == v1::Error::NOT_READY) {
            return false;
        }
        throw std::runtime_error("Server rejected request: " + event.error().description());
    default:
        throw std::runtime_error("Server sent an empty or unknown event");
    }
}

}
