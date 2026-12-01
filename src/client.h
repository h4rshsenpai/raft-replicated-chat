#pragma once

#include "channel.h"
#include "console_log.h"
#include "chat.grpc.pb.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <ostream>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace distchat {

struct ClientConfig {
    std::vector<std::string> servers{default_addresses.begin(), default_addresses.end()};
    std::string room = "general";
    std::string client_id;
    bool color = false;
};

class Client {
public:
    Client(ClientConfig config, std::ostream& output, std::ostream& diagnostics);
    ~Client();
    Client(const Client&) = delete;
    Client& operator=(const Client&) = delete;

    std::string send(std::string payload);
    void retry();
    void disconnect();
    bool wait_for_idle(std::chrono::milliseconds timeout);
    void stop();
    std::uint64_t cursor() const;
    std::size_t pending() const;
    bool failed() const noexcept { return failed_.load(); }
    const std::string& client_id() const { return config_.client_id; }

private:
    using Clock = std::chrono::steady_clock;
    struct Pending {
        std::string id;
        std::string payload;
        Clock::time_point sent{};
        bool resent = false;
    };

    void run(std::stop_token stop);
    std::optional<std::size_t> discover(std::stop_token stop);
    bool connect(std::size_t server, std::stop_token stop);
    // Returns false only when the server never confirmed it owns the room.
    bool write(grpc::ClientReaderWriter<v1::ClientEvent, v1::ServerEvent>& stream,
               const std::shared_ptr<grpc::ClientContext>& context, std::stop_token stop);
    bool receive(const v1::ServerEvent& event);
    void report(ClientLog::Symbol symbol, const std::string& message) const;
    void report_outage(const std::string& summary);
    void fail(const char* description);

    ClientConfig config_;
    std::ostream& output_;
    std::ostream& diagnostics_;
    ClientLog log_;
    std::vector<std::unique_ptr<v1::ChatService::Stub>> stubs_;
    mutable std::mutex mutex_;
    std::condition_variable_any changed_;
    std::deque<Pending> pending_;
    std::map<std::string, std::uint64_t> acknowledged_;
    std::uint64_t cursor_ = 0;
    std::uint64_t last_ack_ = 0;
    bool ready_ = false;
    bool stopping_ = false;
    std::atomic<bool> failed_{false};
    std::shared_ptr<grpc::ClientContext> active_;
    std::size_t preferred_ = 0;
    std::size_t server_ = 0;
    // Run-thread only: why the current stream ended (set by receive), and the
    // outage being reported while no ready owner is connected.
    std::string close_reason_;
    std::string last_discovery_;
    std::optional<Clock::time_point> outage_start_;
    Clock::time_point last_outage_report_{};
    unsigned outage_attempts_ = 0;
    bool disconnect_requested_ = false;
    std::jthread worker_;
};

}
