#pragma once

#include "chat.pb.h"

#include <grpcpp/grpcpp.h>

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <utility>

namespace distchat {

class ChatSession {
public:
    static constexpr std::size_t capacity = 128;
    explicit ChatSession(std::string client_id) : client_id(std::move(client_id)) {}
    const std::string client_id;

    bool enqueue(v1::ServerEvent event);
    std::optional<v1::ServerEvent> next();
    std::size_t space() const;
    bool closed() const;
    grpc::Status status() const;
    void finish(grpc::Status status);
    void abort(grpc::Status status);
    void attach_cancel(std::function<void()> cancel);
    void interrupt();
    void detach();

private:
    void interrupt_locked();
    mutable std::mutex mutex_;
    std::condition_variable available_;
    std::deque<v1::ServerEvent> events_;
    grpc::Status status_;
    bool closed_ = false;
    bool interrupted_ = false;
    std::function<void()> cancel_;
};

}
