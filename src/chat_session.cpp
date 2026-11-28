#include "chat_session.h"

#include <iostream>
#include <syncstream>
#include <utility>

namespace distchat {

bool ChatSession::enqueue(v1::ServerEvent event) {
    std::unique_lock lock(mutex_);
    if (closed_) {
        return false;
    }
    if (events_.size() == capacity) {
        lock.unlock();
        abort({grpc::StatusCode::RESOURCE_EXHAUSTED, "Slow client exhausted its output queue"});
        return false;
    }
    events_.push_back(std::move(event));
    available_.notify_one();
    return true;
}

std::optional<v1::ServerEvent> ChatSession::next() {
    std::unique_lock lock(mutex_);
    available_.wait(lock, [this] { return closed_ || !events_.empty(); });
    if (events_.empty()) {
        return std::nullopt;
    }
    auto event = std::move(events_.front());
    events_.pop_front();
    return event;
}

std::size_t ChatSession::space() const {
    std::lock_guard lock(mutex_);
    return closed_ ? 0 : capacity - events_.size();
}

bool ChatSession::closed() const {
    std::lock_guard lock(mutex_);
    return closed_;
}

grpc::Status ChatSession::status() const {
    std::lock_guard lock(mutex_);
    return status_;
}

void ChatSession::finish(grpc::Status status) {
    std::lock_guard lock(mutex_);
    if (!closed_) {
        status_ = std::move(status);
        closed_ = true;
    }
    available_.notify_all();
}

void ChatSession::interrupt_locked() {
    if (!interrupted_) {
        interrupted_ = true;
        if (cancel_) {
            cancel_();
        }
    }
}

void ChatSession::abort(grpc::Status status) {
    std::lock_guard lock(mutex_);
    if (!closed_) {
        status_ = std::move(status);
        std::osyncstream(std::cerr) << "client=" << client_id
                                   << " stream_error=" << status_.error_message() << '\n';
    }
    closed_ = true;
    events_.clear();
    interrupt_locked();
    available_.notify_all();
}

void ChatSession::attach_cancel(std::function<void()> cancel) {
    std::lock_guard lock(mutex_);
    cancel_ = std::move(cancel);
    if (interrupted_) {
        cancel_();
    }
}

void ChatSession::interrupt() {
    std::lock_guard lock(mutex_);
    interrupt_locked();
}

void ChatSession::detach() {
    // Serializes with cancellation so the borrowed RPC context cannot outlive Chat.
    std::lock_guard lock(mutex_);
    cancel_ = {};
    closed_ = true;
    events_.clear();
    available_.notify_all();
}

}
