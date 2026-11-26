#include "chat.grpc.pb.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <grpcpp/grpcpp.h>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace {

using namespace std::chrono;

int64_t now_ms() {
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

struct PendingAck {
    bool received = false;
    distchat::ServerAck ack;
};

class ChatClient {
public:
    ChatClient(std::string target,
               std::string client_id,
               std::string room_id,
               uint64_t initial_last_seq,
               int ack_timeout_ms,
               int max_retries)
        : target_(std::move(target)),
          client_id_(std::move(client_id)),
          room_id_(std::move(room_id)),
          last_seq_(initial_last_seq),
          ack_timeout_ms_(ack_timeout_ms),
          max_retries_(max_retries) {}

    bool connect() {
        channel_ = grpc::CreateChannel(target_, grpc::InsecureChannelCredentials());
        stub_ = distchat::ChatService::NewStub(channel_);
        ctx_ = std::make_unique<grpc::ClientContext>();
        stream_ = stub_->ChatStream(ctx_.get());
        if (!stream_) {
            return false;
        }

        // Send initial ConnectRequest with last_seq for gap-free resumption.
        distchat::ClientFrame frame;
        auto* conn = frame.mutable_connect();
        conn->set_client_id(client_id_);
        conn->set_room_id(room_id_);
        conn->set_last_seq(last_seq_.load(std::memory_order_relaxed));

        {
            std::lock_guard<std::mutex> lk(write_mu_);
            if (!stream_->Write(frame)) {
                return false;
            }
        }

        running_.store(true);
        reader_thread_ = std::thread(&ChatClient::read_loop, this);
        return true;
    }

    void disconnect() {
        running_.store(false);
        if (ctx_) {
            ctx_->TryCancel();
        }
        if (reader_thread_.joinable()) {
            reader_thread_.join();
        }
    }

    // Sends a message with automatic retry on ACK timeout using the SAME msg_id.
    // Returns latency in milliseconds if committed/duplicate, or -1.0 on failure.
    double send_with_retry(const std::string& body, distchat::ServerAck* out_ack = nullptr) {
        std::string msg_id = client_id_ + "-" + std::to_string(msg_counter_.fetch_add(1));

        {
            std::lock_guard<std::mutex> lk(ack_mu_);
            pending_acks_[msg_id] = PendingAck{};
        }

        auto t_start = steady_clock::now();

        for (int attempt = 0; attempt <= max_retries_; ++attempt) {
            distchat::ClientFrame frame;
            auto* send = frame.mutable_send_msg();
            send->set_client_id(client_id_);
            send->set_room_id(room_id_);
            send->set_msg_id(msg_id);
            send->set_body(body);
            send->set_client_timestamp_ms(now_ms());

            {
                std::lock_guard<std::mutex> lk(write_mu_);
                if (!stream_->Write(frame)) {
                    std::cerr << "[Client] Stream write failed on attempt " << attempt << "\n";
                    break;
                }
            }

            std::unique_lock<std::mutex> lk(ack_mu_);
            bool got = ack_cv_.wait_for(
                lk, milliseconds(ack_timeout_ms_),
                [&] { return pending_acks_[msg_id].received || !running_.load(); });

            if (got && pending_acks_[msg_id].received) {
                distchat::ServerAck ack = pending_acks_[msg_id].ack;
                pending_acks_.erase(msg_id);
                lk.unlock();

                if (out_ack) *out_ack = ack;

                if (ack.status() == distchat::ACK_STATUS_COMMITTED ||
                    ack.status() == distchat::ACK_STATUS_DUPLICATE) {
                    auto t_end = steady_clock::now();
                    return duration<double, std::milli>(t_end - t_start).count();
                }

                std::cerr << "[Client] Server rejected msg_id=" << msg_id
                          << " status=" << ack.status()
                          << " detail=" << ack.detail()
                          << (ack.owner_hint().empty() ? "" : " owner_hint=" + ack.owner_hint())
                          << "\n";
                return -1.0;
            }

            if (!running_.load()) break;
            std::cerr << "[Client] ACK timeout for msg_id=" << msg_id
                      << " (attempt " << (attempt + 1) << "/" << (max_retries_ + 1)
                      << "), retrying...\n";
        }

        std::lock_guard<std::mutex> lk(ack_mu_);
        pending_acks_.erase(msg_id);
        return -1.0;
    }

    uint64_t last_seq() const { return last_seq_.load(std::memory_order_relaxed); }

private:
    void read_loop() {
        distchat::ServerFrame frame;
        while (running_.load() && stream_->Read(&frame)) {
            if (frame.has_ack()) {
                const auto& ack = frame.ack();
                std::lock_guard<std::mutex> lk(ack_mu_);
                auto it = pending_acks_.find(ack.msg_id());
                if (it != pending_acks_.end()) {
                    it->second.received = true;
                    it->second.ack = ack;
                    ack_cv_.notify_all();
                }
            } else if (frame.has_message()) {
                const auto& msg = frame.message();
                uint64_t prev = last_seq_.load(std::memory_order_relaxed);
                if (msg.seq() > prev) {
                    last_seq_.store(msg.seq(), std::memory_order_relaxed);
                }
                if (!quiet_deliveries_.load(std::memory_order_relaxed)) {
                    std::cout << "[" << msg.room_id() << " #" << msg.seq() << "] "
                              << msg.sender_id() << ": " << msg.body() << "\n";
                }
            } else if (frame.has_error()) {
                std::cerr << "[ServerError] " << frame.error().code()
                          << ": " << frame.error().message() << "\n";
            }
        }
        running_.store(false);
        ack_cv_.notify_all();
    }

public:
    void set_quiet_deliveries(bool q) { quiet_deliveries_.store(q); }

private:
    std::string target_;
    std::string client_id_;
    std::string room_id_;
    std::atomic<uint64_t> last_seq_{0};
    int ack_timeout_ms_;
    int max_retries_;

    std::shared_ptr<grpc::Channel> channel_;
    std::unique_ptr<distchat::ChatService::Stub> stub_;
    std::unique_ptr<grpc::ClientContext> ctx_;
    std::unique_ptr<grpc::ClientReaderWriter<distchat::ClientFrame, distchat::ServerFrame>> stream_;

    std::mutex write_mu_;
    std::mutex ack_mu_;
    std::condition_variable ack_cv_;
    std::unordered_map<std::string, PendingAck> pending_acks_;

    std::atomic<bool> running_{false};
    std::atomic<bool> quiet_deliveries_{false};
    std::atomic<uint64_t> msg_counter_{1};
    std::thread reader_thread_;
};

double percentile(std::vector<double>& sorted, double p) {
    if (sorted.empty()) return 0.0;
    size_t idx = static_cast<size_t>(p * (sorted.size() - 1));
    return sorted[idx];
}

} // namespace

int main(int argc, char** argv) {
    std::string server = "127.0.0.1:50051";
    std::string client_id = "alice";
    std::string room = "general";
    uint64_t last_seq = 0;
    int ack_timeout_ms = 500;
    int max_retries = 3;
    int benchmark_n = 0;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--server" && i + 1 < argc) server = argv[++i];
        else if (arg == "--client-id" && i + 1 < argc) client_id = argv[++i];
        else if (arg == "--room" && i + 1 < argc) room = argv[++i];
        else if (arg == "--last-seq" && i + 1 < argc) last_seq = std::stoull(argv[++i]);
        else if (arg == "--ack-timeout-ms" && i + 1 < argc) ack_timeout_ms = std::stoi(argv[++i]);
        else if (arg == "--max-retries" && i + 1 < argc) max_retries = std::stoi(argv[++i]);
        else if (arg == "--benchmark" && i + 1 < argc) benchmark_n = std::stoi(argv[++i]);
        else if (arg == "--help" || arg == "-h") {
            std::cerr << "Usage: " << argv[0]
                      << " [--server host:port] [--client-id id] [--room name]"
                      << " [--last-seq N] [--ack-timeout-ms ms] [--max-retries N]"
                      << " [--benchmark N]\n";
            return 0;
        }
    }

    ChatClient client(server, client_id, room, last_seq, ack_timeout_ms, max_retries);
    if (!client.connect()) {
        std::cerr << "Failed to connect to " << server << "\n";
        return 1;
    }

    if (benchmark_n > 0) {
        client.set_quiet_deliveries(true);
        std::vector<double> latencies;
        latencies.reserve(benchmark_n);
        int failures = 0;

        for (int i = 0; i < benchmark_n; ++i) {
            double ms = client.send_with_retry("bench-msg-" + std::to_string(i));
            if (ms >= 0.0) latencies.push_back(ms);
            else ++failures;
        }

        std::sort(latencies.begin(), latencies.end());
        std::cout << std::fixed << std::setprecision(3)
                  << "Benchmark complete: sent=" << benchmark_n
                  << " ok=" << latencies.size()
                  << " failed=" << failures
                  << " | p50=" << percentile(latencies, 0.50) << " ms"
                  << " p95=" << percentile(latencies, 0.95) << " ms"
                  << " p99=" << percentile(latencies, 0.99) << " ms\n";
        client.disconnect();
        return failures == 0 ? 0 : 1;
    }

    std::cout << "Connected to " << server << " as " << client_id
              << " in room #" << room << " (last_seq=" << last_seq << ").\n"
              << "Type messages and press Enter. Type /quit to exit.\n";

    std::string line;
    while (std::getline(std::cin, line)) {
        if (line == "/quit") break;
        if (line.empty()) continue;

        distchat::ServerAck ack;
        double ms = client.send_with_retry(line, &ack);
        if (ms >= 0.0) {
            std::cout << "  [ACK] seq=" << ack.seq()
                      << (ack.status() == distchat::ACK_STATUS_DUPLICATE ? " (DUPLICATE)" : "")
                      << " rtt=" << std::fixed << std::setprecision(2) << ms << " ms\n";
        }
    }

    std::cout << "Disconnecting (last_seq=" << client.last_seq() << ")...\n";
    client.disconnect();
    return 0;
}
