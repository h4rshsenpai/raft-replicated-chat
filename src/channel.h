#pragma once

#include <grpcpp/grpcpp.h>

#include <array>
#include <charconv>
#include <memory>
#include <string>
#include <system_error>

namespace distchat {

inline constexpr std::array<const char*, 3> default_addresses{
    "127.0.0.1:50051", "127.0.0.1:50052", "127.0.0.1:50053"};

inline bool valid_address(const std::string& address) {
    const auto separator = address.rfind(':');
    if (separator == std::string::npos || separator == 0 || address.size() > 256) {
        return false;
    }
    unsigned port = 0;
    const auto* begin = address.data() + separator + 1;
    const auto* end = address.data() + address.size();
    const auto result = std::from_chars(begin, end, port);
    return result.ec == std::errc{} && result.ptr == end && port > 0 && port <= 65535;
}

inline std::shared_ptr<grpc::Channel> make_channel(const std::string& address) {
    grpc::ChannelArguments arguments;
    arguments.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, 100);
    // Keep the default handshake timeout; it is separate from retry backoff.
    arguments.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 1000);
    return grpc::CreateCustomChannel(address, grpc::InsecureChannelCredentials(), arguments);
}

// Client streams stay open indefinitely; HTTP/2 keepalive pings detect a vanished
// server (power loss, partition, stopped process) without bounding stream lifetime.
inline constexpr int keepalive_time_ms = 5000;
inline constexpr int keepalive_timeout_ms = 3000;

inline std::shared_ptr<grpc::Channel> make_client_channel(const std::string& address) {
    grpc::ChannelArguments arguments;
    arguments.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, 100);
    arguments.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 1000);
    arguments.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, keepalive_time_ms);
    arguments.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, keepalive_timeout_ms);
    // An idle chat stream sends no data; keep pinging regardless.
    arguments.SetInt(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
    return grpc::CreateCustomChannel(address, grpc::InsecureChannelCredentials(), arguments);
}

// Servers reject pings more frequent than every five minutes by default and
// close the connection; accept the client keepalive interval instead.
inline void accept_client_keepalive(grpc::ServerBuilder& builder) {
    builder.AddChannelArgument(GRPC_ARG_HTTP2_MIN_RECV_PING_INTERVAL_WITHOUT_DATA_MS,
                               keepalive_time_ms / 2);
}

}
