#pragma once

#include <charconv>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

namespace distchat {

// True if -h or --help appears anywhere in the arguments.
inline bool wants_help(int argc, char** argv) {
    for (int i = 1; i < argc; ++i) {
        const std::string_view flag(argv[i]);
        if (flag == "--help" || flag == "-h") {
            return true;
        }
    }
    return false;
}

inline std::uint64_t unsigned_argument(std::string_view text) {
    std::uint64_t value = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (error != std::errc{} || end != text.data() + text.size()) {
        throw std::invalid_argument("Expected an unsigned integer: " + std::string(text));
    }
    return value;
}

}
