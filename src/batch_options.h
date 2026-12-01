#pragma once

#include <chrono>
#include <cstddef>
#include <stdexcept>

namespace distchat {

struct BatchOptions {
    std::size_t max_messages = 32;
    std::chrono::milliseconds max_wait{5};
    static constexpr std::size_t max_bytes = 512 * 1024;

    void validate() const {
        if (max_messages == 0 || max_messages > 32 || max_wait.count() < 0 || max_wait.count() > 100) {
            throw std::invalid_argument("Batch size must be 1-32 and batch wait must be 0-100 ms");
        }
    }
};

}
