#pragma once

// Console formatting shared by the server (ServerLog) and the terminal client
// (ClientLog). Header-only and free of Raft types so the client library, which
// links only the protobuf contracts, can include it.

#include <chrono>
#include <cstdint>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <ostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <syncstream>

#include <unistd.h>

namespace distchat {

// How a console line should stand out; colour is applied only on a terminal.
enum class Tone { normal, good, warn, bad, dim, info, accent };

inline bool stderr_is_terminal() {
    return ::isatty(STDERR_FILENO) == 1;
}

inline const char* tone_colour(Tone tone) {
    switch (tone) {
    case Tone::good: return "\033[32m";
    case Tone::warn: return "\033[33m";
    case Tone::bad: return "\033[1;31m";
    case Tone::dim: return "\033[2m";
    case Tone::info: return "\033[36m";
    case Tone::accent: return "\033[35m";
    case Tone::normal: break;
    }
    return nullptr;
}

inline std::string paint(Tone tone, std::string_view text, bool enabled) {
    const char* colour = tone_colour(tone);
    if (!enabled || colour == nullptr) {
        return std::string(text);
    }
    return std::string(colour) + std::string(text) + "\033[0m";
}

inline std::string pad(std::string_view text, std::size_t width) {
    std::string result(text);
    if (result.size() < width) {
        result.append(width - result.size(), ' ');
    }
    return result;
}

// Local wall-clock time as HH:MM:SS.mmm.
inline std::string clock_text() {
    const auto now = std::chrono::system_clock::now();
    const auto seconds = std::chrono::system_clock::to_time_t(now);
    const auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(
        now.time_since_epoch()).count() % 1000;
    std::tm local{};
    ::localtime_r(&seconds, &local);
    std::ostringstream text;
    text << std::put_time(&local, "%H:%M:%S") << '.' << std::setfill('0') << std::setw(3) << millis;
    return text.str();
}

inline std::string seconds_text(std::chrono::steady_clock::duration duration) {
    std::ostringstream text;
    text << std::fixed << std::setprecision(1)
         << std::chrono::duration<double>(duration).count() << " s";
    return text.str();
}

// A node's role in one room as shown in the role column.
struct RoleBadge {
    std::string_view text;
    Tone tone;
};

// Server output for two audiences: aligned, plain-language lines on the console
// for developers, and optional key=value lines in an event file for tools
// (distchat_demo parses those; nothing parses the console).
class ServerLog {
public:
    explicit ServerLog(std::string node, const std::filesystem::path& event_path = {})
        : node_(std::move(node)), color_(stderr_is_terminal()) {
        if (!event_path.empty()) {
            events_ = std::make_unique<std::ofstream>(event_path, std::ios::app);
            if (!events_->good()) {
                throw std::runtime_error("Cannot open event log " + event_path.string());
            }
        }
    }

    const std::string& node() const noexcept { return node_; }

    // A line about one room, showing that room's term and this node's role.
    void room(std::string_view room, std::uint64_t term, RoleBadge role,
              std::string_view text, Tone tone = Tone::normal) const {
        std::ostringstream line;
        line << prefix(room) << 'T' << std::left << std::setw(4) << term << ' '
             << paint(role.tone, pad(role.text, 10), color_) << paint(tone, text, color_) << '\n';
        std::osyncstream(std::clog) << line.str();
    }

    // A line about the whole node (startup, legend, shutdown).
    void node_line(std::string_view text, Tone tone = Tone::normal) const {
        std::osyncstream(std::clog) << prefix("-") << paint(tone, text, color_) << '\n';
    }

    // A machine-readable key=value line; flushed so it survives SIGKILL.
    void event(std::string_view line) const {
        if (!events_) {
            return;
        }
        std::lock_guard lock(event_mutex_);
        *events_ << line << '\n' << std::flush;
    }

private:
    std::string prefix(std::string_view room) const {
        return paint(Tone::dim, clock_text() + ' ' + node_ + "  " + pad(room, 8) + ' ', color_);
    }

    std::string node_;
    bool color_;
    mutable std::mutex event_mutex_;
    std::unique_ptr<std::ofstream> events_;
};

// Terminal-client status lines on its diagnostics stream (stderr). Chat
// messages themselves go to stdout unformatted and never through this class.
class ClientLog {
public:
    enum class Symbol { info, success, problem, waiting, rejected };

    ClientLog(std::ostream& output, bool color) : output_(output), color_(color) {}

    void status(Symbol symbol, std::string_view text) const {
        const auto [mark, tone] = describe(symbol);
        std::osyncstream(output_) << paint(Tone::dim, clock_text(), color_) << ' '
                                  << paint(tone, std::string(1, mark) + ' ' + std::string(text), color_)
                                  << '\n';
    }

private:
    static std::pair<char, Tone> describe(Symbol symbol) {
        switch (symbol) {
        case Symbol::success: return {'+', Tone::good};
        case Symbol::problem: return {'!', Tone::warn};
        case Symbol::waiting: return {'~', Tone::info};
        case Symbol::rejected: return {'x', Tone::bad};
        case Symbol::info: break;
        }
        return {'*', Tone::normal};
    }

    std::ostream& output_;
    bool color_;
};

}
