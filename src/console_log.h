#pragma once

#include "raft.h"

#include <chrono>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <syncstream>

#include <unistd.h>

namespace distchat {

// How a console line should stand out; colour is applied only on a terminal.
enum class Tone { normal, good, warn, bad };

// Server output for two audiences: aligned, plain-language lines on the console
// for developers, and optional key=value lines in an event file for tools
// (distchat_demo parses those; nothing parses the console).
class ServerLog {
public:
    explicit ServerLog(std::string node, const std::filesystem::path& event_path = {})
        : node_(std::move(node)), color_(::isatty(STDERR_FILENO) == 1) {
        if (!event_path.empty()) {
            events_ = std::make_unique<std::ofstream>(event_path, std::ios::app);
            if (!events_->good()) {
                throw std::runtime_error("Cannot open event log " + event_path.string());
            }
        }
    }

    const std::string& node() const noexcept { return node_; }

    // A line about one room, showing that room's term and role.
    void room(std::string_view room, std::uint64_t term, Role role, bool ready,
              std::string_view text, Tone tone = Tone::normal) const {
        std::ostringstream line;
        line << prefix(room) << 'T' << std::left << std::setw(4) << term << ' ';
        const auto [badge, colour] = describe(role, ready);
        line << paint(colour, pad(badge, 10)) << paint(tone_colour(tone), text) << '\n';
        std::osyncstream(std::clog) << line.str();
    }

    // A line about the whole node (startup, legend, shutdown).
    void node_line(std::string_view text, Tone tone = Tone::normal) const {
        std::osyncstream(std::clog) << prefix("-") << paint(tone_colour(tone), text) << '\n';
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
    static std::string pad(std::string_view text, std::size_t width) {
        std::string result(text);
        if (result.size() < width) {
            result.append(width - result.size(), ' ');
        }
        return result;
    }

    static std::pair<std::string_view, const char*> describe(Role role, bool ready) {
        switch (role) {
        case Role::leader:
            return ready ? std::pair{std::string_view("LEADER*"), "\033[1;32m"}
                         : std::pair{std::string_view("LEADER"), "\033[33m"};
        case Role::candidate:
            return {"CANDIDATE", "\033[35m"};
        case Role::follower:
            break;
        }
        return {"FOLLOWER", "\033[36m"};
    }

    static const char* tone_colour(Tone tone) {
        switch (tone) {
        case Tone::good: return "\033[32m";
        case Tone::warn: return "\033[33m";
        case Tone::bad: return "\033[1;31m";
        case Tone::normal: break;
        }
        return nullptr;
    }

    std::string paint(const char* colour, std::string_view text) const {
        if (!color_ || colour == nullptr) {
            return std::string(text);
        }
        return std::string(colour) + std::string(text) + "\033[0m";
    }

    std::string prefix(std::string_view room) const {
        const auto now = std::chrono::system_clock::now();
        const auto seconds = std::chrono::system_clock::to_time_t(now);
        const auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(
            now.time_since_epoch()).count() % 1000;
        std::tm local{};
        ::localtime_r(&seconds, &local);
        std::ostringstream text;
        text << std::put_time(&local, "%H:%M:%S") << '.' << std::setfill('0') << std::setw(3) << millis
             << std::setfill(' ') << ' ' << node_ << "  " << pad(room, 8) << ' ';
        return paint("\033[2m", text.str());
    }

    std::string node_;
    bool color_;
    mutable std::mutex event_mutex_;
    std::unique_ptr<std::ofstream> events_;
};

}
