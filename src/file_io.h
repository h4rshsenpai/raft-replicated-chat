#pragma once

#include <cerrno>
#include <system_error>

#include <unistd.h>

namespace distchat {

class FileDescriptor {
public:
    explicit FileDescriptor(int fd = -1) noexcept : fd_(fd) {}
    ~FileDescriptor() { reset(); }

    FileDescriptor(const FileDescriptor&) = delete;
    FileDescriptor& operator=(const FileDescriptor&) = delete;

    int get() const noexcept { return fd_; }

    void reset(int fd = -1) noexcept {
        if (fd_ != fd) {
            if (fd_ >= 0) {
                ::close(fd_);
            }
            fd_ = fd;
        }
    }

private:
    int fd_;
};

[[noreturn]] inline void throw_io_error(const char* operation) {
    const int error = errno;
    throw std::system_error(error, std::generic_category(), operation);
}

inline void sync_file(int fd, const char* operation) {
    int result = 0;
    // fsync can get interrupted by a signal, just retry
    do {
        result = ::fsync(fd);
    } while (result < 0 && errno == EINTR);
    if (result < 0) {
        throw_io_error(operation);
    }
}

}
