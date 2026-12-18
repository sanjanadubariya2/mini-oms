#pragma once

// Minimal RAII wrapper around a POSIX TCP socket (Linux / WSL).
// Connected sockets are non-blocking with TCP_NODELAY set: small order
// messages go out immediately instead of waiting for Nagle's algorithm to
// batch them (which can add tens of milliseconds).

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>

namespace oms {

class TcpSocket {
public:
    // Listening socket on ip:port (port 0 = pick a free one). Throws std::system_error.
    static TcpSocket listen(const std::string& ip, std::uint16_t port, int backlog = 16);

    // Connects to ip:port. Throws std::system_error (e.g. connection refused).
    static TcpSocket connect(const std::string& ip, std::uint16_t port);

    TcpSocket(TcpSocket&& other) noexcept;
    TcpSocket& operator=(TcpSocket&& other) noexcept;
    TcpSocket(const TcpSocket&) = delete;
    TcpSocket& operator=(const TcpSocket&) = delete;
    ~TcpSocket();

    // Listening socket: the next pending connection, or nullopt if none.
    std::optional<TcpSocket> accept();

    // Writes every byte, waiting for buffer space if needed.
    // Throws std::system_error if the peer has gone or the write stalls.
    void send_all(const void* data, std::size_t len);

    // Reads what is available without blocking: bytes read (> 0),
    // 0 if nothing is waiting, -1 if the peer closed the connection.
    long try_read(void* buf, std::size_t cap);

    // True if data (or a close) is ready within timeout_ms.
    bool wait_readable(int timeout_ms) const;

    int fd() const { return fd_; }
    std::uint16_t local_port() const;

private:
    explicit TcpSocket(int fd) : fd_(fd) {}
    void close_fd();

    int fd_ = -1;
};

}  // namespace oms
