#pragma once

// Minimal RAII wrapper around a POSIX TCP socket (Linux / WSL).
// Connected sockets are non-blocking with TCP_NODELAY set: small order
// messages go out immediately instead of waiting for Nagle's algorithm to
// batch them (which can add tens of milliseconds).

#include <cstddef>
#include <poll.h>

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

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

// The system calls a BufferedConn makes, replaceable so tests can inject partial writes,
// EINTR, EAGAIN and resets. Same contract as ::send / ::recv (return -1 and set errno).
struct IoOps {
    long (*send)(int fd, const void* data, std::size_t len);
    long (*recv)(int fd, void* buf, std::size_t cap);
};
const IoOps& real_io();

struct ConnStats {
    std::uint64_t bytes_out      = 0;
    std::uint64_t bytes_in       = 0;
    std::uint64_t partial_writes = 0;  // send accepted fewer bytes than offered
    std::uint64_t would_block    = 0;  // EAGAIN on send: the rest was queued
    std::uint64_t interrupted    = 0;  // EINTR, retried
    std::uint64_t queued_peak    = 0;  // most bytes ever waiting in the output queue
};

// A connected TCP socket with an output queue. Never blocks and never throws on I/O:
//  - write() sends what the kernel takes now and queues the rest; flush() continues when
//    the socket is writable (poll for POLLOUT while wants_write()).
//  - read() takes everything available (EINTR retried, EAGAIN ends the read).
//  - The peer closing, a reset, EPIPE, any other error, or the queue passing max_queued
//    (a consumer that stopped reading) closes it: closed() turns true and stays true.
// So a slow or dead peer costs a bounded amount of memory and never stalls the caller (B5).
class BufferedConn {
public:
    explicit BufferedConn(TcpSocket s, std::size_t max_queued = 4u << 20, const IoOps* io = &real_io());

    bool write(const void* data, std::size_t len);  // false if closed (now or before)
    bool flush();                                    // false if closed
    template <typename Msg>
    bool write_msg(const Msg& m) { return write(&m, sizeof m); }

    // Appends what is available to `out` (up to `max` bytes in one call): bytes read, 0 if nothing.
    std::size_t read(std::vector<unsigned char>& out, std::size_t max = 1u << 16);

    bool closed() const { return closed_; }
    void close();
    bool wants_write() const { return head_ < out_.size(); }
    std::size_t queued() const { return out_.size() - head_; }
    short poll_events() const { return static_cast<short>(POLLIN | (wants_write() ? POLLOUT : 0)); }
    int fd() const { return closed_ ? -1 : socket_.fd(); }
    const ConnStats& stats() const { return stats_; }

private:
    bool send_some(const unsigned char* p, std::size_t len, std::size_t& sent);

    TcpSocket                  socket_;
    std::size_t                max_queued_;
    const IoOps*               io_;
    std::vector<unsigned char> out_;
    std::size_t                head_   = 0;
    bool                       closed_ = false;
    ConnStats                  stats_;
};

}  // namespace oms
