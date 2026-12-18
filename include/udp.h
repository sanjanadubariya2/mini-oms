#pragma once

// Minimal RAII wrapper around a POSIX UDP socket (Linux / WSL).

#include <netinet/in.h>

#include <cstddef>
#include <cstdint>
#include <string>

namespace oms {

class UdpSocket {
public:
    // Bound to bind_ip:port, ready to receive. Port 0 picks a free port (see
    // local_port). The receive buffer request is best effort: Linux caps it at
    // net.core.rmem_max. Throws std::system_error.
    static UdpSocket receiver(std::uint16_t port, const std::string& bind_ip = "127.0.0.1",
                              int rcvbuf_bytes = 4 << 20);

    // Unbound socket that sends every datagram to dest_ip:dest_port.
    static UdpSocket sender(const std::string& dest_ip, std::uint16_t dest_port);

    UdpSocket(UdpSocket&& other) noexcept;
    UdpSocket& operator=(UdpSocket&& other) noexcept;
    UdpSocket(const UdpSocket&) = delete;
    UdpSocket& operator=(const UdpSocket&) = delete;
    ~UdpSocket();

    // Sends one datagram to the sender's destination. Returns false on
    // failure: like a real feed publisher, it doesn't care whether anyone listens.
    bool send(const void* data, std::size_t len);

    // Non-blocking receive of one datagram: its length, or -1 if none is waiting.
    // Longer datagrams are truncated to `cap`. Throws on real socket errors.
    long try_recv(void* buf, std::size_t cap);

    int fd() const { return fd_; }
    std::uint16_t local_port() const;

private:
    explicit UdpSocket(int fd) : fd_(fd) {}
    void close_fd();

    int         fd_ = -1;
    sockaddr_in dest_{};
};

}  // namespace oms
