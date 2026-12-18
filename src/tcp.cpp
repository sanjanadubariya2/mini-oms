#include "tcp.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <stdexcept>
#include <system_error>

namespace oms {
namespace {

[[noreturn]] void throw_errno(const std::string& what) {
    throw std::system_error(errno, std::generic_category(), what);
}

sockaddr_in make_addr(const std::string& ip, std::uint16_t port) {
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons(port);
    if (::inet_pton(AF_INET, ip.c_str(), &a.sin_addr) != 1) throw std::invalid_argument("bad IPv4 address: " + ip);
    return a;
}

void set_nonblocking(int fd) {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) throw_errno("fcntl O_NONBLOCK");
}

void set_nodelay(int fd) {
    const int one = 1;
    if (::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one) < 0) throw_errno("setsockopt TCP_NODELAY");
}

int open_tcp() {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) throw_errno("socket");
    return fd;
}

}  // namespace

TcpSocket TcpSocket::listen(const std::string& ip, std::uint16_t port, int backlog) {
    TcpSocket s(open_tcp());
    const int one = 1;
    ::setsockopt(s.fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);  // restart without waiting out TIME_WAIT
    const sockaddr_in a = make_addr(ip, port);
    if (::bind(s.fd_, reinterpret_cast<const sockaddr*>(&a), sizeof a) < 0) {
        throw_errno("bind " + ip + ":" + std::to_string(port));
    }
    if (::listen(s.fd_, backlog) < 0) throw_errno("listen");
    set_nonblocking(s.fd_);
    return s;
}

TcpSocket TcpSocket::connect(const std::string& ip, std::uint16_t port) {
    TcpSocket s(open_tcp());
    const sockaddr_in a = make_addr(ip, port);
    if (::connect(s.fd_, reinterpret_cast<const sockaddr*>(&a), sizeof a) < 0) {
        throw_errno("connect " + ip + ":" + std::to_string(port));
    }
    set_nodelay(s.fd_);
    set_nonblocking(s.fd_);
    return s;
}

TcpSocket::TcpSocket(TcpSocket&& other) noexcept : fd_(other.fd_) { other.fd_ = -1; }

TcpSocket& TcpSocket::operator=(TcpSocket&& other) noexcept {
    if (this != &other) {
        close_fd();
        fd_ = other.fd_;
        other.fd_ = -1;
    }
    return *this;
}

TcpSocket::~TcpSocket() { close_fd(); }

void TcpSocket::close_fd() {
    if (fd_ >= 0) ::close(fd_);
    fd_ = -1;
}

std::optional<TcpSocket> TcpSocket::accept() {
    const int fd = ::accept(fd_, nullptr, nullptr);
    if (fd < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR || errno == ECONNABORTED) return std::nullopt;
        throw_errno("accept");
    }
    TcpSocket s(fd);
    set_nodelay(fd);
    set_nonblocking(fd);
    return s;
}

void TcpSocket::send_all(const void* data, std::size_t len) {
    const auto* p = static_cast<const char*>(data);
    while (len > 0) {
        const ssize_t n = ::send(fd_, p, len, MSG_NOSIGNAL);  // no SIGPIPE if the peer is gone
        if (n > 0) {
            p += n;
            len -= static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            pollfd pfd{fd_, POLLOUT, 0};
            if (::poll(&pfd, 1, 5'000) <= 0) throw std::system_error(ETIMEDOUT, std::generic_category(), "send stalled");
            continue;
        }
        throw_errno("send");
    }
}

long TcpSocket::try_read(void* buf, std::size_t cap) {
    const ssize_t n = ::recv(fd_, buf, cap, 0);
    if (n > 0) return static_cast<long>(n);
    if (n == 0) return -1;  // orderly close
    if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) return 0;
    if (errno == ECONNRESET) return -1;
    throw_errno("recv");
}

bool TcpSocket::wait_readable(int timeout_ms) const {
    pollfd pfd{fd_, POLLIN, 0};
    const int n = ::poll(&pfd, 1, timeout_ms);
    if (n < 0 && errno != EINTR) throw_errno("poll");
    return n > 0;
}

std::uint16_t TcpSocket::local_port() const {
    sockaddr_in a{};
    socklen_t len = sizeof a;
    if (::getsockname(fd_, reinterpret_cast<sockaddr*>(&a), &len) < 0) throw_errno("getsockname");
    return ntohs(a.sin_port);
}

}  // namespace oms
