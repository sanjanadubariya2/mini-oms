#include "tcp.h"

#include <arpa/inet.h>
#include <cstdlib>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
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
    // Experiment knob (upgrade Phase 9, tools/phase9_experiments.sh): MINI_OMS_TCP_NAGLE=1 leaves
    // Nagle's algorithm on, to measure what TCP_NODELAY buys. Read once; never set in normal use.
    static const bool nagle = [] {
        const char* v = std::getenv("MINI_OMS_TCP_NAGLE");
        return v && v[0] == '1';
    }();
    if (nagle) return;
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

// ---------------------------------------------------------------- BufferedConn

namespace {
long sys_send(int fd, const void* data, std::size_t len) { return ::send(fd, data, len, MSG_NOSIGNAL | MSG_DONTWAIT); }
long sys_recv(int fd, void* buf, std::size_t cap) { return ::recv(fd, buf, cap, MSG_DONTWAIT); }
const IoOps kRealIo{sys_send, sys_recv};
}  // namespace

const IoOps& real_io() { return kRealIo; }

BufferedConn::BufferedConn(TcpSocket s, std::size_t max_queued, const IoOps* io)
    : socket_(std::move(s)), max_queued_(max_queued), io_(io ? io : &kRealIo) {
    out_.reserve(4'096);
}

void BufferedConn::close() {
    if (closed_) return;
    closed_ = true;
    out_.clear();
    head_ = 0;
    TcpSocket gone = std::move(socket_);  // closes the fd when `gone` goes out of scope
}

// Sends from p until the kernel stops taking bytes. False if the connection failed.
bool BufferedConn::send_some(const unsigned char* p, std::size_t len, std::size_t& sent) {
    sent = 0;
    while (sent < len) {
        const long n = io_->send(socket_.fd(), p + sent, len - sent);
        if (n > 0) {
            if (static_cast<std::size_t>(n) < len - sent) ++stats_.partial_writes;
            sent += static_cast<std::size_t>(n);
            stats_.bytes_out += static_cast<std::uint64_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) {
            ++stats_.interrupted;
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            ++stats_.would_block;
            return true;  // the rest waits for POLLOUT
        }
        return false;  // EPIPE, ECONNRESET, or a 0-byte send: treat as gone
    }
    return true;
}

bool BufferedConn::write(const void* data, std::size_t len) {
    if (closed_) return false;
    const auto* p = static_cast<const unsigned char*>(data);
    std::size_t sent = 0;
    if (!wants_write()) {  // nothing queued: try the kernel directly, keeping message order
        if (!send_some(p, len, sent)) {
            close();
            return false;
        }
        if (sent == len) return true;
    }
    if (queued() + (len - sent) > max_queued_) {  // the peer stopped reading: give up on it
        close();
        return false;
    }
    if (head_ > 0 && head_ == out_.size()) {
        out_.clear();
        head_ = 0;
    }
    out_.insert(out_.end(), p + sent, p + len);
    stats_.queued_peak = std::max<std::uint64_t>(stats_.queued_peak, queued());
    return true;
}

bool BufferedConn::flush() {
    if (closed_) return false;
    if (!wants_write()) return true;
    std::size_t sent = 0;
    if (!send_some(out_.data() + head_, out_.size() - head_, sent)) {
        close();
        return false;
    }
    head_ += sent;
    if (head_ == out_.size()) {
        out_.clear();
        head_ = 0;
    } else if (head_ >= 65'536) {  // reclaim the front now and then
        out_.erase(out_.begin(), out_.begin() + static_cast<std::ptrdiff_t>(head_));
        head_ = 0;
    }
    return true;
}

std::size_t BufferedConn::read(std::vector<unsigned char>& out, std::size_t max) {
    if (closed_) return 0;
    unsigned char buf[8'192];
    std::size_t total = 0;
    while (total < max) {
        const long n = io_->recv(socket_.fd(), buf, sizeof buf);
        if (n > 0) {
            out.insert(out.end(), buf, buf + n);
            total += static_cast<std::size_t>(n);
            stats_.bytes_in += static_cast<std::uint64_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) {
            ++stats_.interrupted;
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
        close();  // 0 = orderly close by the peer; anything else = reset or error
        break;
    }
    return total;
}

}  // namespace oms
