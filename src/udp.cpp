#include "udp.h"

#include <arpa/inet.h>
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

int open_udp() {
    const int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) throw_errno("socket");
    return fd;
}

}  // namespace

UdpSocket UdpSocket::receiver(std::uint16_t port, const std::string& bind_ip, int rcvbuf_bytes) {
    UdpSocket s(open_udp());
    ::setsockopt(s.fd_, SOL_SOCKET, SO_RCVBUF, &rcvbuf_bytes, sizeof rcvbuf_bytes);  // best effort
    const sockaddr_in a = make_addr(bind_ip, port);
    if (::bind(s.fd_, reinterpret_cast<const sockaddr*>(&a), sizeof a) < 0) {
        throw_errno("bind " + bind_ip + ":" + std::to_string(port));
    }
    return s;
}

bool UdpSocket::is_multicast(const std::string& ip) {
    in_addr a{};
    if (::inet_pton(AF_INET, ip.c_str(), &a) != 1) return false;
    return (ntohl(a.s_addr) >> 28) == 0xE;  // 224.0.0.0/4
}

UdpSocket UdpSocket::multicast_receiver(const std::string& group, std::uint16_t port, const std::string& iface,
                                        int rcvbuf_bytes) {
    if (!is_multicast(group)) throw std::invalid_argument(group + " is not a multicast group");
    UdpSocket s(open_udp());
    const int one = 1;
    ::setsockopt(s.fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    ::setsockopt(s.fd_, SOL_SOCKET, SO_RCVBUF, &rcvbuf_bytes, sizeof rcvbuf_bytes);  // best effort
    const sockaddr_in a = make_addr(group, port);  // bound to the group: only its datagrams
    if (::bind(s.fd_, reinterpret_cast<const sockaddr*>(&a), sizeof a) < 0) {
        throw_errno("bind " + group + ":" + std::to_string(port));
    }
    ip_mreq m{};
    m.imr_multiaddr = a.sin_addr;
    m.imr_interface = make_addr(iface, 0).sin_addr;
    if (::setsockopt(s.fd_, IPPROTO_IP, IP_ADD_MEMBERSHIP, &m, sizeof m) < 0) {
        throw_errno("join " + group + " on " + iface);
    }
    return s;
}

UdpSocket UdpSocket::multicast_sender(const std::string& group, std::uint16_t port, const std::string& iface) {
    if (!is_multicast(group)) throw std::invalid_argument(group + " is not a multicast group");
    UdpSocket s(open_udp());
    const in_addr ifa = make_addr(iface, 0).sin_addr;
    if (::setsockopt(s.fd_, IPPROTO_IP, IP_MULTICAST_IF, &ifa, sizeof ifa) < 0) throw_errno("IP_MULTICAST_IF " + iface);
    const unsigned char loop = 1, ttl = 1;
    ::setsockopt(s.fd_, IPPROTO_IP, IP_MULTICAST_LOOP, &loop, sizeof loop);
    ::setsockopt(s.fd_, IPPROTO_IP, IP_MULTICAST_TTL, &ttl, sizeof ttl);
    s.dest_ = make_addr(group, port);
    return s;
}

UdpSocket UdpSocket::sender(const std::string& dest_ip, std::uint16_t dest_port) {
    UdpSocket s(open_udp());
    s.dest_ = make_addr(dest_ip, dest_port);
    return s;
}

UdpSocket::UdpSocket(UdpSocket&& other) noexcept : fd_(other.fd_), dest_(other.dest_) { other.fd_ = -1; }

UdpSocket& UdpSocket::operator=(UdpSocket&& other) noexcept {
    if (this != &other) {
        close_fd();
        fd_ = other.fd_;
        dest_ = other.dest_;
        other.fd_ = -1;
    }
    return *this;
}

UdpSocket::~UdpSocket() { close_fd(); }

void UdpSocket::close_fd() {
    if (fd_ >= 0) ::close(fd_);
    fd_ = -1;
}

bool UdpSocket::send(const void* data, std::size_t len) {
    const ssize_t n = ::sendto(fd_, data, len, 0, reinterpret_cast<const sockaddr*>(&dest_), sizeof dest_);
    return n == static_cast<ssize_t>(len);
}

long UdpSocket::try_recv(void* buf, std::size_t cap) {
    const ssize_t n = ::recv(fd_, buf, cap, MSG_DONTWAIT);
    if (n >= 0) return static_cast<long>(n);
    if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) return -1;
    throw_errno("recv");
}

std::uint16_t UdpSocket::local_port() const {
    sockaddr_in a{};
    socklen_t len = sizeof a;
    if (::getsockname(fd_, reinterpret_cast<sockaddr*>(&a), &len) < 0) throw_errno("getsockname");
    return ntohs(a.sin_port);
}

}  // namespace oms
