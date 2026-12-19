#include "order_server.h"

#include <poll.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <stdexcept>
#include <cstring>
#include <system_error>
#include <utility>

namespace oms {

OrderServer::OrderServer(std::uint16_t port, const std::string& bind_ip, FillModel model, const BookConfig& book)
    : listener_(TcpSocket::listen(bind_ip, port)), model_(model) {
    if (model_ == FillModel::Book) engine_ = std::make_unique<MatchingEngine>(book);
}

void OrderServer::on_tick(const Tick& t) {
    last_tick_ = t;
    has_tick_ = true;
    if (engine_) {
        engine_->on_tick(t);  // may fill resting orders of any session
        flush_all();
    } else {
        for (auto& s : sessions_) {
            s->engine.on_tick(t);
            flush(*s);
        }
    }
    remove_closed();
}

void OrderServer::poll(std::chrono::nanoseconds timeout) {
    std::vector<pollfd> fds;
    fds.reserve(sessions_.size() + 1);
    fds.push_back(pollfd{listener_.fd(), POLLIN, 0});
    for (const auto& s : sessions_) fds.push_back(pollfd{s->socket.fd(), POLLIN, 0});

    const auto ns = std::max<std::int64_t>(0, timeout.count());
    const timespec ts{static_cast<time_t>(ns / 1'000'000'000), static_cast<long>(ns % 1'000'000'000)};
    const int n = ::ppoll(fds.data(), fds.size(), &ts, nullptr);  // like poll, with sub-ms timeouts
    if (n < 0) {
        if (errno == EINTR) return;
        throw std::system_error(errno, std::generic_category(), "ppoll");
    }
    if (n == 0) return;

    // Existing sessions first (fds[1..]), then new connections.
    for (std::size_t i = 1; i < fds.size(); ++i) {
        if (fds[i].revents & (POLLIN | POLLHUP | POLLERR)) handle_readable(*sessions_[i - 1]);
    }
    if (fds[0].revents & POLLIN) accept_all();
    remove_closed();
}

void OrderServer::accept_all() {
    while (auto conn = listener_.accept()) {
        auto s = std::make_unique<Session>(std::move(*conn));
        if (engine_) {
            s->book_session = engine_->open_session();
        } else if (has_tick_) {
            s->engine.on_tick(last_tick_);  // the new session starts at the current market
        }
        sessions_.push_back(std::move(s));
        ++stats_.sessions_opened;
    }
}

void OrderServer::handle_readable(Session& s) {
    unsigned char buf[4'096];
    while (true) {
        const long n = s.socket.try_read(buf, sizeof buf);
        if (n == 0) break;
        if (n < 0) {
            s.closed = true;  // peer disconnected
            break;
        }
        s.decoder.feed(buf, static_cast<std::size_t>(n));
    }

    try {
        while (const auto m = s.decoder.next()) {
            switch (m->type) {
                case OeType::NewOrder: {
                    const Order o = decode_new_order(*m);
                    ++stats_.orders;
                    if (engine_) {
                        engine_->add_order(s.book_session, o);
                    } else {
                        s.engine.send_order(o);
                    }
                    break;
                }
                case OeType::CancelRequest: {
                    const OrderId id = decode_cancel_request(*m);
                    ++stats_.cancel_requests;
                    if (engine_) {
                        engine_->cancel_order(s.book_session, id);
                    } else {
                        s.engine.cancel_order(id);
                    }
                    break;
                }
                case OeType::ReplaceRequest: {
                    const ReplaceRequest r = decode_replace_request(*m);
                    ++stats_.replace_requests;
                    if (engine_) {
                        engine_->replace_order(s.book_session, r.id, r.new_qty, r.new_px);
                    } else {
                        s.engine.replace_order(r.id, r.new_qty, r.new_px);
                    }
                    break;
                }
                default:
                    throw std::runtime_error("client sent an exchange-to-client message type");
            }
        }
    } catch (const std::exception& e) {
        std::fprintf(stderr, "order session: protocol error (%s), disconnecting\n", e.what());
        ++stats_.protocol_errors;
        s.closed = true;
    }
    if (engine_) {
        flush_all();  // the order may have filled other sessions' resting orders
    } else {
        flush(s);
    }
}

void OrderServer::flush_all() {
    for (auto& s : sessions_) {
        if (engine_->has_reports(s->book_session)) flush(*s);
    }
}

// Sends every report the session's engine has produced, in one write.
void OrderServer::flush(Session& s) {
    reports_.clear();
    if (engine_) {
        engine_->poll_reports(s.book_session, reports_);
    } else {
        s.engine.poll_reports(reports_);
    }
    if (reports_.empty() || s.closed) return;

    out_.clear();
    for (const ExecReport& r : reports_) {
        if (r.type == ExecType::Fill) ++stats_.fills;
        if (r.type == ExecType::Reject) ++stats_.rejects;
        if (r.type == ExecType::Cancelled) ++stats_.cancels;
        if (r.type == ExecType::Replaced) ++stats_.replaces;
        if (r.type == ExecType::CancelReject) ++stats_.cancel_rejects;
        append_report(r, out_);
    }
    try {
        s.socket.send_all(out_.data(), out_.size());
    } catch (const std::system_error&) {
        s.closed = true;
    }
}

void OrderServer::remove_closed() {
    if (engine_) {
        for (const auto& s : sessions_) {
            if (s->closed) engine_->close_session(s->book_session);  // cancel on disconnect
        }
    }
    const auto before = sessions_.size();
    sessions_.erase(std::remove_if(sessions_.begin(), sessions_.end(), [](const auto& s) { return s->closed; }),
                    sessions_.end());
    stats_.sessions_closed += before - sessions_.size();
}

}  // namespace oms
