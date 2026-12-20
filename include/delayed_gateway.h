#pragma once

// Upgrade Phase 8: order-processing latency for in-process runs, as a decorator around any
// OrderGateway. Every request (new, cancel, replace) reaches the wrapped gateway `delay_ticks`
// market ticks after it was sent; reports come back as soon as the inner gateway produces them.
//
// With 1-minute bars a tick is a minute, so the model is coarse: "the order reaches the exchange
// N bars later and trades against that bar's liquidity". MODELLED, not measured: the measured
// latency of the real code path is in --latency (nanoseconds) and the two-process runs.
//
// Requests keep their order. Released on on_market_tick AFTER the inner gateway has seen the tick,
// so a delayed order meets the liquidity of the tick on which it arrives.

#include "gateway.h"
#include "types.h"

#include <cstdint>
#include <deque>
#include <memory>
#include <stdexcept>
#include <vector>

namespace oms {

class DelayedGateway final : public OrderGateway {
public:
    DelayedGateway(std::unique_ptr<OrderGateway> inner, std::uint32_t delay_ticks)
        : inner_(std::move(inner)), delay_(delay_ticks) {
        if (!inner_) throw std::invalid_argument("DelayedGateway needs a gateway to wrap");
    }

    void send_order(const Order& order) override { push(Request{Kind::New, order, 0, 0, due()}); }
    void cancel_order(OrderId id) override {
        Request r{Kind::Cancel, Order{}, 0, 0, due()};
        r.order.id = id;
        push(r);
    }
    void replace_order(OrderId id, Qty new_qty, Price new_px) override {
        Request r{Kind::Replace, Order{}, new_qty, new_px, due()};
        r.order.id = id;
        push(r);
    }
    void reserve(std::size_t orders) override { inner_->reserve(orders); }
    LinkInfo link() const override { return inner_->link(); }
    void request_status(OrderId id) override { inner_->request_status(id); }
    std::size_t status_pending() const override { return inner_->status_pending(); }
    void service() override { inner_->service(); }
    void poll_reports(std::vector<ExecReport>& out) override { inner_->poll_reports(out); }
    // In-process the inner gateway answers at once; delayed requests leave only on a later tick.
    bool wait_for_reports(int timeout_ms) override { return inner_->wait_for_reports(timeout_ms); }
    int fd() const override { return inner_->fd(); }

    void on_market_tick(const Tick& t) override {
        if (t.seq <= last_seq_ && ticks_ > 0) {  // the same tick again (another pipeline): no new time
            inner_->on_market_tick(t);
            return;
        }
        last_seq_ = t.seq;
        ++ticks_;
        inner_->on_market_tick(t);
        while (!queue_.empty() && queue_.front().due_tick <= ticks_) {
            const Request r = queue_.front();
            queue_.pop_front();
            switch (r.kind) {
                case Kind::New: inner_->send_order(r.order); break;
                case Kind::Cancel: inner_->cancel_order(r.order.id); break;
                case Kind::Replace: inner_->replace_order(r.order.id, r.qty, r.px); break;
            }
            ++released_;
        }
    }

    std::size_t waiting() const { return queue_.size(); }
    std::uint64_t released() const { return released_; }
    std::uint32_t delay_ticks() const { return delay_; }

private:
    enum class Kind : std::uint8_t { New, Cancel, Replace };
    struct Request {
        Kind          kind;
        Order         order;   // New: the whole order; Cancel / Replace: only the id
        Qty           qty;
        Price         px;
        std::uint64_t due_tick;
    };
    std::uint64_t due() const { return ticks_ + delay_; }
    void push(const Request& r) {
        if (delay_ == 0) {  // no latency: straight through, as if not wrapped
            switch (r.kind) {
                case Kind::New: inner_->send_order(r.order); break;
                case Kind::Cancel: inner_->cancel_order(r.order.id); break;
                case Kind::Replace: inner_->replace_order(r.order.id, r.qty, r.px); break;
            }
            return;
        }
        queue_.push_back(r);
    }

    std::unique_ptr<OrderGateway> inner_;
    std::uint32_t                 delay_;
    std::deque<Request>           queue_;  // allocates per block: a modelling tool, not the hot path
    std::uint64_t                 ticks_ = 0;
    SeqNum                        last_seq_ = 0;
    std::uint64_t                 released_ = 0;
};

}  // namespace oms
