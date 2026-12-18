#pragma once

// Box 3: Pre-trade Risk gatekeeper. Every intent passes through check() before
// Execution may send it. Cheap, branch-only checks: no allocation, no I/O.

#include "types.h"

#include <array>
#include <cstddef>
#include <cstdint>

namespace oms {

struct RiskLimits {
    Qty   max_order_qty      = 1'000;                      // fat-finger check
    Price max_order_notional = 20'00'000 * kPaisePerRupee; // Rs 20 lakh per order
    Qty   max_position       = 5'000;                      // |worst-case position| after this order
    Price max_loss           = 50'000 * kPaisePerRupee;    // kill switch when total P&L <= -max_loss
};

enum class RiskResult : std::uint8_t {
    Pass,
    InvalidOrder,      // qty <= 0, or limit order without a positive price
    NoMarket,          // no valid market data yet
    OrderQtyTooLarge,
    NotionalTooLarge,
    PositionLimit,
    KillSwitch,
    Count_             // number of values, keep last
};

const char* to_string(RiskResult r);

class RiskGate {
public:
    explicit RiskGate(RiskLimits limits) : limits_(limits) {}

    // Not const: counts results, and latches the kill switch when the loss
    // limit is breached. Once tripped, every later order is rejected.
    RiskResult check(const OrderIntent& intent, const MarketState& m, const PositionView& p);

    void trip_kill_switch() { killed_ = true; }  // manual halt
    bool killed() const { return killed_; }

    const RiskLimits& limits() const { return limits_; }
    std::uint64_t count(RiskResult r) const { return counts_[static_cast<std::size_t>(r)]; }

private:
    RiskResult record(RiskResult r) {
        ++counts_[static_cast<std::size_t>(r)];
        return r;
    }

    RiskLimits limits_;
    bool       killed_ = false;
    std::array<std::uint64_t, static_cast<std::size_t>(RiskResult::Count_)> counts_{};
};

}  // namespace oms
