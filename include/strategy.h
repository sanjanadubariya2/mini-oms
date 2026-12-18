#pragma once

// Box 2: Strategy. Reads market state and position, decides what it wants to
// trade. It only expresses intent; Risk decides whether it may go out.

#include "types.h"

#include <cstdint>
#include <optional>

namespace oms {

class Strategy {
public:
    virtual ~Strategy() = default;

    // Called once per applied tick. Return an intent to trade, or nullopt.
    virtual std::optional<OrderIntent> on_market(const MarketState& m, const PositionView& p) = 0;
};

// Phase 2 placeholder: one market order of `qty` shares every `every_n` ticks.
// Phase 3 replaces it with TWAP / VWAP.
class PeriodicStrategy final : public Strategy {
public:
    PeriodicStrategy(Side side, std::uint64_t every_n, Qty qty);

    std::optional<OrderIntent> on_market(const MarketState& m, const PositionView& p) override;

private:
    Side          side_;
    std::uint64_t every_n_;
    Qty           qty_;
    std::uint64_t ticks_seen_ = 0;
};

}  // namespace oms
