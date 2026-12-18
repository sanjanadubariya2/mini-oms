#include "strategy.h"

#include <stdexcept>

namespace oms {

PeriodicStrategy::PeriodicStrategy(Side side, std::uint64_t every_n, Qty qty)
    : side_(side), every_n_(every_n), qty_(qty) {
    if (every_n_ == 0) throw std::invalid_argument("every_n must be > 0");
}

std::optional<OrderIntent> PeriodicStrategy::on_market(const MarketState& m, const PositionView& /*p*/) {
    if (!m.valid) return std::nullopt;
    if (++ticks_seen_ % every_n_ != 0) return std::nullopt;

    OrderIntent intent;
    intent.side = side_;
    intent.type = OrderType::Market;
    intent.qty = qty_;
    return intent;
}

}  // namespace oms
