#include "risk.h"

#include <cstdlib>

namespace oms {

const char* to_string(RiskResult r) {
    switch (r) {
        case RiskResult::Pass:             return "pass";
        case RiskResult::InvalidOrder:     return "invalid_order";
        case RiskResult::NoMarket:         return "no_market";
        case RiskResult::OrderQtyTooLarge: return "order_qty_too_large";
        case RiskResult::NotionalTooLarge: return "notional_too_large";
        case RiskResult::PositionLimit:    return "position_limit";
        case RiskResult::KillSwitch:       return "kill_switch";
        case RiskResult::Count_:           break;
    }
    return "unknown";
}

RiskResult RiskGate::check(const OrderIntent& intent, const MarketState& m, const PositionView& p) {
    // Kill switch first: once losses breach the limit, nothing goes out.
    if (!killed_ && p.total_pnl() <= -limits_.max_loss) killed_ = true;
    if (killed_) return record(RiskResult::KillSwitch);

    if (intent.qty <= 0) return record(RiskResult::InvalidOrder);
    if (intent.type == OrderType::Limit && intent.limit_px <= 0) return record(RiskResult::InvalidOrder);
    if (!m.valid) return record(RiskResult::NoMarket);

    if (intent.qty > limits_.max_order_qty) return record(RiskResult::OrderQtyTooLarge);

    // Price the order where it would most likely trade.
    const Price px = intent.type == OrderType::Limit ? intent.limit_px
                     : intent.side == Side::Buy      ? m.ask
                                                     : m.bid;
    if (px * intent.qty > limits_.max_order_notional) return record(RiskResult::NotionalTooLarge);

    // Worst case: every open order on this side fills, and so does this one.
    const Qty worst = intent.side == Side::Buy ? p.position + p.open_buy_qty + intent.qty
                                               : p.position - p.open_sell_qty - intent.qty;
    if (std::llabs(worst) > limits_.max_position) return record(RiskResult::PositionLimit);

    return record(RiskResult::Pass);
}

}  // namespace oms
