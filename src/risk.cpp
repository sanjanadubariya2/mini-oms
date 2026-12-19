#include "risk.h"

#include <algorithm>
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

RiskResult RiskGate::check_replace(const Order& o, Qty new_qty, Price new_px, const MarketState& m,
                                   const PositionView& p) {
    if (!killed_ && p.total_pnl() <= -limits_.max_loss) killed_ = true;
    const Qty new_leaves = new_qty - o.cum_qty;
    if (new_leaves <= 0 || new_px <= 0 || o.type != OrderType::Limit) return record(RiskResult::InvalidOrder);
    const Qty increase = std::max<Qty>(0, new_leaves - o.leaves());
    if (killed_ && increase > 0) return record(RiskResult::KillSwitch);
    if (!m.valid) return record(RiskResult::NoMarket);
    if (new_qty > limits_.max_order_qty) return record(RiskResult::OrderQtyTooLarge);
    if (new_px * new_leaves > limits_.max_order_notional) return record(RiskResult::NotionalTooLarge);
    const Qty worst = o.side == Side::Buy ? p.position + p.open_buy_qty + increase
                                          : p.position - p.open_sell_qty - increase;
    if (increase > 0 && std::llabs(worst) > limits_.max_position) return record(RiskResult::PositionLimit);
    return record(RiskResult::Pass);
}

}  // namespace oms
