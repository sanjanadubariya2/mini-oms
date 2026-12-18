#include "check.h"
#include "risk.h"

namespace {

using namespace oms;

MarketState market(Price bid = 9'995, Price ask = 10'005) {
    MarketState m;
    m.valid = true;
    m.bid = bid;
    m.ask = ask;
    m.last = (bid + ask) / 2;
    return m;
}

OrderIntent buy(Qty qty) { return OrderIntent{Side::Buy, OrderType::Market, qty, 0}; }
OrderIntent sell(Qty qty) { return OrderIntent{Side::Sell, OrderType::Market, qty, 0}; }

RiskLimits limits() {
    RiskLimits l;
    l.max_order_qty = 100;
    l.max_order_notional = 50 * 10'000;  // 50 shares at Rs 100
    l.max_position = 200;
    l.max_loss = 1'000;
    return l;
}

void test_pass() {
    RiskGate rg(limits());
    CHECK(rg.check(buy(10), market(), {}) == RiskResult::Pass);
    CHECK(rg.check(sell(10), market(), {}) == RiskResult::Pass);
    CHECK(rg.count(RiskResult::Pass) == 2);
}

void test_invalid_and_no_market() {
    RiskGate rg(limits());
    CHECK(rg.check(buy(0), market(), {}) == RiskResult::InvalidOrder);
    CHECK(rg.check(OrderIntent{Side::Buy, OrderType::Limit, 10, 0}, market(), {}) == RiskResult::InvalidOrder);
    CHECK(rg.check(buy(10), MarketState{}, {}) == RiskResult::NoMarket);
}

void test_fat_finger_and_notional() {
    RiskGate rg(limits());
    CHECK(rg.check(buy(101), market(), {}) == RiskResult::OrderQtyTooLarge);
    CHECK(rg.check(buy(60), market(), {}) == RiskResult::NotionalTooLarge);  // 60 * 100.05 > 5000
    // Limit orders are priced at their limit, not at the touch.
    CHECK(rg.check(OrderIntent{Side::Buy, OrderType::Limit, 60, 8'000}, market(), {}) == RiskResult::Pass);
}

void test_position_limit_counts_open_orders() {
    RiskGate rg(limits());
    PositionView p;
    p.position = 150;
    CHECK(rg.check(buy(40), market(), p) == RiskResult::Pass);           // 190
    p.open_buy_qty = 40;
    CHECK(rg.check(buy(40), market(), p) == RiskResult::PositionLimit);  // 150 + 40 open + 40 = 230
    CHECK(rg.check(sell(40), market(), p) == RiskResult::Pass);          // reducing is fine

    PositionView shorty;
    shorty.position = -190;
    CHECK(rg.check(sell(20), market(), shorty) == RiskResult::PositionLimit);  // -210
}

void test_kill_switch_latches() {
    RiskGate rg(limits());
    PositionView losing;
    losing.unrealized_pnl = -1'000;  // exactly the limit
    CHECK(rg.check(buy(1), market(), losing) == RiskResult::KillSwitch);
    CHECK(rg.killed());
    CHECK(rg.check(buy(1), market(), {}) == RiskResult::KillSwitch);  // stays tripped after recovery

    RiskGate manual(limits());
    manual.trip_kill_switch();
    CHECK(manual.check(buy(1), market(), {}) == RiskResult::KillSwitch);
}

}  // namespace

int main() {
    test_pass();
    test_invalid_and_no_market();
    test_fat_finger_and_notional();
    test_position_limit_counts_open_orders();
    test_kill_switch_latches();
    return check_summary("risk");
}
