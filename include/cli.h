#pragma once

// Command-line value parsing shared by mini_oms and exchange.

#include <cstdint>
#include <exception>
#include <stdexcept>
#include "matching_engine.h"

#include <string>

namespace oms::cli {

// Whole string must be an integer in [lo, hi].
inline long long integer(const std::string& s, const std::string& what, long long lo, long long hi) {
    std::size_t used = 0;
    long long v = 0;
    try {
        v = std::stoll(s, &used);
    } catch (const std::exception&) {
        used = 0;
    }
    if (used == 0 || used != s.size() || v < lo || v > hi) {
        throw std::invalid_argument(what + " needs an integer from " + std::to_string(lo) + " to " +
                                    std::to_string(hi) + ", got '" + s + "'");
    }
    return v;
}

inline long long positive(const std::string& s, const std::string& what) {
    return integer(s, what, 1, 1'000'000'000'000LL);
}

inline std::uint16_t port(const std::string& s, const std::string& what, bool allow_zero = false) {
    return static_cast<std::uint16_t>(integer(s, what, allow_zero ? 0 : 1, 65'535));
}

inline double probability(const std::string& s, const std::string& what) {
    std::size_t used = 0;
    double v = -1;
    try {
        v = std::stod(s, &used);
    } catch (const std::exception&) {
        used = 0;
    }
    if (used == 0 || used != s.size() || !(v >= 0.0 && v <= 1.0)) {
        throw std::invalid_argument(what + " needs a probability from 0 to 1, got '" + s + "'");
    }
    return v;
}

// Exchange model options, shared so mini_oms (in-process) and exchange parse them the same way.
constexpr const char* kBookUsage = R"(exchange model:
  --fill-model M     book | touch (default book). book: one shared limit order book with
                     price-time priority and SYNTHETIC depth (a model, not market data).
                     touch: the original model, every order fills in full at the touch
                     (regression mode: reproduces the Phase 0 baseline exactly)
  --tick-size N      price grid in paise; limit prices must be multiples (default 5)
  --depth-levels N   synthetic levels per side, 0 = none (default 5)
  --depth-bps N      each level holds N/100 % of the bar's volume (default 100 = 1%)
  --depth-min N      minimum shares per synthetic level (default 100)
  --passive-fill R   when a resting limit order fills (an assumption about the queue ahead):
                     at: once the opposite touch reaches its price (default, Phase 1 rule)
                     through: only when the market trades through its price (conservative)
  --touch-fill-pct N with through: a level reaching a resting order's price exactly trades with it
                     N % of the time (deterministic; 0 = through, 100 = at) (default 0)
  --impact-bps N     synthetic market impact: net liquidity taken in a bar moves the next bar's
                     synthetic book N bps per 1% of bar volume (default 0 = off)
  --impact-decay-pct N  share of the shift left after each bar (default 50)
)";

// Consumes one exchange-model option. Returns false if `key` is not one of them.
inline bool book_option(const std::string& key, const std::string& val, FillModel& model, BookConfig& b) {
    if (key == "--fill-model") model = parse_fill_model(val);
    else if (key == "--tick-size") b.tick_size = positive(val, key);
    else if (key == "--depth-levels") b.depth_levels = static_cast<int>(integer(val, key, 0, 1'000));
    else if (key == "--depth-bps") b.depth_bps = integer(val, key, 0, 10'000);
    else if (key == "--depth-min") b.depth_min_qty = integer(val, key, 0, 1'000'000'000);
    else if (key == "--passive-fill") b.passive_fill = parse_passive_fill(val);
    else if (key == "--touch-fill-pct") b.touch_fill_pct = integer(val, key, 0, 100);
    else if (key == "--impact-bps") b.impact_bps_per_pct = integer(val, key, 0, 10'000);
    else if (key == "--impact-decay-pct") b.impact_decay_pct = integer(val, key, 0, 100);
    else return false;
    return true;
}

}  // namespace oms::cli
