#pragma once

#include "types.h"

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace oms {

// One OHLCV bar as stored in the CSV.
struct Bar {
    TimestampNs   ts_ns  = 0;
    Price         open   = 0;
    Price         high   = 0;
    Price         low    = 0;
    Price         close  = 0;
    std::uint64_t volume = 0;
};

// Exact decimal parse, never goes through double: "2450.05" -> 245005.
// "2450" -> 245000, "2450.5" -> 245050. More than 2 decimals are rounded
// half-up: "2450.056" -> 245006. Throws std::invalid_argument on bad input.
Price parse_price(std::string_view s);

// Reads a CSV with header: ts_ns,datetime,open,high,low,close,volume
// (the format tools/fetch_data.py writes). The datetime column is for humans
// and is ignored. Throws std::runtime_error naming the file and line on any
// malformed row, out-of-order timestamp, or inconsistent OHLC.
std::vector<Bar> load_bars_csv(const std::string& path);

// Free data only has minute bars, not real quotes, so each bar becomes one
// tick with last = close and a synthetic spread: bid = close - half_spread,
// ask = close + half_spread. Sequence numbers start at 1.
//
// Phase 7, look-ahead: the CSV stamps a bar with its OPENING time, but its close and volume are
// only known when it ends. BarStamp::Close stamps each tick at open + 1 minute, the moment its
// contents exist, so a decision "at 09:30" sees only bars that ended by 09:30. Open (the
// default, for byte-identical earlier results) labels every decision one minute early.
enum class BarStamp : std::uint8_t { Open, Close };
BarStamp parse_bar_stamp(const std::string& s);  // "open" | "close", throws otherwise
inline constexpr TimestampNs kBarNs = 60'000'000'000LL;
std::vector<Tick> bars_to_ticks(const std::vector<Bar>& bars, Price half_spread, BarStamp stamp = BarStamp::Open);

// Phase 8: the spread is a MODEL (the data has no quotes). Constant: half_spread each side of the
// close. range_pct > 0: half spread = range_pct % of half the bar's high-low range, rounded up to
// the tick, never below half_spread (wider when the bar moved more). half_spread 5, range 0 = the
// overload above.
struct SpreadModel {
    Price        half_spread = 5;
    std::int64_t range_pct   = 0;
    Price        tick_size   = 5;
};
std::vector<Tick> bars_to_ticks(const std::vector<Bar>& bars, const SpreadModel& spread, BarStamp stamp);

}  // namespace oms
