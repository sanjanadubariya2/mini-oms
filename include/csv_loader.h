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
std::vector<Tick> bars_to_ticks(const std::vector<Bar>& bars, Price half_spread);

}  // namespace oms
