#include "csv_loader.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <fstream>
#include <limits>
#include <stdexcept>

namespace oms {
namespace {

std::string_view trim(std::string_view s) {
    const auto is_space = [](char c) { return c == ' ' || c == '\t' || c == '\r' || c == '\n'; };
    while (!s.empty() && is_space(s.front())) s.remove_prefix(1);
    while (!s.empty() && is_space(s.back())) s.remove_suffix(1);
    return s;
}

bool all_digits(std::string_view s) {
    for (char c : s) {
        if (c < '0' || c > '9') return false;
    }
    return true;
}

template <typename Int>
Int parse_int(std::string_view s, const char* what) {
    s = trim(s);
    Int v{};
    const char* end = s.data() + s.size();
    auto [ptr, ec] = std::from_chars(s.data(), end, v);
    if (s.empty() || ec != std::errc{} || ptr != end) {
        throw std::invalid_argument(std::string("bad ") + what + ": '" + std::string(s) + "'");
    }
    return v;
}

}  // namespace

Price parse_price(std::string_view s) {
    const std::string original(s);
    s = trim(s);

    bool neg = false;
    if (!s.empty() && s.front() == '-') {
        neg = true;
        s.remove_prefix(1);
    }

    const auto dot = s.find('.');
    const std::string_view whole = s.substr(0, dot);
    const std::string_view frac  = (dot == std::string_view::npos) ? std::string_view{} : s.substr(dot + 1);

    if ((whole.empty() && frac.empty()) || !all_digits(whole) || !all_digits(frac)) {
        throw std::invalid_argument("bad price: '" + original + "'");
    }

    const Price rupees = whole.empty() ? 0 : parse_int<Price>(whole, "price");
    const auto digit = [&](std::size_t i) -> Price { return i < frac.size() ? frac[i] - '0' : 0; };

    Price paise = digit(0) * 10 + digit(1);
    if (digit(2) >= 5) ++paise;  // round half-up on the third decimal

    const Price value = rupees * kPaisePerRupee + paise;
    return neg ? -value : value;
}

std::vector<Bar> load_bars_csv(const std::string& path) {
    std::ifstream in(path);
    if (!in) throw std::runtime_error("cannot open " + path);

    std::string line;
    std::size_t line_no = 0;

    if (!std::getline(in, line)) throw std::runtime_error(path + ": file is empty");
    ++line_no;
    if (trim(line).rfind("ts_ns,", 0) != 0) {
        throw std::runtime_error(path + ":1: expected header 'ts_ns,datetime,open,high,low,close,volume'");
    }

    std::vector<Bar> bars;
    while (std::getline(in, line)) {
        ++line_no;
        const std::string_view row = trim(line);
        if (row.empty()) continue;

        const auto fail = [&](const std::string& why) {
            return std::runtime_error(path + ":" + std::to_string(line_no) + ": " + why);
        };

        // Split into exactly 7 fields.
        constexpr std::size_t kFields = 7;
        std::array<std::string_view, kFields> f{};
        std::size_t n = 0, start = 0;
        while (true) {
            const auto comma = row.find(',', start);
            if (n == kFields) throw fail("too many columns");
            f[n++] = row.substr(start, comma == std::string_view::npos ? std::string_view::npos : comma - start);
            if (comma == std::string_view::npos) break;
            start = comma + 1;
        }
        if (n != kFields) throw fail("expected 7 columns, got " + std::to_string(n));

        Bar b;
        try {
            b.ts_ns  = parse_int<TimestampNs>(f[0], "ts_ns");
            // f[1] is the human-readable datetime: ignored.
            b.open   = parse_price(f[2]);
            b.high   = parse_price(f[3]);
            b.low    = parse_price(f[4]);
            b.close  = parse_price(f[5]);
            b.volume = parse_int<std::uint64_t>(f[6], "volume");
        } catch (const std::exception& e) {
            throw fail(e.what());
        }

        if (b.low <= 0) throw fail("non-positive price");
        if (b.low > b.high || b.open < b.low || b.open > b.high || b.close < b.low || b.close > b.high) {
            throw fail("inconsistent OHLC (need low <= open, close <= high)");
        }
        if (!bars.empty() && b.ts_ns <= bars.back().ts_ns) {
            throw fail("timestamp not after previous row");
        }
        bars.push_back(b);
    }
    return bars;
}

BarStamp parse_bar_stamp(const std::string& s) {
    if (s == "open") return BarStamp::Open;
    if (s == "close") return BarStamp::Close;
    throw std::invalid_argument("bar stamp must be open or close, got '" + s + "'");
}

std::vector<Tick> bars_to_ticks(const std::vector<Bar>& bars, Price half_spread, BarStamp stamp) {
    SpreadModel m;
    m.half_spread = half_spread;
    return bars_to_ticks(bars, m, stamp);
}

std::vector<Tick> bars_to_ticks(const std::vector<Bar>& bars, const SpreadModel& spread, BarStamp stamp) {
    const Price half_spread = spread.half_spread;
    if (half_spread < 0) throw std::invalid_argument("half_spread must be >= 0");
    if (spread.range_pct < 0 || spread.tick_size <= 0) throw std::invalid_argument("bad spread model");
    const TimestampNs shift = stamp == BarStamp::Close ? kBarNs : 0;

    std::vector<Tick> ticks;
    ticks.reserve(bars.size());

    SeqNum seq = 1;
    for (const Bar& b : bars) {
        if (b.volume > std::numeric_limits<std::uint32_t>::max()) {
            throw std::out_of_range("bar volume does not fit Tick::volume (uint32)");
        }
        Price half = half_spread;
        if (spread.range_pct > 0) {
            const Price from_range = (b.high - b.low) * spread.range_pct / 200;  // % of half the range
            const Price up = (from_range + spread.tick_size - 1) / spread.tick_size * spread.tick_size;
            half = std::max(half, up);
        }
        if (b.close - half <= 0) {
            throw std::invalid_argument("half_spread too wide: bid would be <= 0");
        }
        Tick t{};
        t.seq    = seq++;
        t.ts_ns  = b.ts_ns + shift;
        t.bid    = b.close - half;
        t.ask    = b.close + half;
        t.last   = b.close;
        t.volume = static_cast<std::uint32_t>(b.volume);
        ticks.push_back(t);
    }
    return ticks;
}

}  // namespace oms
