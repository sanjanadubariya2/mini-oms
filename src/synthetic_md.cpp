#include "synthetic_md.h"

#include "rng.h"
#include "time_util.h"

#include <algorithm>
#include <cstdio>
#include <iterator>
#include <stdexcept>

namespace oms {

namespace {

// Days since 1970-01-01 for a civil date (Howard Hinnant's algorithm), the inverse of ist_date().
std::int64_t days_from_civil(std::int64_t y, std::int64_t m, std::int64_t d) {
    y -= m <= 2 ? 1 : 0;
    const std::int64_t era = (y >= 0 ? y : y - 399) / 400;
    const std::int64_t yoe = y - era * 400;
    const std::int64_t doy = (153 * (m > 2 ? m - 3 : m + 9) + 2) / 5 + d - 1;
    const std::int64_t doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146'097 + doe - 719'468;
}

struct Walk {
    std::int64_t mid_ticks = 0;  // price in ticks
    SeqNum       seq = 0;
};

}  // namespace

TimestampNs ist_to_utc_ns(std::int32_t yyyymmdd, std::int32_t sec_of_day) {
    const std::int64_t days = days_from_civil(yyyymmdd / 10'000, (yyyymmdd / 100) % 100, yyyymmdd % 100);
    return (days * kSecPerDay + sec_of_day - kIstOffsetSec) * kNsPerSec;
}

std::vector<Tick> first_full_day(const std::vector<Tick>& ticks, std::size_t min_ticks) {
    std::size_t i = 0;
    while (i < ticks.size()) {
        const std::int32_t date = ist_date(ticks[i].ts_ns);
        std::size_t j = i;
        while (j < ticks.size() && ist_date(ticks[j].ts_ns) == date) ++j;
        if (j - i >= min_ticks) return std::vector<Tick>(ticks.begin() + static_cast<std::ptrdiff_t>(i),
                                                         ticks.begin() + static_cast<std::ptrdiff_t>(j));
        i = j;
    }
    return {};
}

Workload make_workload(const UniverseConfig& c) {
    if (c.tick_size <= 0) throw std::invalid_argument("synthetic tick size must be positive");
    if (c.end_sec <= c.start_sec) throw std::invalid_argument("synthetic session must end after it starts");
    if (c.synthetic_symbols > 0 && c.messages < c.synthetic_symbols) {
        throw std::invalid_argument("need at least one synthetic update per synthetic instrument");
    }
    Workload w;
    SplitMix64 rng(c.seed);

    std::int32_t date = c.date;
    if (!c.historical.empty()) {
        date = ist_date(c.historical.front().ts_ns);
        w.master.add(c.historical_symbol, 5, 1, c.historical.front().last, DataOrigin::Historical);
    }
    const InstrumentId first_syn = static_cast<InstrumentId>(w.master.size() + 1);
    std::vector<Walk> walks(c.synthetic_symbols);
    for (std::size_t k = 0; k < c.synthetic_symbols; ++k) {
        char name[32];
        std::snprintf(name, sizeof name, "SYN%04zu", k + 1);
        // Reference price Rs 100 .. Rs 3,000, on the tick grid.
        const Price ref = static_cast<Price>(100 + rng.below(2'901)) * kPaisePerRupee / c.tick_size * c.tick_size;
        w.master.add(name, c.tick_size, 1, ref, DataOrigin::Synthetic);
        walks[k].mid_ticks = ref / c.tick_size;
    }
    w.offered.assign(w.master.size(), 0);

    // Cumulative rate weights: rank k (1-based) gets 1e9 / k under Zipf, 1 under uniform.
    std::vector<std::uint64_t> cum(c.synthetic_symbols);
    std::uint64_t total = 0;
    for (std::size_t k = 0; k < c.synthetic_symbols; ++k) {
        total += c.skew == 0 ? 1 : 1'000'000'000ull / (k + 1);
        cum[k] = total;
    }

    // Synthetic updates: evenly spaced in time; each picks its instrument by weight. The first
    // update of every instrument is forced (k-th message for k < N) so none is left without data.
    const TimestampNs t0 = ist_to_utc_ns(date, c.start_sec);
    const TimestampNs span = static_cast<TimestampNs>(c.end_sec - c.start_sec) * kNsPerSec;
    std::vector<SymTick> syn;
    syn.reserve(c.synthetic_symbols > 0 ? c.messages : 0);
    const std::size_t n_syn = c.synthetic_symbols > 0 ? c.messages : 0;
    for (std::size_t i = 0; i < n_syn; ++i) {
        std::size_t k;
        if (i < c.synthetic_symbols) {
            k = i;
        } else {
            const std::uint64_t r = rng.below(total);
            k = static_cast<std::size_t>(std::upper_bound(cum.begin(), cum.end(), r) - cum.begin());
        }
        Walk& wk = walks[k];
        const std::int64_t step = static_cast<std::int64_t>(rng.below(3)) - 1;  // -1, 0, +1 tick
        wk.mid_ticks = std::max<std::int64_t>(wk.mid_ticks + step, 40);
        const std::int64_t spread = 1 + static_cast<std::int64_t>(rng.below(2));  // 1 or 2 ticks
        SymTick s;
        s.instrument = first_syn + static_cast<InstrumentId>(k);
        s.tick.seq = ++wk.seq;
        s.tick.ts_ns = t0 + static_cast<TimestampNs>((static_cast<u128>(i) * static_cast<std::uint64_t>(span)) / n_syn);
        const std::int64_t bid_ticks = wk.mid_ticks - (spread == 2 ? 1 : 0);
        s.tick.bid = bid_ticks * c.tick_size;
        s.tick.ask = (bid_ticks + spread) * c.tick_size;
        s.tick.last = rng.below(2) == 0 ? s.tick.bid : s.tick.ask;
        s.tick.volume = static_cast<std::uint32_t>(100 * (1 + rng.below(50)));
        syn.push_back(s);
    }

    // Real ticks of instrument 1, renumbered 1..n for the day.
    std::vector<SymTick> hist;
    hist.reserve(c.historical.size());
    for (std::size_t i = 0; i < c.historical.size(); ++i) {
        SymTick s;
        s.instrument = 1;
        s.tick = c.historical[i];
        s.tick.seq = i + 1;
        hist.push_back(s);
    }

    // Merge by time (historical first on equal timestamps), then number the channel.
    w.stream.reserve(syn.size() + hist.size());
    std::merge(hist.begin(), hist.end(), syn.begin(), syn.end(), std::back_inserter(w.stream),
               [](const SymTick& a, const SymTick& b) { return a.tick.ts_ns < b.tick.ts_ns; });
    for (std::size_t i = 0; i < w.stream.size(); ++i) {
        w.stream[i].channel_seq = i + 1;
        ++w.offered[w.stream[i].instrument - 1];
    }
    w.historical_updates = hist.size();
    w.synthetic_updates = syn.size();
    return w;
}

}  // namespace oms
