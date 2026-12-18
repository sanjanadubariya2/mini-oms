#include "analytics.h"

#include "strategy.h"   // bucket_count
#include "time_util.h"

namespace oms {

std::vector<std::vector<Tick>> split_by_day(const std::vector<Tick>& ticks) {
    std::vector<std::vector<Tick>> days;
    std::int32_t current = -1;
    for (const Tick& t : ticks) {
        const std::int32_t d = ist_date(t.ts_ns);
        if (d != current) {
            days.emplace_back();
            current = d;
        }
        days.back().push_back(t);
    }
    return days;
}

std::vector<Qty> bucket_volumes(const std::vector<Tick>& day, std::int32_t start_sec, std::int32_t end_sec,
                                std::int32_t interval_sec) {
    std::vector<Qty> v(bucket_count(start_sec, end_sec, interval_sec), 0);
    for (const Tick& t : day) {
        const std::int32_t s = ist_seconds_of_day(t.ts_ns);
        if (s < start_sec || s >= end_sec) continue;
        v[static_cast<std::size_t>((s - start_sec) / interval_sec)] += t.volume;
    }
    return v;
}

WindowBenchmark window_benchmark(const std::vector<Tick>& day, std::int32_t start_sec, std::int32_t end_sec) {
    WindowBenchmark b;
    Price notional = 0;
    for (const Tick& t : day) {
        const std::int32_t s = ist_seconds_of_day(t.ts_ns);
        if (s < start_sec || s >= end_sec) continue;
        if (!b.has_data) {
            b.has_data = true;
            b.arrival_mid = (t.bid + t.ask) / 2;
            b.arrival_ts = t.ts_ns;
        }
        const Qty vol = t.volume;
        b.volume += vol;
        notional += t.last * vol;
    }
    b.vwap = b.volume > 0 ? (notional + b.volume / 2) / b.volume : b.arrival_mid;
    return b;
}

double cost_bps(Side side, Price avg_px, Price benchmark) {
    if (benchmark <= 0) return 0.0;
    const double diff = static_cast<double>(avg_px - benchmark) / static_cast<double>(benchmark) * 1e4;
    return side == Side::Buy ? diff : -diff;
}

}  // namespace oms
