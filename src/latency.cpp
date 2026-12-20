#include "latency.h"

#include <algorithm>
#include <cmath>
#include <fstream>
#include <numeric>
#include <stdexcept>

namespace oms {

const char* stage_name(Stage s) {
    switch (s) {
        case Stage::MdToPipeline:   return "md receive -> pipeline";
        case Stage::FeedHandler:    return "feed handler";
        case Stage::Strategy:       return "strategy";
        case Stage::Risk:           return "risk check";
        case Stage::Send:           return "order send";
        case Stage::TickToTrade:    return "tick-to-trade";
        case Stage::OrderRoundTrip: return "order round trip";
        case Stage::QueueMdToFeed:       return "queue md -> feed";
        case Stage::QueueFeedToStrategy: return "queue feed -> strategy";
        case Stage::QueueStrategyToOms:  return "queue strategy -> oms";
        case Stage::OmsEnqueue:          return "oms enqueue";
        case Stage::TickToEnqueue:       return "tick-to-enqueue";
        case Stage::QueueOmsToGateway:   return "queue oms -> gateway";
        case Stage::GatewaySend:         return "gateway send";
        case Stage::QueueGatewayToOms:   return "queue gateway -> oms";
        case Stage::Count_:         break;
    }
    return "unknown";
}

LatencyRecorder::LatencyRecorder(std::size_t capacity_per_stage, StageMask stages) {
    for (std::size_t i = 0; i < kStages; ++i) {
        if (!(stages & (StageMask{1} << i))) continue;
        cap_[i] = capacity_per_stage;
        samples_[i].resize(capacity_per_stage);  // all memory up front: record() never allocates
    }
}

LatencySummary LatencyRecorder::summary(Stage s) const {
    const auto i = static_cast<std::size_t>(s);
    LatencySummary out;
    out.count = count_[i];
    if (out.count == 0) return out;

    std::vector<std::int64_t> sorted(samples_[i].begin(), samples_[i].begin() + static_cast<std::ptrdiff_t>(out.count));
    std::sort(sorted.begin(), sorted.end());

    const auto rank = [&](double p) {
        const auto r = static_cast<std::size_t>(std::ceil(p * static_cast<double>(out.count)));
        return sorted[std::min(out.count, std::max<std::size_t>(r, 1)) - 1];
    };
    out.p50 = rank(0.50);
    out.p90 = rank(0.90);
    out.p95 = rank(0.95);
    out.p99 = rank(0.99);
    out.p999 = rank(0.999);
    out.max = sorted.back();
    out.mean = static_cast<double>(std::accumulate(sorted.begin(), sorted.end(), std::int64_t{0})) /
               static_cast<double>(out.count);
    return out;
}

void LatencyRecorder::print(std::FILE* out) const {
    std::fprintf(out, "\n== latency in nanoseconds (one clock read costs ~%lld ns)\n",
                 static_cast<long long>(clock_overhead_ns()));
    std::fprintf(out, "%-24s %8s %9s %9s %9s %9s %9s %10s\n", "stage", "count", "p50", "p90", "p95", "p99", "p99.9",
                 "max");
    for (std::size_t i = 0; i < kStages; ++i) {
        const auto s = static_cast<Stage>(i);
        const LatencySummary m = summary(s);
        if (m.count == 0) continue;
        std::fprintf(out, "%-24s %8zu %9lld %9lld %9lld %9lld %9lld %10lld\n", stage_name(s), m.count,
                     static_cast<long long>(m.p50), static_cast<long long>(m.p90), static_cast<long long>(m.p95),
                     static_cast<long long>(m.p99), static_cast<long long>(m.p999), static_cast<long long>(m.max));
    }
    if (dropped_ > 0) {
        std::fprintf(out, "(%llu samples dropped: recorder full)\n", static_cast<unsigned long long>(dropped_));
    }
}

void LatencyRecorder::write_csv(const std::string& path) const {
    std::ofstream f(path);
    if (!f) throw std::runtime_error("cannot write " + path);
    f << "stage,count,p50_ns,p90_ns,p99_ns,p999_ns,max_ns,mean_ns,p95_ns\n";  // p95 added in Phase 5, last
    for (std::size_t i = 0; i < kStages; ++i) {
        const auto s = static_cast<Stage>(i);
        const LatencySummary m = summary(s);
        if (m.count == 0) continue;
        f << stage_name(s) << ',' << m.count << ',' << m.p50 << ',' << m.p90 << ',' << m.p99 << ',' << m.p999 << ','
          << m.max << ',' << static_cast<long long>(m.mean) << ',' << m.p95 << '\n';
    }
}

void LatencyRecorder::write_samples_csv(const std::string& path) const {
    std::ofstream f(path);
    if (!f) throw std::runtime_error("cannot write " + path);
    f << "stage,ns\n";
    for (std::size_t i = 0; i < kStages; ++i) {
        for (std::size_t k = 0; k < count_[i]; ++k) f << stage_name(static_cast<Stage>(i)) << ',' << samples_[i][k] << '\n';
    }
}

void LatencyRecorder::merge(const LatencyRecorder& other) {
    for (std::size_t i = 0; i < kStages; ++i) {
        for (std::size_t k = 0; k < other.count_[i]; ++k) {
            if (count_[i] < cap_[i]) {
                samples_[i][count_[i]++] = other.samples_[i][k];
            } else {
                ++dropped_;
            }
        }
    }
    dropped_ += other.dropped_;
}

std::int64_t LatencyRecorder::clock_overhead_ns() {
    constexpr int kRounds = 10'001;
    std::vector<std::int64_t> d(kRounds);
    for (auto& x : d) {
        const std::int64_t a = mono_ns();
        const std::int64_t b = mono_ns();
        x = b - a;
    }
    std::nth_element(d.begin(), d.begin() + kRounds / 2, d.end());
    return d[kRounds / 2];
}

}  // namespace oms
