// Phase 2: all five boxes in one process, connected by plain function calls.
//
// Per tick:
//   Exchange sees the tick (may fill resting orders) -> reports go to OMS
//   Feed Handler normalizes it -> Strategy decides -> Risk checks
//   -> Execution sends to Exchange -> ACK/FILL reports go to OMS

#include "csv_loader.h"
#include "exchange_sim.h"
#include "execution.h"
#include "feed_handler.h"
#include "oms.h"
#include "risk.h"
#include "strategy.h"
#include "types.h"

#include <cstdio>
#include <ctime>
#include <exception>
#include <filesystem>
#include <string>

namespace {

using namespace oms;

// ---- configuration --------------------------------------------------------
constexpr Price kHalfSpread = 5;                // synthetic spread: 0.05 each side of close
constexpr std::uint64_t kEveryNTicks = 50;      // placeholder strategy: one order every N ticks
constexpr Qty kSliceQty = 10;                   // ... of this many shares
const char* const kFillsPath = "results/fills.csv";

RiskLimits make_limits() {
    RiskLimits l;
    l.max_order_qty = 100;
    l.max_order_notional = 2'00'000 * kPaisePerRupee;  // Rs 2 lakh
    l.max_position = 400;
    l.max_loss = 10'000 * kPaisePerRupee;              // Rs 10,000
    return l;
}
// ---------------------------------------------------------------------------

constexpr std::int64_t kIstOffsetSec = 5 * 3600 + 30 * 60;

std::string format_ist(TimestampNs ts_ns) {
    const std::time_t secs = static_cast<std::time_t>(ts_ns / 1'000'000'000 + kIstOffsetSec);
    std::tm tm{};
    gmtime_r(&secs, &tm);
    char buf[32];
    std::strftime(buf, sizeof buf, "%Y-%m-%d %H:%M IST", &tm);
    return buf;
}

std::string rupees(Price p) { return "Rs " + format_price(p); }

}  // namespace

int main(int argc, char** argv) {
    const std::string path = argc > 1 ? argv[1] : "data/RELIANCE_1m.csv";

    try {
        const std::vector<Tick> ticks = bars_to_ticks(load_bars_csv(path), kHalfSpread);
        if (ticks.empty()) {
            std::fprintf(stderr, "error: %s has no data rows\n", path.c_str());
            return 1;
        }

        ExchangeSim      exchange;
        FeedHandler      feed;
        PeriodicStrategy strategy(Side::Buy, kEveryNTicks, kSliceQty);
        RiskGate         risk(make_limits());
        OMS              oms;
        Execution        execution(oms, exchange);

        const auto deliver_reports = [&] {
            for (const ExecReport& r : exchange.take_reports()) oms.on_exec_report(r);
        };

        std::uint64_t intents = 0;
        TimestampNs kill_ts = 0;

        for (const Tick& tick : ticks) {
            exchange.on_tick(tick);
            deliver_reports();

            if (!feed.on_tick(tick)) continue;
            const MarketState& m = feed.state();
            const PositionView pos = oms.view(m.last);

            const auto intent = strategy.on_market(m, pos);
            if (!intent) continue;
            ++intents;

            const bool was_killed = risk.killed();
            if (risk.check(*intent, m, pos) == RiskResult::Pass) {
                execution.send(*intent, m.ts_ns);
                deliver_reports();
            }
            if (!was_killed && risk.killed()) kill_ts = m.ts_ns;
        }

        // ---- report -------------------------------------------------------
        const MarketState& m = feed.state();
        const PositionView pos = oms.view(m.last);
        const OmsStats& st = oms.stats();

        std::printf("== market   %s\n", path.c_str());
        std::printf("ticks        %zu replayed, %llu applied, %llu gaps, %llu stale, %llu bad\n", ticks.size(),
                    static_cast<unsigned long long>(feed.applied()), static_cast<unsigned long long>(feed.gaps()), static_cast<unsigned long long>(feed.stale()),
                    static_cast<unsigned long long>(feed.bad()));
        std::printf("last price   %s   market VWAP %s\n", rupees(m.last).c_str(), rupees(m.vwap()).c_str());

        std::printf("\n== strategy -> risk\n");
        std::printf("intents      %llu\n", static_cast<unsigned long long>(intents));
        for (int i = 0; i < static_cast<int>(RiskResult::Count_); ++i) {
            const auto r = static_cast<RiskResult>(i);
            if (risk.count(r) > 0) {
                std::printf("  %-20s %llu\n", to_string(r), static_cast<unsigned long long>(risk.count(r)));
            }
        }
        std::printf("kill switch  %s\n", risk.killed() ? ("TRIPPED at " + format_ist(kill_ts)).c_str() : "not tripped");

        std::printf("\n== execution -> exchange -> OMS\n");
        std::printf("orders %llu  acks %llu  fills %llu  rejects %llu  anomalies %llu  still open %zu\n",
                    static_cast<unsigned long long>(st.orders), static_cast<unsigned long long>(st.acks),
                    static_cast<unsigned long long>(st.fills), static_cast<unsigned long long>(st.rejects),
                    static_cast<unsigned long long>(st.anomalies), oms.open_orders());

        std::printf("\n== position (marked at last price)\n");
        std::printf("position     %lld shares @ avg %s\n", static_cast<long long>(pos.position), rupees(pos.avg_px).c_str());
        std::printf("realized     %s\n", rupees(pos.realized_pnl).c_str());
        std::printf("unrealized   %s\n", rupees(pos.unrealized_pnl).c_str());
        std::printf("total P&L    %s\n", rupees(pos.total_pnl()).c_str());

        if (st.bought_qty > 0) {
            const Price avg_buy = (st.buy_notional + st.bought_qty / 2) / st.bought_qty;
            const double slip_bps = 1e4 * static_cast<double>(avg_buy - m.vwap()) / static_cast<double>(m.vwap());
            std::printf("avg buy      %s vs market VWAP %s  ->  %+.1f bps (positive = paid more)\n",
                        rupees(avg_buy).c_str(), rupees(m.vwap()).c_str(), slip_bps);
        }

        std::filesystem::create_directories(std::filesystem::path(kFillsPath).parent_path());
        oms.write_fills_csv(kFillsPath);
        std::printf("\nfills written to %s\n", kFillsPath);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "error: %s\n", e.what());
        return 1;
    }
    return 0;
}
