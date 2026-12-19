// Phase 3 micro-benchmarks. Real numbers from this machine; nothing here is a model.
//
//   1. arbiter normal path      ns/packet, A/B duplicates, no loss: Skip policy vs Hold + FeedRecovery
//   2. arbiter under loss       5% independent loss per line, recovery answered in-process
//   3. md recovery round trip   hole -> Live over real TCP on 127.0.0.1 (retransmit 1..1000, snapshot)
//   4. journal append           ns/record, fsync none vs always
//   5. reconciliation           link cut -> pipeline Live again, with k live orders to settle by STATUS
//
// Build type matters: run ./build-release/bench_recovery for the numbers that go in the docs.

#include "clock.h"
#include "feed_arbiter.h"
#include "journal.h"
#include "md_recovery.h"
#include "oms.h"
#include "order_server.h"
#include "pipeline.h"
#include "strategy.h"
#include "tcp_gateway.h"

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <random>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace oms;
using namespace std::chrono_literals;

Tick tick(SeqNum s) { return Tick{s, static_cast<TimestampNs>(s), 995, 1'005, 1'000, 10}; }

struct Pct {
    double p50, p99, max;
};
Pct pct(std::vector<std::int64_t> v) {
    std::sort(v.begin(), v.end());
    const auto at = [&](double q) { return static_cast<double>(v[static_cast<std::size_t>(q * static_cast<double>(v.size() - 1))]); };
    return Pct{at(0.5), at(0.99), static_cast<double>(v.back())};
}

// Answers every request at once, from memory: isolates the CPU cost of the state machine.
struct InstantChannel final : RecoveryChannel {
    FeedRecovery* rec = nullptr;
    std::vector<Tick>* out = nullptr;
    std::int64_t now = 0;
    std::uint64_t requests = 0;
    bool request_retransmit(std::uint32_t id, SeqNum from, std::uint32_t count) override {
        ++requests;
        for (SeqNum s = from; s < from + count; ++s) rec->on_recovered(id, tick(s), *out);
        pending_id = id;
        return true;
    }
    bool request_snapshot(std::uint32_t) override { return false; }
    std::uint32_t pending_id = 0;
};

void bench_arbiter() {
    constexpr SeqNum N = 2'000'000;
    std::vector<Tick> out;
    out.reserve(4'096);
    std::mt19937_64 rng(1);
    std::uniform_real_distribution<double> u(0, 1);
    std::vector<std::uint8_t> drop_a(N + 1), drop_b(N + 1);
    for (SeqNum s = 1; s <= N; ++s) {
        drop_a[s] = u(rng) < 0.05;
        drop_b[s] = u(rng) < 0.05;
    }

    for (int loss = 0; loss <= 1; ++loss) {
        for (int hold = 0; hold <= 1; ++hold) {
            FeedArbiter a(10'000'000, 1'024, 1, HolePolicy::Skip);
            InstantChannel ch;
            std::unique_ptr<FeedRecovery> rec;
            if (hold) {
                FeedRecoveryConfig c;
                c.ab_wait_ns = 0;  // ask at once: the cost of a request, not of waiting
                rec = std::make_unique<FeedRecovery>(a, ch, c);
                ch.rec = rec.get();
                ch.out = &out;
            }
            std::uint64_t delivered = 0, packets = 0;
            const std::int64_t t0 = mono_ns();
            for (SeqNum s = 1; s <= N; ++s) {
                const std::int64_t now = static_cast<std::int64_t>(s) * 2'000'000;  // 500 ticks/s of feed time
                if (!loss || !drop_a[s]) a.on_packet(tick(s), now, out), ++packets;
                if (!loss || !drop_b[s]) a.on_packet(tick(s), now, out), ++packets;
                if (rec) {
                    rec->on_timer(now, out);
                    if (rec->state() == FeedState::Retransmitting) rec->on_retransmit_done(ch.pending_id, RecoveryStatus::Ok, now, out);
                } else {
                    a.on_timer(now, out);
                }
                delivered += out.size();
                out.clear();
            }
            const double ns = static_cast<double>(mono_ns() - t0) / static_cast<double>(packets);
            std::printf("arbiter  %-12s %-22s %6.1f ns/packet  delivered %llu/%llu  lost %llu  recovered %llu\n",
                        loss ? "5%+5% loss" : "no loss", hold ? "Hold + FeedRecovery" : "Skip (no recovery)", ns,
                        static_cast<unsigned long long>(delivered), static_cast<unsigned long long>(N),
                        static_cast<unsigned long long>(a.lost()), static_cast<unsigned long long>(a.recovered()));
        }
    }
}

void bench_md_recovery_tcp() {
    MdRecoveryServer srv(0, 100'000);
    for (SeqNum s = 1; s <= 50'000; ++s) srv.record(tick(s));
    std::atomic<bool> stop{false};
    std::thread th([&] {
        while (!stop) srv.poll(200us);
    });
    for (const std::uint32_t hole : {1u, 10u, 100u, 1'000u, 0u}) {  // 0 = snapshot
        std::vector<std::int64_t> d;
        for (int rep = 0; rep < 200; ++rep) {
            FeedArbiter a;
            MdRecoveryClient client("127.0.0.1", srv.port());
            FeedRecoveryConfig c;
            c.ab_wait_ns = 0;
            c.max_retransmit = hole == 0 ? 0 : 10'000;  // 0: every hole goes straight to a snapshot
            FeedRecovery rec(a, client, c);
            std::vector<Tick> out;
            const SeqNum base = 1'000 + static_cast<SeqNum>(rep) * 200;  // every hole inside the 50,000 published ticks
            a.skip_to(base, out);
            out.clear();
            const SeqNum after = base + (hole == 0 ? 5 : hole);
            a.on_packet(tick(after), mono_ns(), out);  // a hole of `hole` ticks in front of it
            const std::int64_t t0 = mono_ns();
            rec.on_timer(t0, out);
            while (rec.state() != FeedState::Live && mono_ns() - t0 < 1'000'000'000) {
                pollfd p{client.fd(), client.poll_events(), 0};
                ::poll(&p, 1, 1);
                client.on_ready(p.revents, rec, mono_ns(), out);
                rec.on_timer(mono_ns(), out);
            }
            d.push_back(mono_ns() - t0);
        }
        const Pct p = pct(d);
        std::printf("md recovery over tcp  %-22s p50 %7.1f us  p99 %7.1f us  max %7.1f us  (n=%zu, first request opens the connection)\n",
                    hole ? ("retransmit " + std::to_string(hole) + " tick(s)").c_str() : "snapshot", p.p50 / 1e3,
                    p.p99 / 1e3, p.max / 1e3, d.size());
    }
    stop = true;
    th.join();
}

void bench_journal() {
    const std::string path = "bench_journal_" + std::to_string(::getpid()) + ".bin";
    for (const FsyncPolicy pol : {FsyncPolicy::None, FsyncPolicy::Always}) {
        std::remove(path.c_str());
        OrderJournal j(path, 1, pol);
        const int n = pol == FsyncPolicy::None ? 100'000 : 300;
        std::vector<std::int64_t> d;
        d.reserve(static_cast<std::size_t>(n));
        ExecReport r{ExecType::Fill, 1, 10, 100'000, 5};
        r.exec_id = 1;
        r.cum_qty = 10;
        r.order_qty = 10;
        for (int i = 0; i < n; ++i) {
            r.exec_id = static_cast<ExecId>(i + 1);
            const std::int64_t t0 = mono_ns();
            j.report(r);
            d.push_back(mono_ns() - t0);
        }
        const Pct p = pct(d);
        std::printf("journal append (report record, %llu B)  fsync %-6s p50 %9.0f ns  p99 %9.0f ns  max %10.0f ns  (n=%d)\n",
                    static_cast<unsigned long long>(j.stats().bytes / j.stats().records),
                    pol == FsyncPolicy::None ? "none" : "always", p.p50, p.p99, p.max, n);
    }
    std::remove(path.c_str());
}

void bench_reconcile() {
    {  // Pipeline: link cut -> reconnect -> logon/resume -> Live, with nothing to reconcile.
        std::vector<std::int64_t> d;
        for (int rep = 0; rep < 50; ++rep) {
            OrderServer srv(0);
            SessionConfig c;
            c.session_key = 7;
            c.heartbeat_ms = 0;
            c.block_on_logon = false;
            c.backoff_initial_ms = 0;  // the protocol's cost, not the backoff's
            auto owned = std::make_unique<TcpOrderGateway>("127.0.0.1", srv.port(), c);
            TcpOrderGateway& gw = *owned;
            std::vector<ExecReport> tmp;
            while (gw.link().state != LinkState::Up) {
                srv.poll(0ms);
                gw.poll_reports(tmp);
            }
            PeriodicStrategy strategy(Side::Buy, 1'000'000, 1);
            Pipeline p(strategy, RiskLimits{}, std::move(owned));
            gw.drop_connection();
            const std::int64_t t0 = mono_ns();
            p.poll_reports();
            while (p.phase() != LinkPhase::Live && mono_ns() - t0 < 2'000'000'000) {
                srv.poll(0ms);
                p.poll_reports();
            }
            d.push_back(mono_ns() - t0);
        }
        const Pct q = pct(d);
        std::printf("pipeline link cut -> Live (reconnect + logon + resume, nothing live)  p50 %7.1f us  p99 %7.1f us  max %7.1f us  (n=%zu)\n",
                    q.p50 / 1e3, q.p99 / 1e3, q.max / 1e3, d.size());
    }
    // Status reconciliation: k orders known to the OMS, all UNCERTAIN after the cut.
    for (const int k : {1, 10, 100}) {
        std::vector<std::int64_t> d;
        for (int rep = 0; rep < 30; ++rep) {
            OrderServerConfig sc;
            sc.cancel_on_disconnect = false;
            OrderServer srv(0, sc);
            srv.on_tick(Tick{1, 1, 995, 1'005, 1'000, 100});
            SessionConfig c;
            c.session_key = 9;
            c.heartbeat_ms = 0;
            c.block_on_logon = false;
            c.backoff_initial_ms = 0;
            TcpOrderGateway gw("127.0.0.1", srv.port(), c);
            std::vector<ExecReport> rs;
            while (gw.link().state != LinkState::Up) {
                srv.poll(0ms);
                gw.poll_reports(rs);
            }
            OMS oms;
            OrderIntent in;
            in.type = OrderType::Limit;
            in.qty = 1;
            in.limit_px = 900;
            for (int i = 0; i < k; ++i) gw.send_order(oms.on_new_order(in, 1));
            while (oms.stats().acks < static_cast<std::uint64_t>(k)) {
                srv.poll(0ms);
                rs.clear();
                gw.poll_reports(rs);
                for (const auto& r : rs) oms.on_exec_report(r);
            }
            gw.drop_connection();
            oms.mark_all_uncertain();
            const std::int64_t t0 = mono_ns();
            while (gw.link().state != LinkState::Up) {
                srv.poll(0ms);
                rs.clear();
                gw.poll_reports(rs);
            }
            for (const OrderId id : oms.uncertain_ids()) gw.request_status(id);
            while (oms.uncertain_orders() > 0 && mono_ns() - t0 < 2'000'000'000) {
                srv.poll(0ms);
                rs.clear();
                gw.poll_reports(rs);
                for (const auto& r : rs) oms.on_exec_report(r);
            }
            d.push_back(mono_ns() - t0);
        }
        const Pct q = pct(d);
        std::printf("reconnect+status reconciliation of %3d UNCERTAIN order(s)  p50 %7.1f us  p99 %7.1f us  max %7.1f us  (n=%zu)\n",
                    k, q.p50 / 1e3, q.p99 / 1e3, q.max / 1e3, d.size());
    }
}

}  // namespace

int main() {
    std::setvbuf(stdout, nullptr, _IOLBF, 0);  // line-buffered: progress shows as it happens
    bench_arbiter();
    bench_md_recovery_tcp();
    bench_journal();
    bench_reconcile();
    return 0;
}
