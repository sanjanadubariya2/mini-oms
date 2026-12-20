// Phase 3: the order event journal, deterministic replay, and a trading-process restart
// over real TCP (single-threaded: the test drives exchange and client in turn).

#include "check.h"
#include "exchange_sim.h"
#include "journal.h"
#include "oms.h"
#include "order_server.h"
#include "pipeline.h"
#include "strategy.h"
#include "tcp_gateway.h"
#include "time_util.h"

#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <vector>

namespace {

using namespace oms;
using namespace std::chrono_literals;

constexpr std::int64_t kMidnight = 1'796'841'000;

std::string temp_path(const char* tag) { return std::string("journal_test_") + tag + "_" + std::to_string(::getpid()) + ".bin"; }

std::vector<unsigned char> slurp(const std::string& p) {
    std::ifstream in(p, std::ios::binary);
    return std::vector<unsigned char>(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
}
void spit(const std::string& p, const std::vector<unsigned char>& d) {
    std::ofstream out(p, std::ios::binary | std::ios::trunc);
    out.write(reinterpret_cast<const char*>(d.data()), static_cast<std::streamsize>(d.size()));
}

std::vector<Tick> morning() {
    std::vector<Tick> day;
    SeqNum seq = 1;
    for (std::int32_t s = 9 * 3600 + 15 * 60; s < 11 * 3600; s += 60) {
        const Price last = 100'000 + 5 * static_cast<Price>(seq % 7);
        day.push_back(Tick{seq++, (kMidnight + s) * kNsPerSec, last - 5, last + 5, last, 1'000});
    }
    return day;
}

ScheduleStrategy twap() {
    return ScheduleStrategy(Side::Buy, build_schedule(1'200, 9 * 3600 + 30 * 60, 600, std::vector<Qty>(6, 1)),
                            10 * 3600 + 30 * 60, 1'000);
}

RiskLimits limits() {
    RiskLimits l;
    l.max_long_qty = l.max_short_qty = 1'200;
    return l;
}

// Two OMSs agree on everything the journal is meant to preserve.
bool same(const OMS& a, const OMS& b) {
    const OmsStats& x = a.stats();
    const OmsStats& y = b.stats();
    if (a.order_count() != b.order_count() || a.fills().size() != b.fills().size()) return false;
    if (x.bought_qty != y.bought_qty || x.buy_notional != y.buy_notional || x.sold_qty != y.sold_qty) return false;
    for (OrderId id = 1; id <= a.order_count(); ++id) {
        const Order* p = a.find(id);
        const Order* q = b.find(id);
        if (!p || !q || p->status != q->status || p->cum_qty != q->cum_qty || p->cum_notional != q->cum_notional ||
            p->last_exec_id != q->last_exec_id || p->qty != q->qty) {
            return false;
        }
    }
    return a.open_orders() == b.open_orders() && a.max_exec_id() == b.max_exec_id();
}

void test_crc32_reference_value() {
    CHECK(crc32("123456789", 9) == 0xCBF43926u);  // the standard CRC-32 check value
}

// A whole in-process day, journalled; replaying the file twice gives the same OMS twice.
void test_replay_rebuilds_the_oms_exactly() {
    const std::string path = temp_path("replay");
    std::remove(path.c_str());
    auto strategy = twap();
    Pipeline p(strategy, limits());
    {
        OrderJournal j(path, 99);
        p.set_journal(&j);
        p.run(morning());
        CHECK(j.stats().records > 0);
        p.set_journal(nullptr);
    }
    OMS a, b;
    const ReplayResult ra = replay_journal(path, a);
    const ReplayResult rb = replay_journal(path, b);
    CHECK(ra.ok && rb.ok && ra.torn_bytes == 0 && ra.session_key == 99);
    CHECK(ra.new_orders == p.oms().stats().orders && ra.records == rb.records);
    CHECK(same(a, p.oms()) && same(a, b));
    CHECK(a.check_invariants());
    std::remove(path.c_str());
}

// A crash mid-write leaves a torn last record: replay stops before it, reopening cuts it off,
// and appending afterwards produces a clean file.
void test_torn_tail_is_cut() {
    const std::string path = temp_path("torn");
    std::remove(path.c_str());
    OMS live;
    {
        OrderJournal j(path, 5);
        for (int i = 0; i < 3; ++i) {
            OrderIntent in;
            in.qty = 10;
            const Order& o = live.on_new_order(in, i);
            j.new_order(o, in, i);
        }
    }
    auto d = slurp(path);
    const std::size_t full = d.size();
    d.resize(full - 7);  // tear the last record
    spit(path, d);
    {
        OMS o;
        const ReplayResult r = replay_journal(path, o);
        // torn_bytes counts up to the last non-zero byte (Phase 9: zeros past the records are the
        // preallocated file, not data), so a tear that ends in zero bytes reports a little less.
        CHECK(r.ok && r.new_orders == 2 && r.torn_bytes > 0 && r.good_bytes + r.torn_bytes <= full - 7);
    }
    {
        OrderJournal j(path, 5);
        CHECK(j.truncated_bytes() > 0);
        OMS o;
        replay_journal(path, o);  // the two good orders
        OrderIntent in;
        in.qty = 20;
        const Order& n = o.on_new_order(in, 9);
        j.new_order(n, in, 9);
    }
    OMS o;
    const ReplayResult r = replay_journal(path, o);
    CHECK(r.ok && r.new_orders == 3 && r.torn_bytes == 0 && o.find(3)->qty == 20);

    // A flipped byte in the middle: replay stops at that record and says how much it skipped.
    d = slurp(path);
    d[d.size() / 2] ^= 0x40;
    spit(path, d);
    OMS c;
    const ReplayResult rc = replay_journal(path, c);
    CHECK(rc.new_orders < 3 && rc.torn_bytes > 0);
    std::remove(path.c_str());
}

void test_wrong_file_is_refused() {
    const std::string path = temp_path("key");
    std::remove(path.c_str());
    { OrderJournal j(path, 1); }
    CHECK_THROWS(OrderJournal(path, 2));  // another session's journal
    spit(path, std::vector<unsigned char>(32, 'z'));
    CHECK_THROWS(OrderJournal(path, 1));  // not a journal
    OMS o;
    CHECK(!replay_journal(path, o).ok);
    std::remove(path.c_str());
    CHECK(replay_journal(path, o).ok);  // missing file: nothing to replay
}

void test_fsync_always_counts_syncs() {
    const std::string path = temp_path("sync");
    std::remove(path.c_str());
    {
        OrderJournal j(path, 3, FsyncPolicy::Always);
        j.cancel(1);
        j.uncertain();
        CHECK(j.stats().syncs == 2 && j.stats().records == 2);
    }
    std::remove(path.c_str());
}

// ---------------------------------------------------------------- restart over TCP

struct Run {
    std::unique_ptr<Pipeline>     pipeline;
    TcpOrderGateway*              gw = nullptr;
    std::unique_ptr<OrderJournal> journal;
};

SessionConfig session(std::uint64_t key, ExecId resume = 0) {
    SessionConfig c;
    c.session_key = key;
    c.resume_exec_id = resume;
    c.block_on_logon = false;
    c.backoff_initial_ms = 1;
    c.backoff_max_ms = 4;
    return c;
}

// The trading process dies twice: once right after the exchange filled an order whose
// reports it never read, and once between journalling an order and sending it. Each restart
// replays the journal, resumes the exchange session, reconciles, and trades on.
void test_trading_process_restart() {
    const std::string path = temp_path("restart");
    std::remove(path.c_str());
    constexpr std::uint64_t kKey = 61;
    OrderServer srv(0);
    auto strategy = twap();
    const auto day = morning();

    const auto start = [&](bool restore) {
        Run r;
        OMS scratch;
        const ExecId resume = restore ? replay_journal(path, scratch).max_exec_id : 0;
        auto gw = std::make_unique<TcpOrderGateway>("127.0.0.1", srv.port(), session(kKey, resume));
        r.gw = gw.get();
        r.pipeline = std::make_unique<Pipeline>(strategy, limits(), std::move(gw));
        r.journal = std::make_unique<OrderJournal>(path, kKey);
        if (restore) {
            const ReplayResult rr = r.pipeline->restore(path, r.journal.get());
            CHECK(rr.ok);
        } else {
            r.pipeline->set_journal(r.journal.get());
        }
        for (int i = 0; i < 500 && r.pipeline->phase() != LinkPhase::Live; ++i) {
            srv.poll(1ms);
            r.pipeline->poll_reports();
        }
        CHECK(r.pipeline->phase() == LinkPhase::Live);
        return r;
    };

    Run run = start(false);
    std::size_t i = 0;
    int crashes = 0;
    for (; i < day.size(); ++i) {
        srv.on_tick(day[i]);
        const auto before = run.pipeline->oms().stats().orders;
        run.pipeline->on_tick(day[i]);
        srv.poll(5ms);
        const bool sent = run.pipeline->oms().stats().orders > before;
        if (sent && crashes == 0 && i >= 25) {
            // Crash 1: the exchange has filled the order; its reports are on the wire, unread.
            run = Run{};  // everything destroyed: socket closed, journal closed
            ++crashes;
            run = start(true);
            CHECK(run.pipeline->recovery().restored_orders > 0);
            CHECK(run.gw->last_ack().status == LogonStatus::Resumed && run.gw->last_ack().replayed >= 1);
            CHECK(run.pipeline->oms().stats().fills == srv.stats().fills);  // the unread fill arrived once
            continue;
        }
        if (sent && crashes == 1 && i >= 50) {
            // Crash 2: the next order was journalled, then the process died before sending it.
            const OrderId next = run.pipeline->oms().order_count() + 1;
            run = Run{};
            {
                OMS o;
                replay_journal(path, o);
                OrderJournal j(path, kKey);
                OrderIntent in;
                in.qty = 20;
                const Order& n = o.on_new_order(in, day[i].ts_ns);
                CHECK(n.id == next);
                j.new_order(n, in, day[i].ts_ns);  // ...and no send
            }
            ++crashes;
            const auto stats_before = srv.stats().orders;
            run = start(true);
            CHECK(srv.stats().orders == stats_before);  // the restart sent no order by itself
            const Order* ghost = run.pipeline->oms().find(next);
            CHECK(ghost && ghost->status == OrderStatus::Rejected);  // NOT_RECEIVED at the exchange
            CHECK(run.pipeline->oms().stats().not_received == 1);
            continue;
        }
        for (int k = 0; k < 3; ++k) {
            srv.poll(1ms);
            run.pipeline->poll_reports();
        }
    }
    CHECK(run.pipeline->settle(500) == 0);
    const OMS& oms = run.pipeline->oms();
    CHECK(crashes == 2);
    CHECK(oms.stats().fills == srv.stats().fills);  // every execution counted once, none lost
    CHECK(oms.order_count() == srv.stats().orders + 1);  // + the ghost; nothing sent twice
    CHECK(srv.stats().duplicate_orders == 0 && srv.stats().resumes == 2);
    CHECK(oms.stats().bought_qty == 1'200 && oms.check_invariants());
    CHECK(oms.stats().anomalies == 0);

    // The final journal, replayed once more, gives the same OMS.
    run.pipeline->set_journal(nullptr);
    run.journal.reset();
    OMS again;
    CHECK(replay_journal(path, again).ok && same(again, oms));
    std::remove(path.c_str());
}

}  // namespace

// Upgrade Phase 9: records are copied into a shared file mapping, not written. The guarantee
// is unchanged: a process that dies without running a destructor (here: a forked child that
// calls _exit) leaves every appended record in the file. The file is then longer than its
// records (the preallocated zeros); replay must not report those as torn, and reopening must
// append right after the last record.
void test_records_survive_a_process_crash() {
    const std::string path = temp_path("crash");
    std::remove(path.c_str());
    const pid_t pid = ::fork();
    if (pid == 0) {
        auto* j = new OrderJournal(path, 7);  // never deleted: no munmap, no truncate
        OMS live;
        for (int i = 0; i < 5; ++i) {
            OrderIntent in;
            in.qty = 10 + i;
            const Order& o = live.on_new_order(in, i);
            j->new_order(o, in, i);
        }
        ::_exit(0);
    }
    int status = 0;
    CHECK(pid > 0 && ::waitpid(pid, &status, 0) == pid && WIFEXITED(status));
    CHECK(slurp(path).size() >= (1u << 20));  // still the preallocated length
    {
        OMS o;
        const ReplayResult r = replay_journal(path, o);
        CHECK(r.ok && r.new_orders == 5 && r.torn_bytes == 0 && o.find(5)->qty == 14);
    }
    {
        OrderJournal j(path, 7);
        CHECK(j.truncated_bytes() == 0);
        OMS o;
        replay_journal(path, o);
        OrderIntent in;
        in.qty = 99;
        const Order& n = o.on_new_order(in, 9);
        j.new_order(n, in, 9);
    }
    OMS o;
    const ReplayResult r = replay_journal(path, o);
    CHECK(r.ok && r.new_orders == 6 && r.torn_bytes == 0 && o.find(6)->qty == 99);
    CHECK(slurp(path).size() == r.good_bytes);  // closed cleanly: cut to its records
    std::remove(path.c_str());
}

// More records than the first 1 MiB chunk holds: the file and the mapping grow, and every
// record is still there, in order.
void test_journal_grows_past_its_first_chunk() {
    const std::string path = temp_path("grow");
    std::remove(path.c_str());
    OMS live;
    constexpr int kN = 40'000;  // NewOrder records are 45 bytes: ~1.8 MB
    {
        OrderJournal j(path, 3);
        for (int i = 0; i < kN; ++i) {
            OrderIntent in;
            in.qty = 1 + i % 1000;
            const Order& o = live.on_new_order(in, i);
            j.new_order(o, in, i);
        }
        CHECK(j.stats().bytes > (1u << 20));
    }
    OMS o;
    const ReplayResult r = replay_journal(path, o);
    CHECK(r.ok && r.new_orders == static_cast<std::uint64_t>(kN) && r.torn_bytes == 0);
    CHECK(o.find(kN)->qty == 1 + (kN - 1) % 1000);
    std::remove(path.c_str());
}

int main() {
    test_crc32_reference_value();
    test_replay_rebuilds_the_oms_exactly();
    test_torn_tail_is_cut();
    test_wrong_file_is_refused();
    test_fsync_always_counts_syncs();
    test_trading_process_restart();
    test_records_survive_a_process_crash();
    test_journal_grows_past_its_first_chunk();
    return check_summary("journal");
}
