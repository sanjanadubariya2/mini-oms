#include "threaded_session.h"

#include <ctime>
#include <stdexcept>

#include "analytics.h"
#include "clock.h"
#include "feed_handler.h"
#include "seqlock.h"
#include "spsc_ring.h"
#include "strategy.h"
#include "thread_gateway.h"
#include "time_util.h"

namespace oms {

void wait_until_ns(std::int64_t t, bool spin) {
    for (;;) {
        const std::int64_t left = t - mono_ns();
        if (left <= 0) return;
        if (!spin && left > 150'000) {
            timespec ts{0, static_cast<long>(left - 100'000)};
            ::nanosleep(&ts, nullptr);
        } else {
            cpu_relax();
        }
    }
}

namespace {

enum ThreadId : std::size_t { kMd, kFeed, kStrategy, kOms, kGateway, kThreads };
const char* const kThreadNames[kThreads] = {"md-rx", "feed", "strategy", "oms", "gateway"};

// receive -> feed
struct MdMsg {
    enum class Kind : std::uint8_t { Packet, FileTick, End };
    Kind         kind = Kind::End;
    MdPacket     packet{};   // FileTick: only .tick is used
    std::int64_t rx_ns = 0;  // when it was read (file: its scheduled arrival)
    std::int64_t pushed_ns = 0;
};

// What the feed thread decides once per day, for the other threads. Owned by the session
// (kept until the end), lent to the threads by pointer: the feed thread fills it before
// pushing the message that carries it and never touches it again; the strategy thread moves
// the strategies out before passing the message on; the OMS thread only reads it.
struct DayPlan {
    std::int32_t                                              date = 0;
    std::uint32_t                                             gen = 0;
    std::array<std::string, kMaxSlots>                        skipped;
    std::array<std::unique_ptr<Strategy>, kMaxSlots>  strategies;
    WindowBenchmark                                           bench;  // DayEnd
};

// feed -> strategy -> oms (the strategy thread fills in the intents)
struct MarketMsg {
    enum class Kind : std::uint8_t { Tick, DayStart, DayEnd, Stop };
    Kind          kind = Kind::Stop;
    bool          accepted = false;  // the FeedHandler applied the tick
    bool          stale = false;     // the feed cannot vouch for its data
    Tick          tick{};
    MarketState   m{};
    std::int64_t  rx_ns = 0;
    std::int64_t  pushed_ns = 0;
    std::uint64_t tick_no = 0;       // 1, 2, ...: lockstep completion
    DayPlan*      plan = nullptr;
    std::array<bool, kMaxSlots>        has_intent{};
    std::array<OrderIntent, kMaxSlots> intent{};
};

// oms -> strategy: the latest position view of one pipeline.
struct ViewSnapshot {
    std::uint64_t gen = 0;      // which day's pipeline (0 = none yet)
    std::uint64_t intents = 0;  // how many of the strategy's intents the OMS had processed
    PositionView  view{};
};

class NullStrategy final : public Strategy {  // the OMS thread's pipelines never call it
public:
    std::optional<OrderIntent> on_market(const MarketState&, const PositionView&) override { return std::nullopt; }
};

}  // namespace

struct ThreadedSession::Impl {
    Impl(AlgoConfig c, std::vector<Algo> a, GatewayFactory f, bool remote_orders, ThreadingConfig t)
        : cfg(c),
          algos(std::move(a)),
          factory(std::move(f)),
          remote(remote_orders),
          tc(std::move(t)),
          q_md(tc.queue_capacity),
          q_feed(tc.queue_capacity),
          q_strat(tc.queue_capacity),
          glink(tc.queue_capacity, tc.wait, abort),
          results(algos.size()) {
        if (algos.empty() || algos.size() > kMaxSlots) throw std::invalid_argument("1 or 2 algos");
        for (Algo algo : algos) {  // Phase 7 algos manage their orders from the OMS side: one thread only
            if (is_phase7(algo)) throw std::invalid_argument(std::string(algo_name(algo)) + " runs with --threads st only");
        }
        if (tc.lockstep && remote) throw std::invalid_argument("lockstep needs in-process orders");
        bucket_count(cfg.start_sec, cfg.end_sec, cfg.slice_sec);  // validates the window
        glink.oms_bell = &bell_oms;
        tc.cpus.resize(kThreads, -1);
        pending_cap = tc.queue_capacity * 2 + 16;  // intents in flight are bounded by ring 3
        lockstep_fds.reserve(2);
    }

    // ---- configuration (main thread, before run) ----
    AlgoConfig                          cfg;
    std::vector<Algo>                   algos;
    GatewayFactory                      factory;
    bool                                remote;
    ThreadingConfig                     tc;
    PipelineHook                        hook;
    std::function<void(RiskLimits&)>    limits_hook;

    // ---- shared between threads ----
    std::atomic<bool>          abort{false};
    std::atomic<bool>          md_stop{false};    // feed -> md: the session is over
    std::atomic<std::uint64_t> completed{0};      // oms -> feed (lockstep): ticks fully processed
    SpscRing<MdMsg>            q_md;
    SpscRing<MarketMsg>        q_feed;
    SpscRing<MarketMsg>        q_strat;
    GatewayLink                glink;
    Doorbell                   bell_md, bell_feed, bell_strat, bell_oms;
    std::array<SeqLock<ViewSnapshot>, kMaxSlots> views;
    std::array<std::unique_ptr<LatencyRecorder>, kThreads> lat;  // one per thread, merged after join

    // ---- feed thread ----
    std::vector<std::unique_ptr<DayPlan>> plans;
    std::vector<std::vector<Tick>>        history;
    std::vector<Tick>                     today;
    std::int32_t                          date = 0;
    std::uint32_t                         gen = 0;
    FeedHandler                           feed;
    bool                                  market_stale = false;
    std::uint64_t                         ticks_pushed = 0;
    std::uint64_t                         tick_count = 0;
    TimestampNs                           first = 0, last = 0;
    std::unique_ptr<MdReceiver>           rx;   // network mode (sockets: md thread; counters read after)
    std::unique_ptr<MdSequencer>          seq;  // network mode (feed thread)
    NetworkFeedConfig                     net;
    bool                                  no_data = false;
    std::vector<pollfd>                   lockstep_fds = std::vector<pollfd>(0);

    // ---- strategy thread ----
    struct Pending {
        std::uint64_t seq = 0;
        Side          side = Side::Buy;
        Qty           qty = 0;
    };
    std::size_t pending_cap = 0;

    // ---- oms thread (read by main after join) ----
    DayBook                             book;
    std::vector<std::vector<DayResult>> results;
    std::uint64_t                       late_events = 0;
    std::uint64_t                       stashed = 0;

    // ---- main thread ----
    std::array<StageThread, kThreads> threads;
    std::unique_ptr<LatencyRecorder>  merged;
    std::int64_t                      wall_ns = 0;

    LatencyRecorder* recorder(ThreadId t) { return lat[t].get(); }

    template <typename T>
    void push(SpscRing<T>& q, T msg, Doorbell& consumer, LatencyRecorder* r) {
        if (r) msg.pushed_ns = mono_ns();
        std::uint32_t attempt = 0;
        while (!q.try_push(msg)) {  // backpressure: wait for the consumer, never drop
            if (abort.load(std::memory_order_relaxed)) throw StageAborted();
            backoff(tc.wait, attempt);
        }
        if (tc.wait == WaitPolicy::Block) consumer.ring();
    }

    void fail_all() {
        abort.store(true);
        md_stop.store(true);
        for (Doorbell* b : {&bell_md, &bell_feed, &bell_strat, &bell_oms, &glink.gateway_bell}) b->ring_always();
    }

    // ================= feed thread =================
    void feed_tick(const Tick& t, std::int64_t rx_ns) {
        if (tick_count++ == 0) first = t.ts_ns;
        last = t.ts_ns;
        const std::int32_t d = ist_date(t.ts_ns);
        if (today.empty() || d != date) {
            if (!today.empty()) end_day();
            date = d;
            start_day();
        }
        today.push_back(t);

        LatencyRecorder* r = recorder(kFeed);
        MarketMsg m;
        m.kind = MarketMsg::Kind::Tick;
        m.tick = t;
        m.rx_ns = rx_ns;
        const std::int64_t t0 = r ? mono_ns() : 0;
        m.accepted = feed.on_tick(t);
        if (r) r->record(Stage::FeedHandler, mono_ns() - t0);
        m.m = feed.state();
        m.stale = feed.data_stale();
        if (tc.lockstep) {  // the OMS must have finished the previous tick, reports included
            std::vector<pollfd>& none = lockstep_fds;
            while (completed.load(std::memory_order_acquire) < ticks_pushed) {
                if (abort.load(std::memory_order_relaxed)) throw StageAborted();
                idle_wait(tc.wait, bell_feed, none, 100, [&] {
                    return completed.load(std::memory_order_acquire) >= ticks_pushed ||
                           abort.load(std::memory_order_relaxed);
                });
            }
        }
        m.tick_no = ++ticks_pushed;
        push(q_feed, m, bell_strat, r);
    }

    void start_day() {
        today.reserve(history.empty() ? 1'024 : history.back().size() + 256);
        auto plan = std::make_unique<DayPlan>();
        plan->date = date;
        plan->gen = ++gen;
        for (std::size_t i = 0; i < algos.size(); ++i) {
            RunPlan rp = plan_run(algos[i], cfg, history);
            plan->skipped[i] = std::move(rp.skipped);
            plan->strategies[i] = std::move(rp.strategy);
        }
        feed = FeedHandler{};  // like a new day's pipeline: a fresh feed handler
        feed.set_data_stale(market_stale);
        MarketMsg m;
        m.kind = MarketMsg::Kind::DayStart;
        m.plan = plan.get();
        plans.push_back(std::move(plan));
        push(q_feed, m, bell_strat, nullptr);
    }

    void end_day() {
        auto plan = std::make_unique<DayPlan>();
        plan->date = date;
        plan->bench = window_benchmark(today, cfg.start_sec, cfg.end_sec);
        MarketMsg m;
        m.kind = MarketMsg::Kind::DayEnd;
        m.plan = plan.get();
        plans.push_back(std::move(plan));
        push(q_feed, m, bell_strat, nullptr);
        history.push_back(std::move(today));
        today.clear();
    }

    void feed_finish() {
        if (!today.empty()) end_day();
        MarketMsg m;
        m.kind = MarketMsg::Kind::Stop;
        push(q_feed, m, bell_strat, nullptr);
    }

    void run_feed_file() {
        MdMsg p;
        std::vector<pollfd> none;
        none.reserve(1);
        for (;;) {
            if (q_md.try_pop(p)) {
                if (p.kind == MdMsg::Kind::End) break;
                if (LatencyRecorder* r = recorder(kFeed); r && p.pushed_ns) {
                    r->record(Stage::QueueMdToFeed, mono_ns() - p.pushed_ns);
                }
                feed_tick(p.packet.tick, p.rx_ns);
                continue;
            }
            if (abort.load(std::memory_order_relaxed)) throw StageAborted();
            idle_wait(tc.wait, bell_feed, none, 100, [&] { return !q_md.empty_for_consumer(); });
        }
        feed_finish();
    }

    void run_feed_network(const NetworkFeedConfig& fc) {
        std::vector<Tick> ready;
        ready.reserve(1'024);
        seq->set_stale_callback([this](bool s) {
            market_stale = s;
            feed.set_data_stale(s);
        });
        std::vector<pollfd> fds;
        fds.reserve(2);
        const auto emit = [&](std::int64_t rx_ns) {
            for (const Tick& t : ready) feed_tick(t, rx_ns);
            ready.clear();
        };
        const auto client_check = [&](std::int64_t now) {
            if (seq->client_fd() < 0) return;
            pollfd p{seq->client_fd(), seq->client_events(), 0};
            if (::poll(&p, 1, 0) > 0) seq->on_client_ready(p.revents, now, ready);
        };
        const std::int64_t begin = mono_ns();
        bool started = false;
        std::int64_t last_rx = 0;
        MdMsg p;
        for (;;) {
            const std::int64_t now = mono_ns();
            if (seq->done(now)) break;
            if (started && !seq->got_end_of_session() &&
                now - last_rx >= static_cast<std::int64_t>(fc.idle_timeout_ms) * 1'000'000) {
                break;
            }
            if (!started && fc.first_packet_timeout_ms > 0 &&
                now - begin >= static_cast<std::int64_t>(fc.first_packet_timeout_ms) * 1'000'000) {
                no_data = true;
                break;
            }
            if (q_md.try_pop(p)) {
                if (LatencyRecorder* r = recorder(kFeed); r && p.pushed_ns) {
                    r->record(Stage::QueueMdToFeed, mono_ns() - p.pushed_ns);
                }
                seq->on_packet(p.packet, p.rx_ns, ready);
                started = true;
                last_rx = p.rx_ns;
                client_check(p.rx_ns);
                seq->on_timer(p.rx_ns, ready);  // as in MdReceiver: timers and stale flag before delivery
                emit(p.rx_ns);
                continue;
            }
            client_check(now);
            seq->on_timer(now, ready);
            if (!ready.empty()) {
                emit(now);
                continue;
            }
            if (abort.load(std::memory_order_relaxed)) throw StageAborted();
            fds.clear();
            if (seq->client_fd() >= 0) fds.push_back(pollfd{seq->client_fd(), seq->client_events(), 0});
            const int timeout = !started ? 100 : seq->wants_fast_timer() ? 1 : 100;
            idle_wait(tc.wait, bell_feed, fds, timeout, [&] { return !q_md.empty_for_consumer(); });
        }
        seq->finish(ready);
        emit(mono_ns());
        md_stop.store(true, std::memory_order_release);
        bell_md.ring_always();
        feed_finish();
    }

    // ================= md thread =================
    void run_md_file(const std::vector<Tick>& ticks, std::int64_t pace_tps, bool pace_spin) {
        LatencyRecorder* r = recorder(kFeed);  // stamps only (the md thread records nothing itself)
        const std::int64_t start = mono_ns() + 1'000'000;
        for (std::size_t i = 0; i < ticks.size(); ++i) {
            MdMsg m;
            m.kind = MdMsg::Kind::FileTick;
            m.packet.tick = ticks[i];
            if (pace_tps > 0) {
                const std::int64_t at =
                    start + static_cast<std::int64_t>(static_cast<double>(i) * 1e9 / static_cast<double>(pace_tps));
                wait_until_ns(at, pace_spin);
                m.rx_ns = at;
            } else {
                m.rx_ns = mono_ns();
            }
            push(q_md, m, bell_feed, r);
        }
        MdMsg end;
        end.kind = MdMsg::Kind::End;
        push(q_md, end, bell_feed, nullptr);
    }

    void run_md_network() {
        LatencyRecorder* r = recorder(kFeed);
        std::vector<pollfd> fds;
        fds.reserve(rx->lines() + 1);
        while (!md_stop.load(std::memory_order_acquire)) {
            const std::int64_t t = mono_ns();
            bool got = false;
            for (std::size_t line = 0; line < rx->lines(); ++line) {
                rx->read_line(line, [&](const MdPacket& pk) {
                    MdMsg m;
                    m.kind = MdMsg::Kind::Packet;
                    m.packet = pk;
                    m.rx_ns = t;
                    push(q_md, m, bell_feed, r);
                    got = true;
                });
            }
            if (got) continue;
            if (abort.load(std::memory_order_relaxed)) throw StageAborted();
            fds.clear();
            for (std::size_t line = 0; line < rx->lines(); ++line) fds.push_back(pollfd{rx->fd(line), POLLIN, 0});
            // Block: sleep until a socket has data (or the feed says stop). Spin / Yield: read again.
            idle_wait(tc.wait, bell_md, fds, 100, [&] { return md_stop.load(std::memory_order_acquire); });
        }
    }

    // ================= strategy thread =================
    void run_strategy() {
        LatencyRecorder* r = recorder(kStrategy);
        std::array<std::unique_ptr<Strategy>, kMaxSlots> strat;
        std::array<std::uint64_t, kMaxSlots> slot_gen{}, next_seq{};
        std::array<std::vector<Pending>, kMaxSlots> pending;  // ring per slot, intents the OMS has not seen
        std::array<std::size_t, kMaxSlots> p_head{}, p_size{};
        for (auto& v : pending) v.resize(pending_cap);
        std::vector<pollfd> none;
        none.reserve(1);
        MarketMsg m;
        for (;;) {
            if (!q_feed.try_pop(m)) {
                if (abort.load(std::memory_order_relaxed)) throw StageAborted();
                idle_wait(tc.wait, bell_strat, none, 100, [&] { return !q_feed.empty_for_consumer(); });
                continue;
            }
            if (r && m.pushed_ns) r->record(Stage::QueueFeedToStrategy, mono_ns() - m.pushed_ns);
            switch (m.kind) {
                case MarketMsg::Kind::Tick:
                    for (std::size_t k = 0; k < algos.size(); ++k) {
                        m.has_intent[k] = false;
                        if (!strat[k] || !m.accepted) continue;
                        const std::int64_t t0 = r ? mono_ns() : 0;
                        // The OMS's latest view, plus what it has not seen yet.
                        const ViewSnapshot s = views[k].load();
                        PositionView pv{};
                        std::uint64_t processed = 0;
                        if (s.gen == slot_gen[k]) {
                            pv = s.view;
                            processed = s.intents;
                        }
                        while (p_size[k] > 0 && pending[k][p_head[k]].seq <= processed) {
                            p_head[k] = (p_head[k] + 1) % pending_cap;
                            --p_size[k];
                        }
                        for (std::size_t i = 0, at = p_head[k]; i < p_size[k]; ++i, at = (at + 1) % pending_cap) {
                            const Pending& pd = pending[k][at];
                            (pd.side == Side::Buy ? pv.open_buy_qty : pv.open_sell_qty) += pd.qty;
                        }
                        const auto intent = strat[k]->on_market(m.m, pv);
                        if (r) r->record(Stage::Strategy, mono_ns() - t0);
                        if (!intent) continue;
                        if (p_size[k] == pending_cap) throw std::logic_error("too many intents in flight");
                        pending[k][(p_head[k] + p_size[k]) % pending_cap] = Pending{++next_seq[k], intent->side, intent->qty};
                        ++p_size[k];
                        m.has_intent[k] = true;
                        m.intent[k] = *intent;
                    }
                    push(q_strat, m, bell_oms, r);
                    break;
                case MarketMsg::Kind::DayStart:
                    for (std::size_t k = 0; k < algos.size(); ++k) {
                        strat[k] = std::move(m.plan->strategies[k]);
                        slot_gen[k] = m.plan->gen;
                        next_seq[k] = 0;
                        p_head[k] = p_size[k] = 0;
                    }
                    push(q_strat, m, bell_oms, nullptr);
                    break;
                case MarketMsg::Kind::DayEnd:
                    for (auto& s : strat) s.reset();
                    push(q_strat, m, bell_oms, nullptr);
                    break;
                case MarketMsg::Kind::Stop:
                    push(q_strat, m, bell_oms, nullptr);
                    return;
            }
        }
    }

    // ================= oms thread =================
    void run_oms() {
        LatencyRecorder* r = recorder(kOms);
        GatewayPort port(glink);
        port.set_latency(r);
        NullStrategy null_strategy;
        std::array<std::unique_ptr<Pipeline>, kMaxSlots> pipes;
        std::array<std::uint64_t, kMaxSlots> slot_gen{};
        const DayPlan* day = nullptr;
        Price last_px = 0;
        std::vector<pollfd> none;
        none.reserve(1);

        const auto publish = [&](std::size_t k) {
            ViewSnapshot s;
            s.gen = slot_gen[k];
            s.intents = pipes[k]->intents();
            s.view = pipes[k]->oms().view(last_px);
            views[k].store(s);
        };
        const auto deliver_all = [&] {
            for (std::size_t k = 0; k < kMaxSlots; ++k) {
                if (!pipes[k]) continue;
                pipes[k]->poll_reports();
                publish(k);
            }
        };

        MarketMsg m;
        for (;;) {
            bool work = port.pump();
            // The marker may also have been taken by a pump inside the pipeline (the day-end
            // settle waits for reports), so it is checked on every pass, not only after work.
            const bool marker = port.take_marker_flag();
            if (work || marker) deliver_all();
            if (marker) {  // lockstep: everything up to this tick is applied
                completed.store(port.last_marker(), std::memory_order_release);
                if (tc.wait == WaitPolicy::Block) bell_feed.ring();
            }
            if (q_strat.try_pop(m)) {
                work = true;
                if (r && m.pushed_ns) r->record(Stage::QueueStrategyToOms, mono_ns() - m.pushed_ns);
                switch (m.kind) {
                    case MarketMsg::Kind::Tick: {
                        if (m.accepted) last_px = m.m.last;
                        const std::size_t n = algos.size();
                        const std::size_t first_k = first_run(m.tick.seq, n);
                        for (std::size_t i = 0; i < n; ++i) {
                            const std::size_t k = (first_k + i) % n;
                            if (!pipes[k]) continue;
                            port.set_t0(m.rx_ns);
                            pipes[k]->on_decided(m.tick, m.accepted ? &m.m : nullptr, m.stale,
                                                 m.has_intent[k] ? &m.intent[k] : nullptr, m.rx_ns);
                            publish(k);
                        }
                        if (tc.lockstep) {
                            GatewayCmd c;
                            c.kind = GatewayCmd::Kind::Marker;
                            c.n = m.tick_no;
                            port.push(c);
                        }
                        break;
                    }
                    case MarketMsg::Kind::DayStart:
                        day = m.plan;
                        for (std::size_t k = 0; k < algos.size(); ++k) {
                            if (!day->skipped[k].empty()) continue;
                            slot_gen[k] = day->gen;
                            port.open_slot(k, day->gen);  // the real gateway is made on the gateway thread
                            auto q = std::make_unique<QueuedGateway>(port, k, day->gen, remote);
                            pipes[k] = std::make_unique<Pipeline>(null_strategy, day_limits(cfg, limits_hook), std::move(q));
                            pipes[k]->set_send_stages(Stage::OmsEnqueue, Stage::TickToEnqueue);
                            prepare_pipeline(*pipes[k], cfg, r, false);  // staleness comes with each tick
                            if (hook) hook(*pipes[k], day->date, k);
                            publish(k);
                        }
                        break;
                    case MarketMsg::Kind::DayEnd:
                        for (std::size_t k = 0; k < algos.size(); ++k) {
                            results[k].push_back(close_run(pipes[k].get(), day ? day->skipped[k] : std::string(),
                                                           m.plan->date, algos[k], m.plan->bench, cfg, book));
                            if (pipes[k]) {
                                pipes[k].reset();
                                port.close_slot(k);
                            }
                        }
                        day = nullptr;
                        break;
                    case MarketMsg::Kind::Stop: {
                        GatewayCmd c;
                        c.kind = GatewayCmd::Kind::Stop;
                        port.push(c);
                        late_events = port.late_events();
                        stashed = port.stashed();
                        return;
                    }
                }
            }
            if (work) continue;
            if (abort.load(std::memory_order_relaxed)) throw StageAborted();
            idle_wait(tc.wait, bell_oms, none, 100, [&] {
                return !q_strat.empty_for_consumer() || !glink.events.empty_for_consumer();
            });
        }
    }

    // ================= gateway thread =================
    void run_gateway() {
        GatewayHost host(glink, factory, remote);
        host.set_latency(recorder(kGateway));
        host.run();
    }

    // ================= start / join =================
    void start_and_join(const std::function<void()>& md_body, const std::function<void()>& feed_body) {
        if (tc.latency) {  // all sample memory up front, before any thread runs (record() never allocates)
            // Each thread gets room only for the stages it records (the md thread only stamps).
            const StageMask mask[kThreads] = {
                0,
                stage_bit(Stage::QueueMdToFeed) | stage_bit(Stage::FeedHandler),
                stage_bit(Stage::QueueFeedToStrategy) | stage_bit(Stage::Strategy),
                kSingleThreadStages | stage_bit(Stage::QueueStrategyToOms) | stage_bit(Stage::OmsEnqueue) |
                    stage_bit(Stage::TickToEnqueue) | stage_bit(Stage::QueueGatewayToOms),
                stage_bit(Stage::QueueOmsToGateway) | stage_bit(Stage::GatewaySend) | stage_bit(Stage::TickToTrade),
            };
            for (std::size_t t = 0; t < kThreads; ++t) {
                lat[t] = std::make_unique<LatencyRecorder>(tc.latency_capacity, mask[t]);
            }
        }
        const std::int64_t t0 = mono_ns();
        const auto on_error = [this] { fail_all(); };
        threads[kGateway].start(kThreadNames[kGateway], tc.cpus[kGateway], [this] { run_gateway(); }, on_error);
        threads[kOms].start(kThreadNames[kOms], tc.cpus[kOms], [this] { run_oms(); }, on_error);
        threads[kStrategy].start(kThreadNames[kStrategy], tc.cpus[kStrategy], [this] { run_strategy(); }, on_error);
        threads[kFeed].start(kThreadNames[kFeed], tc.cpus[kFeed], feed_body, on_error);
        threads[kMd].start(kThreadNames[kMd], tc.cpus[kMd], md_body, on_error);
        for (auto& t : threads) t.join();
        wall_ns = mono_ns() - t0;
        if (tc.latency) {
            merged = std::make_unique<LatencyRecorder>(tc.latency_capacity * 2);
            for (const auto& l : lat) merged->merge(*l);
        }
        // The first real error wins; StageAborted only means "stopped because another failed".
        for (const auto& t : threads) {
            if (!t.failed()) continue;
            try {
                t.rethrow();
            } catch (const StageAborted&) {
                continue;
            }
        }
        for (const auto& t : threads) t.rethrow();  // only StageAborted left (should not happen alone)
    }
};

ThreadedSession::ThreadedSession(AlgoConfig config, std::vector<Algo> algos, GatewayFactory make_gateway,
                                 bool remote_orders, ThreadingConfig threading)
    : impl_(std::make_unique<Impl>(config, std::move(algos), std::move(make_gateway), remote_orders,
                                   std::move(threading))) {}

ThreadedSession::~ThreadedSession() = default;

void ThreadedSession::set_pipeline_hook(PipelineHook hook) { impl_->hook = std::move(hook); }
void ThreadedSession::set_limits_hook(std::function<void(RiskLimits&)> hook) { impl_->limits_hook = std::move(hook); }
void ThreadedSession::set_risk_log(std::string path) { impl_->book.risk_log = std::move(path); }

void ThreadedSession::run_file(const std::vector<Tick>& ticks, std::int64_t pace_tps, bool pace_spin) {
    Impl& s = *impl_;
    s.start_and_join([&s, &ticks, pace_tps, pace_spin] { s.run_md_file(ticks, pace_tps, pace_spin); }, [&s] { s.run_feed_file(); });
}

void ThreadedSession::open_network(const NetworkFeedConfig& feed) {
    Impl& s = *impl_;
    s.net = feed;
    s.rx = std::make_unique<MdReceiver>(feed.lines, feed.gap_timeout_ns);  // sockets bound now, before data
    s.seq = std::make_unique<MdSequencer>(feed.gap_timeout_ns);
    if (feed.recovery_port != 0) s.seq->enable_recovery("127.0.0.1", feed.recovery_port);
}

bool ThreadedSession::run_network() {
    Impl& s = *impl_;
    if (!s.rx) throw std::logic_error("open_network first");
    s.start_and_join([&s] { s.run_md_network(); }, [&s] { s.run_feed_network(s.net); });
    return !s.no_data;
}

const AlgoConfig& ThreadedSession::config() const { return impl_->cfg; }
const std::vector<Algo>& ThreadedSession::algos() const { return impl_->algos; }
const std::vector<std::vector<DayResult>>& ThreadedSession::all_results() const { return impl_->results; }
std::size_t ThreadedSession::days() const { return impl_->history.size(); }
const LinkSummary& ThreadedSession::links() const { return impl_->book.links; }
const InvariantTally& ThreadedSession::invariants() const { return impl_->book.invariants; }
std::uint64_t ThreadedSession::risk_log_rows() const { return impl_->book.risk_log_rows; }
bool ThreadedSession::risk_log_failed() const { return impl_->book.risk_log_failed; }
std::uint64_t ThreadedSession::ticks() const { return impl_->tick_count; }
TimestampNs ThreadedSession::first_ts() const { return impl_->first; }
TimestampNs ThreadedSession::last_ts() const { return impl_->last; }
std::int64_t ThreadedSession::run_wall_ns() const { return impl_->wall_ns; }
const MdReceiver* ThreadedSession::receiver() const { return impl_->rx.get(); }
const MdSequencer* ThreadedSession::sequencer() const { return impl_->seq.get(); }
const LatencyRecorder* ThreadedSession::latency() const { return impl_->merged.get(); }
std::uint64_t ThreadedSession::late_events() const { return impl_->late_events; }
std::uint64_t ThreadedSession::stashed_events() const { return impl_->stashed; }

std::uint64_t ThreadedSession::view_retries() const {
    std::uint64_t n = 0;
    for (const auto& v : impl_->views) n += v.retries();
    return n;
}

std::vector<QueueReport> ThreadedSession::queues() const {
    const Impl& s = *impl_;
    const auto row = [](const char* name, const auto& q, const Doorbell& consumer) {
        QueueReport r;
        r.name = name;
        r.capacity = q.capacity();
        r.pushes = q.pushes();
        r.full_events = q.full_events();
        r.high_water = q.high_water();
        r.consumer_sleeps = consumer.sleeps();
        r.rings = consumer.rings();
        return r;
    };
    // The OMS thread sleeps on one doorbell for both of its inputs (rings 3 and 5).
    return {row("md -> feed", s.q_md, s.bell_feed), row("feed -> strategy", s.q_feed, s.bell_strat),
            row("strategy -> oms", s.q_strat, s.bell_oms), row("oms -> gateway", s.glink.commands, s.glink.gateway_bell),
            row("gateway -> oms", s.glink.events, s.bell_oms)};
}

std::vector<ThreadReport> ThreadedSession::threads() const {
    std::vector<ThreadReport> out;
    for (const StageThread& t : impl_->threads) {
        out.push_back(ThreadReport{t.name(), t.cpu(), t.pinned(), t.cpu_ns(), t.wall_ns()});
    }
    return out;
}

}  // namespace oms
