// Real sockets on 127.0.0.1: MdPublisher -> UDP -> MdReceiver.
// Everything is sent before the receiver starts reading; the kernel buffers it.

#include "check.h"
#include "md_publisher.h"
#include "md_receiver.h"

#include <vector>

namespace {

using namespace oms;

constexpr SeqNum kTicks = 200;  // small enough to sit in the default socket buffers

Tick tick(SeqNum seq) { return Tick{seq, static_cast<TimestampNs>(seq), 99, 101, 100, 1}; }

struct Result {
    std::vector<SeqNum> seqs;
    bool in_order = true;
};

Result receive(MdReceiver& rx, int idle_ms = 2'000) {
    Result r;
    const bool got = rx.run(
        [&](const Tick& t, std::int64_t rx_ns) {
            if (!r.seqs.empty() && t.seq <= r.seqs.back()) r.in_order = false;
            if (rx_ns <= 0) r.in_order = false;  // every tick carries a receive time
            r.seqs.push_back(SeqNum{t.seq});  // a copy: Tick is packed
        },
        2'000, idle_ms);
    CHECK(got);
    return r;
}

void publish_all(MdPublisher& pub, bool send_end = true) {
    for (SeqNum s = 1; s <= kTicks; ++s) pub.publish(tick(s));
    if (send_end) pub.end_session(kTicks);
}

void test_single_line() {
    MdReceiver rx({0});
    MdPublisher pub({{"A", "127.0.0.1", rx.ports()[0], 0.0, ""}}, 1);
    publish_all(pub);

    const Result r = receive(rx);
    CHECK(r.seqs.size() == kTicks && r.in_order);
    CHECK(rx.got_end_of_session());
    CHECK(rx.arbiter().lost() == 0 && rx.bad_packets() == 0);
}

void test_line_b_covers_losses_on_line_a() {
    MdReceiver rx({0, 0});
    const auto ports = rx.ports();
    MdPublisher pub({{"A", "127.0.0.1", ports[0], 0.3, ""}, {"B", "127.0.0.1", ports[1], 0.0, ""}}, 7);
    publish_all(pub);
    CHECK(pub.stats(0).dropped > 0);

    const Result r = receive(rx);
    CHECK(r.seqs.size() == kTicks && r.in_order);  // nothing lost overall
    CHECK(rx.arbiter().lost() == 0);
    CHECK(rx.arbiter().duplicates() == pub.stats(0).sent);  // every A copy was also on B
}

void test_loss_on_both_lines_is_counted() {
    MdReceiver rx({0, 0});
    const auto ports = rx.ports();
    MdPublisher pub({{"A", "127.0.0.1", ports[0], 0.5, ""}, {"B", "127.0.0.1", ports[1], 0.5, ""}}, 3);
    publish_all(pub);

    const Result r = receive(rx);
    CHECK(r.in_order);
    CHECK(rx.arbiter().lost() > 0);
    CHECK(r.seqs.size() + rx.arbiter().lost() == kTicks);  // every seq: delivered or counted lost
}

void test_idle_timeout_when_end_of_session_is_lost() {
    MdReceiver rx({0});
    MdPublisher pub({{"A", "127.0.0.1", rx.ports()[0], 0.0, ""}}, 1);
    publish_all(pub, /*send_end=*/false);

    const Result r = receive(rx, /*idle_ms=*/100);
    CHECK(r.seqs.size() == kTicks);
    CHECK(!rx.got_end_of_session());
}

void test_garbage_is_counted_not_delivered() {
    MdReceiver rx({0});
    UdpSocket junk = UdpSocket::sender("127.0.0.1", rx.ports()[0]);
    const char hello[] = "not a market data packet";
    junk.send(hello, sizeof hello);
    MdPublisher pub({{"A", "127.0.0.1", rx.ports()[0], 0.0, ""}}, 1);
    publish_all(pub);

    const Result r = receive(rx);
    CHECK(r.seqs.size() == kTicks);
    CHECK(rx.bad_packets() == 1);
}

void test_no_data_returns_false() {
    MdReceiver rx({0});
    CHECK(!rx.run([](const Tick&, std::int64_t) {}, 50));
}

// Another socket shares the receive loop: when it is readable, on_ready runs,
// before the ticks of the same wake-up are delivered.
void test_poll_hook_shares_the_loop() {
    MdReceiver rx({0});
    UdpSocket other = UdpSocket::receiver(0);
    UdpSocket poke = UdpSocket::sender("127.0.0.1", other.local_port());

    MdPublisher pub({{"A", "127.0.0.1", rx.ports()[0], 0.0, ""}}, 1);
    const char ping = 'x';
    poke.send(&ping, 1);
    publish_all(pub);

    int ready_calls = 0;
    std::size_t ticks_before_first_ready = 0;
    std::size_t ticks = 0;
    const PollHook hook{[&](std::vector<int>& fds) { fds.push_back(other.fd()); },
                        [&] {
                            if (ready_calls++ == 0) ticks_before_first_ready = ticks;
                            char b[8];
                            while (other.try_recv(b, sizeof b) >= 0) {}
                        }};
    CHECK(rx.run([&](const Tick&, std::int64_t) { ++ticks; }, 2'000, 2'000, &hook));
    CHECK(ready_calls == 1);
    CHECK(ticks_before_first_ready == 0);
    CHECK(ticks == kTicks);
}

}  // namespace

int main() {
    test_single_line();
    test_line_b_covers_losses_on_line_a();
    test_loss_on_both_lines_is_counted();
    test_idle_timeout_when_end_of_session_is_lost();
    test_garbage_is_counted_not_delivered();
    test_no_data_returns_false();
    test_poll_hook_shares_the_loop();
    return check_summary("udp");
}
