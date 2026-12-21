#!/usr/bin/env python3
"""Final phase: reconcile one two-process run across the process boundary.

The trading side and the exchange count independently. This compares the exchange's own
totals (orders it accepted, fills it executed, participant shares traded) with the OMS state
rebuilt from every order journal the trading side wrote, and checks the trading side's own
day-end invariant report.

    python3 tools/check_two_process.py --exchange ex.txt --trading-err err.txt --replays rep.txt
        [--status N] [--allow-uncertain]

Checks (exit 1 if any fails, every result printed):
  * the trading side exited with --status (default 0) and printed "invariants: ok";
  * every rebuilt journal: "invariants hold", 0 anomalies, 0 still open;
  * orders: the exchange accepted no more orders than the OMS sent (a resend after a reconnect
    is deduplicated by client order id, never accepted twice), and with sessions it is equal;
  * fills: the OMS counted no more fills, and no more shares, than the exchange executed (an
    execution counted twice would make it larger). Equal unless --allow-uncertain, when the gap
    must be covered by orders the OMS still marks UNCERTAIN (the anonymous protocol has no
    reconciliation: what it could not learn it reports, it does not guess).
Stdlib only, so it runs in a bare WSL / Linux Python.
"""
import argparse
import re
import sys


def num(pattern, text, what):
    m = re.search(pattern, text)
    if not m:
        raise SystemExit(f"check_two_process: cannot find {what} in the output")
    return int(m.group(1))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--exchange", required=True)
    ap.add_argument("--trading-err", required=True)
    ap.add_argument("--replays", required=True)
    ap.add_argument("--status", type=int, default=0, help="exit status the trading side returned")
    ap.add_argument("--allow-uncertain", action="store_true")
    a = ap.parse_args()

    ex = open(a.exchange, encoding="utf-8", errors="replace").read()
    err = open(a.trading_err, encoding="utf-8", errors="replace").read()
    reps = [l for l in open(a.replays, encoding="utf-8", errors="replace") if "rebuilt OMS" in l]

    x_orders = num(r"order entry\s+sessions \d+\s+orders (\d+)", ex, "exchange orders")
    x_fills = num(r"order entry\s+sessions \d+\s+orders \d+\s+fills (\d+)", ex, "exchange fills")
    m = re.search(r"participant shares (\d+)", ex)
    x_shares = int(m.group(1)) if m else None
    dup = re.search(r"duplicate ids (\d+)", ex)

    rx = re.compile(r"orders (\d+)\s+fills (\d+)\s+bought (-?\d+)\s+sold (-?\d+)\s+open (\d+)\s+uncertain (\d+)"
                    r"\s+anomalies (\d+)\s+invariants (\w+)")
    o_orders = o_fills = o_shares = uncertain = 0
    bad = []
    for i, line in enumerate(reps):
        r = rx.search(line)
        if not r:
            bad.append(f"journal {i}: unreadable replay line")
            continue
        orders, fills, bought, sold, opn, unc, anom, inv = r.groups()
        o_orders += int(orders)
        o_fills += int(fills)
        o_shares += int(bought) + int(sold)
        uncertain += int(unc)
        if inv != "hold":
            bad.append(f"journal {i}: invariants {inv}")
        if int(anom):
            bad.append(f"journal {i}: {anom} anomalies")
        if int(opn) and not a.allow_uncertain:
            bad.append(f"journal {i}: {opn} orders still open")

    results = []

    def check(ok, text):
        results.append(ok)
        print(("ok    " if ok else "FAIL  ") + text)

    check(a.status == 0, f"trading side exit status {a.status}")
    check("invariants: ok" in err and "INVARIANTS BROKEN" not in err, "trading side day-end invariants ok")
    check(len(reps) > 0 and not bad, f"{len(reps)} journals rebuilt, invariants hold" + ("; " + "; ".join(bad) if bad else ""))
    if a.allow_uncertain:
        check(x_orders <= o_orders, f"exchange accepted {x_orders} orders <= {o_orders} sent by the OMS")
    else:
        check(x_orders == o_orders, f"exchange accepted {x_orders} orders == {o_orders} in the journals")
    if dup:
        print(f"info  exchange refused {dup.group(1)} duplicate client order id(s)")
    if a.allow_uncertain:
        check(o_fills <= x_fills, f"OMS counted {o_fills} fills <= {x_fills} executed by the exchange")
        check(o_fills == x_fills or uncertain > 0,
              f"fills the OMS did not hear about ({x_fills - o_fills}) are covered by {uncertain} UNCERTAIN order(s)")
    else:
        check(o_fills == x_fills, f"OMS fills {o_fills} == exchange fills {x_fills}")
    if x_shares is not None:
        if a.allow_uncertain:
            check(o_shares <= x_shares, f"OMS shares {o_shares} <= exchange participant shares {x_shares}")
        else:
            check(o_shares == x_shares, f"OMS shares {o_shares} == exchange participant shares {x_shares}")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
