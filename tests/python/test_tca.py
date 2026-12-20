"""Unit tests for tools/tca.py (Upgrade Phase 8).   python -m unittest discover -s tests/python"""
import math
import sys
import unittest
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import tca  # noqa: E402

T0 = 1_796_874_300_000_000_000          # 2026-12-10 09:15 IST
MODELS = {"spread": {"half_spread_paise": 5, "range_pct": 0}}


def bars(closes, vols=None, t0=T0):
    out = []
    for i, c in enumerate(closes):
        o = closes[i - 1] if i else c
        out.append(dict(ts=t0 + i * tca.BAR_NS, o=o, h=max(o, c) + 10, l=min(o, c) - 10, c=c,
                        v=(vols[i] if vols else 1000)))
    return out


class Exp:
    """Stand-in for tca.Experiment: 09:30-09:40, 5-minute slices."""

    def __init__(self, qty=1000):
        self.start, self.end = 9 * 3600 + 30 * 60, 9 * 3600 + 40 * 60
        self.parent = {"qty": qty, "slice_min": 5, "side": "buy", "start": "09:30", "end": "09:40"}
        self.models = MODELS


CFG = {"fees": {"brokerage_bps": 3.0, "exchange_txn_bps": 0.297, "sebi_bps": 0.01, "stt_buy_bps": 10.0,
                "stt_sell_bps": 10.0, "stamp_buy_bps": 1.5, "gst_pct_on_brokerage_and_charges": 18.0}}


class Scenarios(unittest.TestCase):
    def setUp(self):
        rng = np.random.default_rng(1)
        c = (100_000 + np.cumsum(rng.integers(-40, 41, 375)) // 5 * 5).tolist()
        self.day = bars(c)

    def test_transforms_keep_ohlc_order_and_grid(self):
        for drift, k in ((0.015, 1.0), (-0.015, 1.0), (0.0, 1.0), (None, 2.5), (None, 0.3)):
            out = tca.transform_day(self.day, drift, k)
            tca.check_bars({"d": out})       # raises on a broken bar

    def test_detrend_sets_the_day_return(self):
        for drift in (0.015, -0.015, 0.0):
            out = tca.transform_day(self.day, drift)
            ret = out[-1]["c"] / out[0]["o"] - 1
            dev_before = math.log(self.day[-1]["c"]) - (math.log(self.day[0]["o"]) +
                                                       math.log(self.day[-1]["c"] / self.day[0]["o"]) * 374.5 / 375)
            self.assertAlmostEqual(ret, drift + dev_before, delta=0.002)

    def test_vol_mult_scales_deviation_from_trend(self):
        a = tca.transform_day(self.day, None, 1.0)
        b = tca.transform_day(self.day, None, 2.0)
        ra = np.std(np.diff(np.log([x["c"] for x in a])))
        rb = np.std(np.diff(np.log([x["c"] for x in b])))
        self.assertAlmostEqual(rb / ra, 2.0, delta=0.1)
        self.assertEqual([x["v"] for x in a], [x["v"] for x in self.day])   # volume untouched

    def test_scenarios_are_seeded(self):
        real = {"2026-12-10": self.day, "2026-12-11": bars([x["c"] for x in self.day], t0=T0 + 86_400 * 10**9)}
        spec = {"spikes_per_day": 3, "spike_bars": 10, "spike_mult": 8}
        a = tca.make_scenario("volume_spikes", spec, real, 7, 9 * 3600 + 1800, 15 * 3600)
        b = tca.make_scenario("volume_spikes", spec, real, 7, 9 * 3600 + 1800, 15 * 3600)
        c = tca.make_scenario("volume_spikes", spec, real, 8, 9 * 3600 + 1800, 15 * 3600)
        self.assertEqual(a, b)
        self.assertNotEqual(a, c)
        spiked = sum(1 for x, y in zip(a["2026-12-10"], self.day) if x["v"] > y["v"])
        self.assertGreaterEqual(spiked, 10)      # 3 windows of 10 bars; they may overlap
        self.assertLessEqual(spiked, 30)

    def test_bootstrap_days_are_valid_and_far_future(self):
        real = {"2026-12-10": self.day, "2026-12-11": bars([x["c"] for x in self.day], t0=T0 + 86_400 * 10**9)}
        out = tca.bootstrap_days(real, 6, np.random.default_rng(3))
        tca.check_bars(out)
        self.assertEqual(len(out), 6)
        self.assertTrue(all(d >= "2031-01-06" for d in out))
        self.assertTrue(all(tca.sec_of_day(b[0]["ts"]) == 9 * 3600 + 15 * 60 for b in out.values()))
        for d in out:   # weekdays only
            self.assertLess(tca.dt.date.fromisoformat(d).weekday(), 5)


class Metrics(unittest.TestCase):
    def day(self, closes, vols=None):
        # 15 bars from 09:15; ticks at bar close -> window 09:30-09:40 = bars 14..23
        return tca.Day(bars(closes, vols), MODELS, 9 * 3600 + 1800, 9 * 3600 + 2400)

    def test_benchmarks(self):
        d = self.day([100_000] * 14 + [100_000 + 10 * i for i in range(12)])
        self.assertEqual(d.arrival, 100_000)
        self.assertEqual(d.vol, 10 * 1000)
        self.assertEqual(d.last, 100_090)
        self.assertEqual(d.vwap, sum(100_000 + 10 * i for i in range(10)) // 10 + 0)

    def test_shortfall_charges_unfilled_shares(self):
        d = self.day([100_000] * 14 + [100_000 + 100 * i for i in range(12)])   # rises 0.9% in the window
        fills = [(d.win[0][0], 1, 500, 100_005)]                               # half filled at arrival+5p
        r = tca.tca_day("iceberg", d, fills, [], None, Exp(), CFG, None)
        self.assertAlmostEqual(r["is_exec"], 500 * 5 * 1e4 / (1000 * 100_000))
        self.assertAlmostEqual(r["is_opp"], 500 * 900 * 1e4 / (1000 * 100_000))
        self.assertAlmostEqual(r["is_total"], r["is_exec"] + r["is_opp"])
        self.assertAlmostEqual(r["completion"], 50.0)
        # doing nothing is not free in a rising market
        none = tca.tca_day("iceberg", d, [], [], None, Exp(), CFG, None)
        self.assertAlmostEqual(none["is_total"], 90.0)
        self.assertTrue(math.isnan(none["vs_vwap"]))

    def test_spread_decomposition(self):
        d = self.day([100_000] * 26)
        ts = d.win[3][0]
        orders = [{"order_id": "1", "created_ts_ns": str(ts), "status": "FILLED", "qty": "100"},
                  {"order_id": "2", "created_ts_ns": str(ts), "status": "FILLED", "qty": "100"}]
        r = tca.tca_day("twap", d, [(ts, 1, 100, 100_005), (ts, 2, 100, 100_015)], orders, None, Exp(), CFG, None)
        self.assertAlmostEqual(r["spread_cost"], (100 * 5 + 100 * 5) * 1e4 / (200 * 100_000))
        self.assertAlmostEqual(r["depth_impact_cost"], 100 * 10 * 1e4 / (200 * 100_000))
        self.assertEqual(r["maker_pct"], 0.0)
        # passive: rested at the decision bid, filled 3 bars later (that tick's mid is irrelevant)
        p = tca.tca_day("passive", d, [(d.win[6][0], 1, 100, 99_995)], orders[:1], None, Exp(), CFG, None)
        self.assertAlmostEqual(p["spread_cost"], -5 * 1e4 / 100_000)
        self.assertAlmostEqual(p["depth_impact_cost"], 0.0)
        self.assertEqual(p["maker_pct"], 100.0)

    def test_fees(self):
        f = tca.fees_paise(10_000, "buy", CFG["fees"])
        self.assertAlmostEqual(f, 3 + 0.297 + 0.01 + 10 + 1.5 + 0.18 * 3.307)
        self.assertAlmostEqual(tca.fees_paise(10_000, "sell", CFG["fees"]), f - 1.5)

    def test_walk_forward_uses_only_earlier_days(self):
        e = Exp(1000)
        h1 = self.day([100_000] * 26, [1000] * 19 + [3000] * 7)
        h2 = self.day([100_000] * 26, [1000] * 26)
        s = tca.walk_forward_schedule("vwap", [h1, h2], e)
        self.assertEqual(tca.bucket_volumes(h1, e.start, e.end, 300), [5000, 15000])
        self.assertEqual(s, [(e.start, 333), (e.start + 300, 1000)])      # weights 10,000 : 20,000
        self.assertIsNone(tca.walk_forward_schedule("vwap", [], e))
        self.assertEqual(tca.walk_forward_schedule("twap", [], e), [(e.start, 500), (e.start + 300, 1000)])
        self.assertEqual(tca.walk_forward_pov_rate([h1, h2], 1000), math.ceil(1000 * 1e4 / (15_000 + 1000)))
        self.assertIsNone(tca.walk_forward_pov_rate([], 1000))

    def test_schedule_floors_and_ends_exact(self):
        s = tca.schedule(1000, 0, 300, [1, 1, 1])
        self.assertEqual([c for _, c in s], [333, 666, 1000])


class Statistics(unittest.TestCase):
    def test_sign_flip_exact(self):
        rng = np.random.default_rng(0)
        self.assertAlmostEqual(tca.sign_flip_p([1, 2, 3, 4, 5, 6], rng), 2 / 64)   # all one sign
        self.assertAlmostEqual(tca.sign_flip_p([0, 0, 0], rng), 1.0)
        p = tca.sign_flip_p([1, -1, 2, -2], rng)
        self.assertGreater(p, 0.5)

    def test_sign_flip_monte_carlo_agrees(self):
        rng = np.random.default_rng(0)
        d = np.random.default_rng(5).normal(0.5, 1, 20)
        mc = tca.sign_flip_p(d, rng, mc=100_000)
        g = np.random.default_rng(9)
        ref = np.mean([abs((g.choice((1, -1), 20) * d).mean()) >= abs(d.mean()) - 1e-12 for _ in range(20_000)])
        self.assertAlmostEqual(mc, ref, delta=0.02)

    def test_holm(self):
        self.assertEqual(tca.holm([0.01, 0.04, 0.03]), [0.03, 0.06, 0.06])
        self.assertEqual(tca.holm([0.5, 0.9]), [1.0, 1.0])

    def test_bootstrap_ci_covers_mean(self):
        rng = np.random.default_rng(1)
        x = np.random.default_rng(2).normal(3, 1, 30)
        lo, hi = tca.bootstrap_ci(x, rng)
        self.assertLess(lo, x.mean())
        self.assertGreater(hi, x.mean())
        self.assertTrue(all(math.isnan(v) for v in tca.bootstrap_ci([1.0], rng)))


if __name__ == "__main__":
    unittest.main()
