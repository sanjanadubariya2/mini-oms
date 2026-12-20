#pragma once

// Reproducible multi-instrument workloads (upgrade Phase 6).
//
// GENUINE vs SYNTHETIC. The only real market data in this project is one stock's minute bars
// (data/RELIANCE_1m.csv, Yahoo Finance). A workload can include one real day of it as
// instrument 1, origin = Historical. Every other instrument is SYNTHETIC: a random walk on the
// tick grid with made-up spreads and volumes, generated here from a seed. Synthetic data is for
// stress and scaling tests only; nothing measured on it says anything about real markets.
//
// Rates are deliberately uneven: with skew = 1 the k-th synthetic instrument receives updates
// at a rate proportional to 1/k (Zipf, s = 1), so a 500-instrument universe has a few hot names
// and a long tail of sparse ones, as real markets do. skew = 0 gives every instrument the same rate.
//
// Same config -> byte-identical workload (own SplitMix64 generator, integer arithmetic only).

#include "instrument.h"
#include "multi_md.h"
#include "types.h"

#include <cstdint>
#include <string>
#include <vector>

namespace oms {

struct UniverseConfig {
    std::size_t   synthetic_symbols = 10;
    std::uint64_t seed              = 1;
    std::size_t   messages          = 100'000;  // synthetic updates in total, over all synthetic instruments
    int           skew              = 1;        // 0 = uniform rates, 1 = Zipf (rate of rank k ~ 1/k)
    Price         tick_size         = 5;        // paise, for the synthetic instruments
    std::vector<Tick> historical;               // optional: one real trading day (instrument 1)
    std::string   historical_symbol = "RELIANCE";
    std::int32_t  date              = 20261215; // trading day when there is no historical day
    std::int32_t  start_sec         = 9 * 3600 + 15 * 60;   // 09:15 IST
    std::int32_t  end_sec           = 15 * 3600 + 30 * 60;  // 15:30 IST
};

struct Workload {
    InstrumentMaster           master;
    std::vector<SymTick>       stream;   // time order; channel_seq = 1..size(); tick.seq per instrument from 1
    std::vector<std::uint64_t> offered;  // offered[id - 1]: updates carried for that instrument
    std::size_t historical_updates = 0;
    std::size_t synthetic_updates  = 0;
};

Workload make_workload(const UniverseConfig& config);

// UTC nanoseconds of IST `sec_of_day` on IST date yyyymmdd.
TimestampNs ist_to_utc_ns(std::int32_t yyyymmdd, std::int32_t sec_of_day);

// The first trading day in `ticks` with at least `min_ticks` ticks (split by IST date); empty if none.
std::vector<Tick> first_full_day(const std::vector<Tick>& ticks, std::size_t min_ticks = 300);

}  // namespace oms
