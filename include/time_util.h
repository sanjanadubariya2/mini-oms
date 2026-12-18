#pragma once

// Time helpers. NSE trades on IST (UTC+05:30, no daylight saving), so
// "time of day" always means IST seconds since midnight. Pure arithmetic: no
// time zone database, no gmtime_r, works the same on every platform.

#include "types.h"

#include <cstdint>
#include <cstdio>
#include <stdexcept>
#include <string>
#include <string_view>

namespace oms {

constexpr std::int64_t kNsPerSec     = 1'000'000'000;
constexpr std::int64_t kSecPerDay    = 86'400;
constexpr std::int64_t kIstOffsetSec = 5 * 3600 + 30 * 60;

// Seconds since IST midnight, 0..86399.
inline std::int32_t ist_seconds_of_day(TimestampNs ts) {
    return static_cast<std::int32_t>((ts / kNsPerSec + kIstOffsetSec) % kSecPerDay);
}

// IST calendar date as yyyymmdd, e.g. 20261210.
// Days-since-epoch -> civil date, from Howard Hinnant's date algorithms.
inline std::int32_t ist_date(TimestampNs ts) {
    const std::int64_t z = (ts / kNsPerSec + kIstOffsetSec) / kSecPerDay + 719'468;
    const std::int64_t era = (z >= 0 ? z : z - 146'096) / 146'097;
    const std::int64_t doe = z - era * 146'097;
    const std::int64_t yoe = (doe - doe / 1'460 + doe / 36'524 - doe / 146'096) / 365;
    const std::int64_t doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    const std::int64_t mp = (5 * doy + 2) / 153;
    const std::int64_t d = doy - (153 * mp + 2) / 5 + 1;
    const std::int64_t m = mp < 10 ? mp + 3 : mp - 9;
    const std::int64_t y = yoe + era * 400 + (m <= 2 ? 1 : 0);
    return static_cast<std::int32_t>(y * 10'000 + m * 100 + d);
}

// 20261210 -> "2026-12-10"
inline std::string format_date(std::int32_t yyyymmdd) {
    char buf[32];
    std::snprintf(buf, sizeof buf, "%04d-%02d-%02d", yyyymmdd / 10'000, yyyymmdd / 100 % 100, yyyymmdd % 100);
    return buf;
}

// 34200 -> "09:30"
inline std::string format_hhmm(std::int32_t sec_of_day) {
    char buf[32];
    std::snprintf(buf, sizeof buf, "%02d:%02d", sec_of_day / 3600, sec_of_day / 60 % 60);
    return buf;
}

// "2026-12-10 09:15 IST"
inline std::string format_ist(TimestampNs ts) {
    return format_date(ist_date(ts)) + " " + format_hhmm(ist_seconds_of_day(ts)) + " IST";
}

// "09:30" -> 34200. Throws std::invalid_argument.
inline std::int32_t parse_hhmm(std::string_view s) {
    const auto digit = [&](std::size_t i) {
        if (s[i] < '0' || s[i] > '9') throw std::invalid_argument("bad time (want HH:MM): '" + std::string(s) + "'");
        return s[i] - '0';
    };
    if (s.size() != 5 || s[2] != ':') throw std::invalid_argument("bad time (want HH:MM): '" + std::string(s) + "'");
    const int h = digit(0) * 10 + digit(1);
    const int m = digit(3) * 10 + digit(4);
    if (h > 23 || m > 59) throw std::invalid_argument("bad time (want HH:MM): '" + std::string(s) + "'");
    return h * 3600 + m * 60;
}

}  // namespace oms
