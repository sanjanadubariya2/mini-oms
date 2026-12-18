#pragma once

// Command-line value parsing shared by mini_oms and exchange.

#include <cstdint>
#include <exception>
#include <stdexcept>
#include <string>

namespace oms::cli {

// Whole string must be an integer in [lo, hi].
inline long long integer(const std::string& s, const std::string& what, long long lo, long long hi) {
    std::size_t used = 0;
    long long v = 0;
    try {
        v = std::stoll(s, &used);
    } catch (const std::exception&) {
        used = 0;
    }
    if (used == 0 || used != s.size() || v < lo || v > hi) {
        throw std::invalid_argument(what + " needs an integer from " + std::to_string(lo) + " to " +
                                    std::to_string(hi) + ", got '" + s + "'");
    }
    return v;
}

inline long long positive(const std::string& s, const std::string& what) {
    return integer(s, what, 1, 1'000'000'000'000LL);
}

inline std::uint16_t port(const std::string& s, const std::string& what, bool allow_zero = false) {
    return static_cast<std::uint16_t>(integer(s, what, allow_zero ? 0 : 1, 65'535));
}

inline double probability(const std::string& s, const std::string& what) {
    std::size_t used = 0;
    double v = -1;
    try {
        v = std::stod(s, &used);
    } catch (const std::exception&) {
        used = 0;
    }
    if (used == 0 || used != s.size() || !(v >= 0.0 && v <= 1.0)) {
        throw std::invalid_argument(what + " needs a probability from 0 to 1, got '" + s + "'");
    }
    return v;
}

}  // namespace oms::cli
