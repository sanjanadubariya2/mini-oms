#pragma once

// Deterministic integer random numbers (upgrade Phase 6).
//
// std::uniform_int_distribution and friends are allowed to differ between standard libraries
// (bug B7 noted this for the packet-loss generator), so reproducible workloads use their own
// generator: SplitMix64 (Steele, Lea, Flood 2014). Same seed -> same numbers on every platform.

#include <cstdint>

namespace oms {

// 128-bit unsigned, for exact (a * b) >> 64 and a * b / c. A GCC/Clang extension; __extension__
// keeps -Wpedantic quiet about it.
__extension__ typedef unsigned __int128 u128;

// One SplitMix64 output for input x: a strong 64-bit mix, usable as a hash.
inline std::uint64_t mix64(std::uint64_t x) noexcept {
    x += 0x9E37'79B9'7F4A'7C15ull;
    x = (x ^ (x >> 30)) * 0xBF58'476D'1CE4'E5B9ull;
    x = (x ^ (x >> 27)) * 0x94D0'49BB'1331'11EBull;
    return x ^ (x >> 31);
}

class SplitMix64 {
public:
    explicit SplitMix64(std::uint64_t seed) noexcept : state_(seed) {}
    std::uint64_t next() noexcept {
        state_ += 0x9E37'79B9'7F4A'7C15ull;
        std::uint64_t z = state_;
        z = (z ^ (z >> 30)) * 0xBF58'476D'1CE4'E5B9ull;
        z = (z ^ (z >> 27)) * 0x94D0'49BB'1331'11EBull;
        return z ^ (z >> 31);
    }
    // Uniform in [0, n), n > 0. Lemire's multiply-shift: no modulo bias worth measuring for
    // n << 2^64, and no division.
    std::uint64_t below(std::uint64_t n) noexcept {
        return static_cast<std::uint64_t>((static_cast<u128>(next()) * n) >> 64);
    }
    // True with probability ppm / 1,000,000.
    bool chance_ppm(std::uint32_t ppm) noexcept { return below(1'000'000) < ppm; }

private:
    std::uint64_t state_;
};

}  // namespace oms
