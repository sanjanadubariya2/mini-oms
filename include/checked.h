#pragma once

// Overflow-checked int64 arithmetic for money and quantities.
//
// Signed overflow is undefined behaviour in C++: the compiler may assume it never
// happens and optimise accordingly, so "check the result afterwards" does not work.
// GCC and Clang provide __builtin_*_overflow, which compiles to the add/multiply
// plus a test of the CPU's overflow flag: nearly free, and exact.

#include <cstdint>

namespace oms {

// a * b into out; false (out unspecified) if it does not fit in int64.
inline bool checked_mul(std::int64_t a, std::int64_t b, std::int64_t& out) {
    return !__builtin_mul_overflow(a, b, &out);
}

// a + b into out; false (out unspecified) if it does not fit in int64.
inline bool checked_add(std::int64_t a, std::int64_t b, std::int64_t& out) {
    return !__builtin_add_overflow(a, b, &out);
}

}  // namespace oms
