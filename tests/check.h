#pragma once

// Tiny test helpers: no framework. Each test file is its own executable that
// calls its test functions from main() and returns check_summary("name").

#include <cstdio>
#include <exception>

inline int g_failures = 0;

#define CHECK(cond)                                                                       \
    do {                                                                                  \
        if (!(cond)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                                 \
        }                                                                                 \
    } while (0)

#define CHECK_THROWS(expr)                                                                \
    do {                                                                                  \
        bool threw_ = false;                                                              \
        try {                                                                             \
            (void)(expr);                                                                 \
        } catch (const std::exception&) {                                                 \
            threw_ = true;                                                                \
        }                                                                                 \
        if (!threw_) {                                                                    \
            std::fprintf(stderr, "%s:%d: expected throw: %s\n", __FILE__, __LINE__, #expr); \
            ++g_failures;                                                                 \
        }                                                                                 \
    } while (0)

inline int check_summary(const char* suite) {
    if (g_failures == 0) {
        std::printf("%s: all tests passed\n", suite);
        return 0;
    }
    std::fprintf(stderr, "%s: %d check(s) failed\n", suite, g_failures);
    return 1;
}
