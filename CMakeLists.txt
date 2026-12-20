cmake_minimum_required(VERSION 3.16)
project(mini_oms LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)  # lets VS Code / clangd find headers

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "Build type" FORCE)  # -O2 -g
endif()

# Core library: every box of the pipeline, plus networking.
add_library(oms_core
  src/csv_loader.cpp
  src/feed_handler.cpp
  src/strategy.cpp
  src/exec_algos.cpp
  src/risk.cpp
  src/threading.cpp
  src/thread_gateway.cpp
  src/threaded_session.cpp
  src/execution.cpp
  src/oms.cpp
  src/exchange_sim.cpp
  src/pipeline.cpp
  src/analytics.cpp
  src/session.cpp
  src/udp.cpp
  src/feed_arbiter.cpp
  src/md_publisher.cpp
  src/md_receiver.cpp
  src/order_protocol.cpp
  src/tcp.cpp
  src/tcp_gateway.cpp
  src/order_server.cpp
  src/latency.cpp
  src/order_book.cpp
  src/matching_engine.cpp
  src/journal.cpp
  src/md_recovery.cpp
  src/instrument.cpp
  src/multi_md.cpp
  src/synthetic_md.cpp
  src/account_risk.cpp
  src/desk.cpp
)
target_include_directories(oms_core PUBLIC include)
target_compile_options(oms_core PUBLIC -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wno-sign-conversion)
# std::thread (ConcurrentRiskEngine tests and benchmarks, Phase 4)
find_package(Threads REQUIRED)
target_link_libraries(oms_core PUBLIC Threads::Threads)
# -DOMS_TSAN=ON: build everything with ThreadSanitizer (data-race checking of the threaded tests)
option(OMS_TSAN "Build with ThreadSanitizer" OFF)
if(OMS_TSAN)
  # -Wno-tsan: GCC's TSAN does not model std::atomic_thread_fence and says so once per use.
  # The two fenced places (SeqLock, Doorbell) guard only atomic words, so there is no plain
  # memory TSAN could misjudge; their logic is checked by their own tests (see BASELINE/phase5).
  target_compile_options(oms_core PUBLIC -fsanitize=thread -Wno-tsan)
  target_link_options(oms_core PUBLIC -fsanitize=thread)
endif()
# -DOMS_ASAN=ON (upgrade Phase 9): AddressSanitizer + UndefinedBehaviorSanitizer correctness build,
# run by tools/asan_tests.sh. Never used for performance numbers.
option(OMS_ASAN "Build with AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
if(OMS_ASAN)
  if(OMS_TSAN)
    message(FATAL_ERROR "OMS_ASAN and OMS_TSAN cannot be combined")
  endif()
  target_compile_options(oms_core PUBLIC -fsanitize=address,undefined -fno-sanitize-recover=undefined -fno-omit-frame-pointer)
  target_link_options(oms_core PUBLIC -fsanitize=address,undefined)
endif()

# Trading side: feed handler, strategy, risk, execution, OMS.
add_executable(mini_oms src/main.cpp)
target_link_libraries(mini_oms PRIVATE oms_core)

# Exchange side: publishes market data (Phase 4), accepts orders (Phase 5).
add_executable(exchange src/exchange_main.cpp)
target_link_libraries(exchange PRIVATE oms_core)

# Multi-instrument, multi-client desk (upgrade Phase 6)
add_executable(desk src/desk_main.cpp)
target_link_libraries(desk PRIVATE oms_core)

# One executable per test file: tests/test_<name>.cpp
enable_testing()
foreach(name csv_loader feed_handler risk oms exchange_sim strategy analytics pipeline session md_feed udp order_protocol tcp latency hot_path order_book matching_engine order_lifecycle session_recovery journal md_recovery spsc_ring threaded instrument multi_md account_risk desk exec_algos tca_models)
  add_executable(test_${name} tests/test_${name}.cpp)
  target_link_libraries(test_${name} PRIVATE oms_core)
  add_test(NAME ${name} COMMAND test_${name})
endforeach()

# Micro-benchmarks (not tests): ./build/bench_book
add_executable(bench_book bench/bench_book.cpp)
target_link_libraries(bench_book PRIVATE oms_core)
add_executable(bench_recovery bench/bench_recovery.cpp)
target_link_libraries(bench_recovery PRIVATE oms_core)
add_executable(bench_risk bench/bench_risk.cpp)
target_link_libraries(bench_risk PRIVATE oms_core)
add_executable(bench_spsc bench/bench_spsc.cpp)
target_link_libraries(bench_spsc PRIVATE oms_core)
add_executable(bench_hotpath bench/bench_hotpath.cpp)  # Phase 9: refresh, codecs, feed, strategy, OMS
target_link_libraries(bench_hotpath PRIVATE oms_core)
