cmake_minimum_required(VERSION 3.16)
project(mini_oms LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)  # lets VS Code / clangd find headers

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "Build type" FORCE)  # -O2 -g
endif()

# Core library: every box of the pipeline.
add_library(oms_core
  src/csv_loader.cpp
  src/feed_handler.cpp
  src/strategy.cpp
  src/risk.cpp
  src/execution.cpp
  src/oms.cpp
  src/exchange_sim.cpp
  src/pipeline.cpp
  src/analytics.cpp
)
target_include_directories(oms_core PUBLIC include)
target_compile_options(oms_core PUBLIC -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wno-sign-conversion)

add_executable(mini_oms src/main.cpp)
target_link_libraries(mini_oms PRIVATE oms_core)

# One executable per test file: tests/test_<name>.cpp
enable_testing()
foreach(name csv_loader feed_handler risk oms exchange_sim strategy analytics pipeline)
  add_executable(test_${name} tests/test_${name}.cpp)
  target_link_libraries(test_${name} PRIVATE oms_core)
  add_test(NAME ${name} COMMAND test_${name})
endforeach()
