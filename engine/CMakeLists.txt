cmake_minimum_required(VERSION 3.24)

project(vortex_engine LANGUAGES CXX)

find_package(Threads REQUIRED)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Targets, from the bottom up (ADR 0019):
#
#   vortex_core     header-only: core/, matching/, service/. No outside libraries.
#   vortex_kafka    the Kafka service threads (kafka/) and format conversion (codec/).
#                   librdkafka, simdjson, yaml-cpp.
#   vortex_engine   the program: main.cpp + vortex_kafka
#   latency_bench   benchmark: vortex_core only
#   engine_tests    golden replay + SPSC tests: vortex_core only
#
# The benchmark and tests never link Kafka code, so the matching engine is built and
# tested without any of the Kafka libraries.

# ---- build options ----
# VORTEX_SANITIZE: "address,undefined" or "thread" (separate build dirs, see Makefile)
set(VORTEX_SANITIZE "" CACHE STRING "Sanitizers to enable, e.g. address,undefined or thread")
option(VORTEX_WERROR "Treat warnings as errors" ON)

# ---- vortex_core: matching engine and ExchangeCore (header-only) ----
add_library(vortex_core INTERFACE)

target_include_directories(vortex_core INTERFACE "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_compile_features(vortex_core INTERFACE cxx_std_20)

# flags on vortex_core reach every target that links it, directly or through vortex_kafka
target_compile_options(vortex_core INTERFACE -Wall -Wextra -Wpedantic -fno-exceptions)

if(VORTEX_WERROR)
    target_compile_options(vortex_core INTERFACE -Werror)
endif()

if(VORTEX_SANITIZE)
    # -fno-sanitize-recover: any finding fails the test instead of just printing
    target_compile_options(vortex_core INTERFACE
        -fsanitize=${VORTEX_SANITIZE} -fno-sanitize-recover=all -fno-omit-frame-pointer)
    target_link_options(vortex_core INTERFACE -fsanitize=${VORTEX_SANITIZE})
endif()

# ---- vortex_kafka: consumer, engine and publisher threads + codec (ADR 0014, 0019) ----
find_package(PkgConfig REQUIRED)
pkg_check_modules(RDKAFKA REQUIRED IMPORTED_TARGET rdkafka=2.3.0)
find_package(simdjson 3.6 REQUIRED)
find_package(yaml-cpp 0.8 REQUIRED)

add_library(
    vortex_kafka
    STATIC
        src/kafka/consumer.cpp
        src/kafka/engine_thread.cpp
        src/kafka/publisher.cpp
        src/codec/symbol_config.cpp
)

target_link_libraries(
    vortex_kafka
    PUBLIC
        vortex_core
        PkgConfig::RDKAFKA
        Threads::Threads
    PRIVATE
        simdjson::simdjson
        yaml-cpp::yaml-cpp
)

# yaml-cpp reports errors by throwing; only this file is built with exceptions and it
# catches everything, so no exception reaches the -fno-exceptions engine code
set_source_files_properties(src/codec/symbol_config.cpp PROPERTIES COMPILE_OPTIONS -fexceptions)

# ---- vortex_engine: the program ----
add_executable(vortex_engine src/main.cpp)

target_link_libraries(vortex_engine PRIVATE vortex_kafka)

set_target_properties(
    vortex_engine
    PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/src"
)

# ---- benchmark ----
add_executable(latency_bench bench/latency_bench.cpp)

target_link_libraries(latency_bench PRIVATE vortex_core)

# engine/ itself, for testing/order_stream.h
target_include_directories(latency_bench PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")

# recorded in every result file, so numbers always say how they were built
string(TOUPPER "${CMAKE_BUILD_TYPE}" VORTEX_BUILD_TYPE_UPPER)
target_compile_definitions(latency_bench PRIVATE
    VORTEX_CXX_FLAGS="${CMAKE_CXX_FLAGS} ${CMAKE_CXX_FLAGS_${VORTEX_BUILD_TYPE_UPPER}} -std=c++20 -fno-exceptions")

set_target_properties(
    latency_bench
    PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bench"
)

# ---- tests ----
enable_testing()
find_package(GTest 1.14 REQUIRED)
include(GoogleTest)

add_executable(
    engine_tests
    tests/golden_replay_test.cpp
    tests/spsc_queue_test.cpp
)

target_link_libraries(
    engine_tests
    PRIVATE
        vortex_core
        GTest::gtest_main
        Threads::Threads
)

set_target_properties(
    engine_tests
    PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/tests"
)

# engine/ itself, for testing/order_stream.h
target_include_directories(engine_tests PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
target_compile_definitions(engine_tests PRIVATE
    VORTEX_GOLDEN_DIR="${CMAKE_CURRENT_SOURCE_DIR}/tests/golden")

# one ctest entry per TEST(); discovered when ctest runs, not at build time
gtest_discover_tests(engine_tests DISCOVERY_MODE PRE_TEST)
