#pragma once

#include <atomic>
#include <cstdint>
#include <string>
#include <vector>

#include "core/spsc_queue.h"
#include "core/types.h"
#include "kafka/latency.h"
#include "kafka/messages.h"
#include "kafka/symbol_config.h"

// the engine as a Kafka service (ADR 0014): what the three threads share.
//
//   Kafka "orders" -> [consumer] --SPSC--> [engine] --SPSC--> [publisher] -> Kafka "trades"
//                      parse JSON           match              format JSON
//                      ticks -> units       (no I/O, no         units -> ticks
//                                            allocation)        produce, key = symbol
//
//   consumer.cpp       consumer thread
//   engine_thread.cpp  engine thread (the matching thread)
//   publisher.cpp      publisher thread
//   ../main.cpp        options, starts the threads, prints stats, ordered shutdown
//
// each SPSC queue has exactly one writer and one reader thread. the engine thread only
// pops, calls ExchangeCore::handle and pushes; everything slow happens around it.

namespace exchange::kafka {

    using InboundQueue = core::SPSCQueue<InboundRequest, 65'536>;
    using OutboundQueue = core::SPSCQueue<OutboundTrade, 65'536>;

    struct Options {
        std::string bootstrap = "kafka:29092";
        std::string symbols = "config/symbols.yaml";
        std::string orders_topic = "orders";
        std::string trades_topic = "trades";
        std::string group = "vortex-engine";
        // latency samples skip orders created in the first warmup_ns after the first order
        core::Timestamp warmup_ns = 5'000'000'000ULL;
    };

    // each counter has one writer thread; main reads them for the stats line
    struct Stats {
        std::atomic<std::uint64_t> consumed{ 0 };
        std::atomic<std::uint64_t> decode_errors{ 0 };
        std::atomic<std::uint64_t> requests{ 0 };
        std::atomic<std::uint64_t> trades{ 0 };
        std::atomic<std::uint64_t> published{ 0 };
        std::atomic<std::uint64_t> delivered{ 0 };
        std::atomic<std::uint64_t> delivery_errors{ 0 };
        std::atomic<int> assigned_partitions{ 0 };
    };

    // shutdown runs in order: main sets stop, the consumer finishes and sets consumer_done,
    // the engine drains the inbound queue and sets engine_done, the publisher drains and flushes
    struct RunState {
        std::atomic<bool> stop{ false };
        std::atomic<bool> consumer_done{ false };
        std::atomic<bool> engine_done{ false };

        // latency samples only count for orders created after a warm-up window that starts at
        // the first order seen (clients connecting, idempotence ids, caches); 0 = not started.
        // set once by the consumer thread, read by the publisher thread
        std::atomic<core::Timestamp> measure_from_ns{ 0 };

        [[nodiscard]] bool counts_for_latency(core::Timestamp order_time_ns) const {
            const core::Timestamp from = measure_from_ns.load(std::memory_order_relaxed);
            return from != 0 && order_time_ns >= from;
        }
    };

    inline void relaxed_add(std::atomic<std::uint64_t>& counter) {
        counter.fetch_add(1, std::memory_order_relaxed);
    }

    // consumer thread: Kafka "orders" -> decode -> inbound queue
    void run_consumer(const Options& options, const std::vector<SymbolConfig>& symbols,
        InboundQueue& inbound, Stats& stats, RunState& state, LatencyRecorder& ingest);

    // publisher thread: outbound queue -> encode -> Kafka "trades"
    void run_publisher(const Options& options, const std::vector<SymbolConfig>& symbols,
        const std::string& run_id, OutboundQueue& outbound, Stats& stats, RunState& state,
        LatencyRecorder& queue_lag, LatencyRecorder& delivery, LatencyRecorder& end_to_end);
}
