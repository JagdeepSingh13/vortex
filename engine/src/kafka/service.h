#pragma once

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <format>
#include <string>
#include <vector>

#include "codec/messages.h"
#include "codec/symbol_config.h"
#include "core/spsc_queue.h"
#include "core/types.h"
#include "matching/matching_engine.h"
#include "service/exchange_core.h"

// the engine as a Kafka service (ADR 0014): everything the three threads share.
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
//   ../codec/          JSON and units conversion used by the consumer and publisher
//
// each SPSC queue has exactly one writer and one reader thread. the engine thread only
// pops, calls ExchangeCore::handle and pushes; everything slow happens around it.

namespace exchange::kafka {

    // a few hundred thousand resting orders per book; ~45 MB per symbol
    using Engine = matching::MatchingEngine<131'072, 16'384, 8'192, 16'384>;
    using Core = service::ExchangeCore<Engine>;

    using InboundQueue = core::SPSCQueue<codec::InboundRequest, 65'536>;
    using OutboundQueue = core::SPSCQueue<codec::OutboundTrade, 65'536>;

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

    // latency samples in microseconds, kept by one thread (consumer or publisher) and turned
    // into percentiles at the end of a run. allocation is fine here: these threads are not
    // the matching thread.
    class LatencyRecorder {
    public:
        explicit LatencyRecorder(std::size_t expected = 1'000'000) { samples_.reserve(expected); }

        void record(std::int64_t microseconds) {
            samples_.push_back(microseconds < 0 ? 0 : microseconds);
        }

        [[nodiscard]] std::size_t count() const { return samples_.size(); }

        // "n=… p50=… p90=… p99=… p99.9=… max=… (us)"; sorts in place, call once at the end
        [[nodiscard]] std::string summary() {
            if (samples_.empty()) {
                return "n=0";
            }
            std::ranges::sort(samples_);
            const auto at = [&](double q) {
                return samples_[static_cast<std::size_t>(q * static_cast<double>(samples_.size() - 1))];
            };
            return std::format("n={} p50={} p90={} p99={} p99.9={} max={} (us)",
                samples_.size(), at(0.50), at(0.90), at(0.99), at(0.999), samples_.back());
        }

    private:
        std::vector<std::int64_t> samples_;
    };

    inline void relaxed_add(std::atomic<std::uint64_t>& counter) {
        counter.fetch_add(1, std::memory_order_relaxed);
    }

    // consumer thread: Kafka "orders" -> decode -> inbound queue
    void run_consumer(const Options& options, const std::vector<codec::SymbolConfig>& symbols,
        InboundQueue& inbound, Stats& stats, RunState& state, LatencyRecorder& ingest);

    // engine thread: the only thread that touches the order books. it pops a request,
    // matches it, pushes the resulting trades. no I/O, locks, allocation or logging
    void run_engine(Core& core, InboundQueue& inbound, OutboundQueue& outbound, Stats& stats, RunState& state);

    // publisher thread: outbound queue -> encode -> Kafka "trades"
    void run_publisher(const Options& options, const std::vector<codec::SymbolConfig>& symbols,
        const std::string& run_id, OutboundQueue& outbound, Stats& stats, RunState& state,
        LatencyRecorder& queue_lag, LatencyRecorder& delivery, LatencyRecorder& end_to_end);
}
