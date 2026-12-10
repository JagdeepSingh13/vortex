#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdint>
#include <cstdlib>
#include <format>
#include <memory>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <librdkafka/rdkafka.h>

#include "kafka/engine_thread.h"
#include "kafka/service.h"
#include "kafka/symbol_config.h"

// vortex_engine: the matching engine as a Kafka service (ADR 0014).
// this file only wires things up: read options and symbols, start the three threads
// (kafka/consumer.cpp, kafka/engine_thread.cpp, kafka/publisher.cpp), print stats every
// 5 s, and on Ctrl+C / docker stop shut them down in order and print latency summaries.
//
// usage: vortex_engine [--bootstrap host:port] [--symbols file] [--orders topic] [--trades topic]
//                      [--warmup-seconds n]   latency samples skip the first n s (default 5)
//        env KAFKA_BOOTSTRAP overrides the default bootstrap (kafka:29092)

using namespace exchange;

namespace {

    // a signal handler may only touch lock-free atomics, so it reaches the run state
    // through this pointer, set once before the handlers are installed
    kafka::RunState* g_state = nullptr;

    void on_signal(int) { g_state->stop.store(true); }

    std::string random_run_id() {
        std::random_device device;
        const std::uint64_t value = (static_cast<std::uint64_t>(device()) << 32) | device();
        return std::format("{:016x}", value);
    }

    kafka::Options parse_options(int argc, char** argv) {
        kafka::Options options;
        if (const char* bootstrap = std::getenv("KAFKA_BOOTSTRAP"); bootstrap != nullptr && *bootstrap != '\0') {
            options.bootstrap = bootstrap;
        }
        for (int index = 1; index + 1 < argc; index += 2) {
            const std::string_view flag = argv[index];
            if (flag == "--bootstrap") options.bootstrap = argv[index + 1];
            else if (flag == "--symbols") options.symbols = argv[index + 1];
            else if (flag == "--orders") options.orders_topic = argv[index + 1];
            else if (flag == "--trades") options.trades_topic = argv[index + 1];
            else if (flag == "--warmup-seconds") options.warmup_ns = std::strtoull(argv[index + 1], nullptr, 10) * 1'000'000'000ULL;
            else {
                std::fprintf(stderr, "unknown option %s\n", argv[index]);
                std::exit(EXIT_FAILURE);
            }
        }
        return options;
    }
}

int main(int argc, char** argv) {
    const kafka::Options options = parse_options(argc, argv);
    kafka::RunState state;
    g_state = &state;
    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);

    const std::vector<kafka::SymbolConfig> symbols = kafka::load_symbols(options.symbols);
    std::vector<core::Symbol> engine_symbols;
    std::string names;
    for (const auto& symbol : symbols) {
        engine_symbols.push_back(symbol.symbol);
        names += (names.empty() ? "" : ",") + symbol.name;
    }

    const std::string run_id = random_run_id();
    auto core = std::make_unique<kafka::Core>(engine_symbols);
    auto inbound = std::make_unique<kafka::InboundQueue>();
    auto outbound = std::make_unique<kafka::OutboundQueue>();
    kafka::Stats stats;
    kafka::LatencyRecorder ingest;
    kafka::LatencyRecorder queue_lag;
    kafka::LatencyRecorder delivery;
    kafka::LatencyRecorder end_to_end;

    std::printf("vortex engine run %s: %s -> %s via %s, symbols %s, librdkafka %s\n",
        run_id.c_str(), options.orders_topic.c_str(), options.trades_topic.c_str(),
        options.bootstrap.c_str(), names.c_str(), rd_kafka_version_str());
    std::fflush(stdout);

    std::thread publisher([&] {
        kafka::run_publisher(options, symbols, run_id, *outbound, stats, state, queue_lag, delivery, end_to_end);
    });
    std::thread engine([&] { kafka::run_engine(*core, *inbound, *outbound, stats, state); });
    std::thread consumer([&] { kafka::run_consumer(options, symbols, *inbound, stats, state, ingest); });

    // stats every 5 s until Ctrl+C / docker stop
    auto next = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    std::uint64_t last_requests = 0;
    std::uint64_t last_trades = 0;
    while (!state.stop.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        if (std::chrono::steady_clock::now() < next) {
            continue;
        }
        next += std::chrono::seconds(5);
        const std::uint64_t requests = stats.requests.load();
        const std::uint64_t trades = stats.trades.load();
        std::printf("orders %llu (+%llu/s)  trades %llu (+%llu/s)  delivered %llu  decode errors %llu  "
            "delivery errors %llu  partitions %d\n",
            static_cast<unsigned long long>(requests), static_cast<unsigned long long>((requests - last_requests) / 5),
            static_cast<unsigned long long>(trades), static_cast<unsigned long long>((trades - last_trades) / 5),
            static_cast<unsigned long long>(stats.delivered.load()),
            static_cast<unsigned long long>(stats.decode_errors.load()),
            static_cast<unsigned long long>(stats.delivery_errors.load()),
            stats.assigned_partitions.load());
        std::fflush(stdout);
        last_requests = requests;
        last_trades = trades;
    }

    std::printf("stopping: consumer, then engine, then publisher (flush)...\n");
    std::fflush(stdout);
    consumer.join();
    engine.join();
    publisher.join();

    // one line each, parsed by the end-to-end benchmark
    std::printf("SUMMARY run=%s orders=%llu trades=%llu delivered=%llu decode_errors=%llu delivery_errors=%llu\n",
        run_id.c_str(), static_cast<unsigned long long>(stats.requests.load()),
        static_cast<unsigned long long>(stats.trades.load()), static_cast<unsigned long long>(stats.delivered.load()),
        static_cast<unsigned long long>(stats.decode_errors.load()),
        static_cast<unsigned long long>(stats.delivery_errors.load()));
    std::printf("SUMMARY latency samples exclude orders created in the first %llu s\n",
        static_cast<unsigned long long>(options.warmup_ns / 1'000'000'000ULL));
    std::printf("SUMMARY ingest (order created -> engine consumer) %s\n", ingest.summary().c_str());
    std::printf("SUMMARY outbound queue (matched -> publisher) %s\n", queue_lag.summary().c_str());
    std::printf("SUMMARY delivery (produce -> broker ack) %s\n", delivery.summary().c_str());
    std::printf("SUMMARY end-to-end (order created -> its trade acked by broker) %s\n", end_to_end.summary().c_str());
    return EXIT_SUCCESS;
}
