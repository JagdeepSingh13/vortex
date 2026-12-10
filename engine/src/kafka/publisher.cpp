#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>
#include <string_view>
#include <thread>

#include <librdkafka/rdkafka.h>

#include "core/clock.h"
#include "kafka/rdkafka.h"
#include "kafka/service.h"
#include "codec/trade_encoder.h"

// publisher thread: pops trades from the outbound SPSC queue, turns them into trade.v1
// JSON and produces them to Kafka "trades", keyed by symbol.

namespace exchange::kafka {

    namespace {

        struct DeliveryContext {
            Stats* stats;
            RunState* state;
            LatencyRecorder* delivery;
            LatencyRecorder* end_to_end;
        };

        // called from rd_kafka_poll/flush, i.e. on the publisher thread itself
        void on_delivery(rd_kafka_t*, const rd_kafka_message_t* message, void* opaque) {
            auto& context = *static_cast<DeliveryContext*>(opaque);
            if (message->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
                relaxed_add(context.stats->delivery_errors);
                std::fprintf(stderr, "publisher: delivery failed: %s\n", rd_kafka_err2str(message->err));
                return;
            }
            relaxed_add(context.stats->delivered);
            // the order's time travelled with the message as librdkafka's per-message opaque
            const auto order_time = static_cast<core::Timestamp>(reinterpret_cast<std::uintptr_t>(message->_private));
            if (context.state->counts_for_latency(order_time)) {
                // produce() -> broker acknowledged, measured by librdkafka
                context.delivery->record(rd_kafka_message_latency(message));
                // order created by its producer -> resulting trade acknowledged by the broker
                context.end_to_end->record(static_cast<std::int64_t>(core::wall_clock_ns() - order_time) / 1000);
            }
        }
    }

    void run_publisher(const Options& options, const std::vector<codec::SymbolConfig>& symbols,
        const std::string& run_id, OutboundQueue& outbound, Stats& stats, RunState& state,
        LatencyRecorder& queue_lag, LatencyRecorder& delivery, LatencyRecorder& end_to_end)
    {
        DeliveryContext context{ &stats, &state, &delivery, &end_to_end };
        rd_kafka_conf_t* conf = make_conf({
            { "bootstrap.servers", options.bootstrap },
            { "client.id", "vortex-engine-publisher" },
            { "acks", "all" },
            { "enable.idempotence", "true" },
            { "linger.ms", "5" },
            { "compression.type", "lz4" },
            // same partition for a symbol as the Java client and the simulator (ADR 0013)
            { "partitioner", "murmur2_random" },
            });
        rd_kafka_conf_set_dr_msg_cb(conf, on_delivery);
        rd_kafka_conf_set_opaque(conf, &context);
        Client client(RD_KAFKA_PRODUCER, conf);

        codec::TradeEncoder encoder(symbols, run_id);
        codec::OutboundTrade trade{};

        while (true) {
            if (!outbound.pop(trade)) {
                if (state.engine_done.load() && outbound.empty()) {
                    break;
                }
                rd_kafka_poll(client.get(), 0);
                // idle: a short sleep instead of spinning keeps a laptop core free;
                // it adds at most ~50 us before an idle publisher sees the next trade
                std::this_thread::sleep_for(std::chrono::microseconds(50));
                continue;
            }

            // engine matched it -> publisher picks it up: time spent in the outbound queue
            if (state.counts_for_latency(trade.order_time_ns)) {
                queue_lag.record(static_cast<std::int64_t>(core::wall_clock_ns() - trade.event_time_ns) / 1000);
            }

            std::string_view symbol;
            const std::string_view json = encoder.encode(trade, symbol);
            if (json.empty()) {
                std::fprintf(stderr, "publisher: could not encode trade %llu\n",
                    static_cast<unsigned long long>(trade.trade.match_id));
                continue;
            }

            while (true) {
                const rd_kafka_resp_err_t error = rd_kafka_producev(client.get(),
                    RD_KAFKA_V_TOPIC(options.trades_topic.c_str()),
                    RD_KAFKA_V_KEY(symbol.data(), symbol.size()),
                    RD_KAFKA_V_VALUE(const_cast<char*>(json.data()), json.size()),
                    RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
                    RD_KAFKA_V_OPAQUE(reinterpret_cast<void*>(static_cast<std::uintptr_t>(trade.order_time_ns))),
                    RD_KAFKA_V_END);
                if (error == RD_KAFKA_RESP_ERR_NO_ERROR) {
                    break;
                }
                if (error != RD_KAFKA_RESP_ERR__QUEUE_FULL) {
                    kafka_fatal(std::string("produce: ") + rd_kafka_err2str(error));
                }
                rd_kafka_poll(client.get(), 10);  // local queue full: let deliveries drain
            }
            relaxed_add(stats.published);
            rd_kafka_poll(client.get(), 0);
        }

        if (rd_kafka_flush(client.get(), 30'000) != RD_KAFKA_RESP_ERR_NO_ERROR) {
            std::fprintf(stderr, "publisher: %d message(s) not delivered at shutdown\n",
                rd_kafka_outq_len(client.get()));
        }
    }
}
