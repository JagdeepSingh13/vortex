#include <cstdio>
#include <string>
#include <string_view>
#include <thread>

#include <librdkafka/rdkafka.h>

#include "core/clock.h"
#include "codec/order_decoder.h"
#include "kafka/rdkafka.h"
#include "kafka/service.h"

// consumer thread: reads order.v1 JSON from Kafka "orders", decodes it into engine units
// and hands it to the engine thread through the inbound SPSC queue.

namespace exchange::kafka {

    namespace {

        void on_rebalance(rd_kafka_t* client, rd_kafka_resp_err_t error,
            rd_kafka_topic_partition_list_t* partitions, void* opaque)
        {
            auto& stats = *static_cast<Stats*>(opaque);
            if (error == RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS) {
                rd_kafka_assign(client, partitions);
                stats.assigned_partitions.store(partitions->cnt);
                std::printf("consumer: assigned %d partition(s), reading new orders from the end\n", partitions->cnt);
            }
            else {
                rd_kafka_assign(client, nullptr);
                stats.assigned_partitions.store(0);
                std::printf("consumer: partitions revoked\n");
            }
            std::fflush(stdout);
        }
    }

    void run_consumer(const Options& options, const std::vector<codec::SymbolConfig>& symbols,
        InboundQueue& inbound, Stats& stats, RunState& state, LatencyRecorder& ingest)
    {
        rd_kafka_conf_t* conf = make_conf({
            { "bootstrap.servers", options.bootstrap },
            { "group.id", options.group },
            { "client.id", "vortex-engine-consumer" },
            // every engine start is a new trading session: no committed offsets, so it
            // starts at the end of `orders` (resting orders do not survive a restart)
            { "auto.offset.reset", "latest" },
            { "enable.auto.commit", "false" },
            });
        rd_kafka_conf_set_rebalance_cb(conf, on_rebalance);
        rd_kafka_conf_set_opaque(conf, &stats);

        Client client(RD_KAFKA_CONSUMER, conf);
        rd_kafka_poll_set_consumer(client.get());

        rd_kafka_topic_partition_list_t* topics = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(topics, options.orders_topic.c_str(), RD_KAFKA_PARTITION_UA);
        if (const auto error = rd_kafka_subscribe(client.get(), topics); error != RD_KAFKA_RESP_ERR_NO_ERROR) {
            kafka_fatal(std::string("subscribe: ") + rd_kafka_err2str(error));
        }
        rd_kafka_topic_partition_list_destroy(topics);

        codec::OrderDecoder decoder(symbols);
        std::uint64_t reported_errors = 0;

        while (!state.stop.load(std::memory_order_relaxed)) {
            rd_kafka_message_t* message = rd_kafka_consumer_poll(client.get(), 100);
            if (message == nullptr) {
                continue;
            }
            if (message->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
                if (message->err != RD_KAFKA_RESP_ERR__PARTITION_EOF) {
                    std::fprintf(stderr, "consumer: %s\n", rd_kafka_message_errstr(message));
                }
                rd_kafka_message_destroy(message);
                continue;
            }

            const core::Timestamp received = core::wall_clock_ns();
            codec::DecodeError error = codec::DecodeError::NONE;
            const std::string_view payload(static_cast<const char*>(message->payload), message->len);
            const auto request = decoder.decode(payload, received, error);
            rd_kafka_message_destroy(message);

            if (!request) {
                relaxed_add(stats.decode_errors);
                if (reported_errors++ < 5) {
                    std::fprintf(stderr, "consumer: skipped message (%s)\n", codec::to_string(error));
                }
                continue;
            }

            // producer clock -> our clock: Kafka transit including the producer's batching
            if (state.measure_from_ns.load(std::memory_order_relaxed) == 0) {
                state.measure_from_ns.store(request->client_time_ns + options.warmup_ns);
            }
            if (state.counts_for_latency(request->client_time_ns)) {
                ingest.record(static_cast<std::int64_t>(received - request->client_time_ns) / 1000);
            }

            // queue full = the engine is behind: wait (backpressure), never drop an order
            while (!inbound.push(*request)) {
                if (state.stop.load(std::memory_order_relaxed)) {
                    break;
                }
                std::this_thread::yield();
            }
            relaxed_add(stats.consumed);
        }

        rd_kafka_consumer_close(client.get());
        state.consumer_done.store(true);
    }
}
