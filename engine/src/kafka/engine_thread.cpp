#include <thread>

#include "kafka/service.h"

namespace exchange::kafka {

    namespace {

        // what ExchangeCore talks to. only trades leave the engine in M5; private execution
        // reports and book updates have no Kafka topic yet, so they are ignored here
        struct KafkaSink {
            OutboundQueue& outbound;
            Stats& stats;
            // set by the engine loop before each request: every trade that request causes
            // (including triggered stops) carries it, for the end-to-end measurement
            core::Timestamp order_time_ns{ 0 };

            void send(core::ParticipantId, const protocol::ServerMessage&) {}
            void broadcast(const protocol::ServerMessage&) {}

            void trade(const matching::Trade& trade, core::Timestamp event_time_ns) {
                const codec::OutboundTrade out{
                    .trade = trade, .event_time_ns = event_time_ns, .order_time_ns = order_time_ns };
                // a trade is never dropped: if the publisher is behind, the engine waits
                while (!outbound.push(out)) {
                    std::this_thread::yield();
                }
                relaxed_add(stats.trades);
            }
        };
    }

    void run_engine(Core& core, InboundQueue& inbound, OutboundQueue& outbound, Stats& stats, RunState& state) {
        KafkaSink sink{ outbound, stats };
        codec::InboundRequest request{};

        while (true) {
            if (inbound.pop(request)) {
                sink.order_time_ns = request.client_time_ns;
                core.handle(request.participant, request.request, sink);
                relaxed_add(stats.requests);
                continue;
            }
            // stop only once the consumer is gone and every order it handed over is matched
            if (state.consumer_done.load() && inbound.empty()) {
                break;
            }
            std::this_thread::yield();
        }
        state.engine_done.store(true);
    }
}
