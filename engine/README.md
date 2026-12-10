# Matching engine

The C++20 matching engine of vortex, run as a Kafka service: it reads `order.v1` messages from the `orders` topic, matches them, and writes `trade.v1` messages to the `trades` topic. Imported from Jagdeep's `cpp_exchange` repository with its history (ADR 0001); the layout below is from ADR 0019.

Study notes from building it are in [docs/learn/15-engine-study-notes.md](../docs/learn/15-engine-study-notes.md).

## Build and run

From the repository root. The engine builds in a pinned Linux container (ADR 0002):

1. `make engine` builds everything in Release mode
2. `make up && make topics` starts Kafka
3. `make engine-run` runs the engine on Kafka (Ctrl+C stops it cleanly and prints latency summaries)
4. `make test-engine` runs the tests; `make test-all` adds the sanitizer builds; `make bench` runs the benchmark

## Layout

Each folder only uses the folders above it in this list, never the ones below.

```
src/
  core/        building blocks, no engine logic
  matching/    order books and matching rules
  service/     ExchangeCore: request checks, order ids, event time, hands results to a sink
  codec/       converts formats: order JSON in, trade JSON out, symbols.yaml (no Kafka here)
  kafka/       the three threads that connect the engine to Kafka
  main.cpp     starts the threads, prints stats, shuts down in order
testing/       deterministic order generator shared by the tests and the benchmark
tests/         golden replay test and SPSC queue test (GoogleTest)
bench/         latency benchmark
```

### core/

| File | What it holds |
|---|---|
| `types.h` | Fixed-width types: `Price` (int64), `Quantity`, `OrderId`, `ParticipantId`, 8-byte `Symbol`, enums for side, order type and order status |
| `memory_pool.h` | Fixed-size object pool with an intrusive free list: O(1) allocate and free, no `new` after start-up |
| `spsc_queue.h` | Lock-free single-producer single-consumer ring buffer that joins the threads |
| `clock.h` | Logical clock (deterministic, used by the books) and wall clock (UTC, stamped on events) |

### matching/

| File | What it holds |
|---|---|
| `order.h`, `level.h` | An order, and a price level: a FIFO of orders as an intrusive linked list |
| `order_book.h` | One symbol's book: bids, asks, stop orders, every order type and cancel/modify. The largest file (about 1,100 lines) |
| `matching_engine.h` | Owns one book per symbol and routes each request to it |
| `events.h` | What matching produces: accepted, rested, rejected, reduced, partially filled, filled, cancelled, trade |

### service/

| File | What it holds |
|---|---|
| `exchange_core.h` | Everything between "a request arrived" and "events go out": checks the symbol and order id, packs (participant, client order id) into one 64-bit id, stamps event time once per request (ADR 0009), passes events to a sink. It knows nothing about Kafka or threads |
| `protocol.h` | The request and report structs `ExchangeCore` works with, and the order id packing |

### codec/

Converts between the outside formats and the engine's own structs. Nothing here talks to Kafka.

| File | What it holds |
|---|---|
| `order_decoder.h` | `order.v1` JSON to an engine request (simdjson); ticks to engine price units |
| `trade_encoder.h` | Engine trade to `trade.v1` JSON; engine units back to ticks |
| `symbol_config.h`, `.cpp` | Reads `config/symbols.yaml` (yaml-cpp). Its own `.cpp` because yaml-cpp throws exceptions and only this file is built with them |
| `messages.h` | The structs that travel through the two queues between the threads |

### kafka/

The engine as a Kafka service (ADR 0014): three threads joined by two SPSC queues.

```
Kafka "orders" -> consumer thread -> SPSC -> engine thread -> SPSC -> publisher thread -> Kafka "trades"
```

| File | What it holds |
|---|---|
| `service.h` | What the threads share: options, counters, the run state (stop and done flags, latency window), queue and engine types, the latency recorder |
| `consumer.cpp` | Consumer thread: reads `orders`, decodes JSON, pushes to the inbound queue (waits if full, never drops) |
| `engine_thread.cpp` | Engine thread: the only thread that touches the books. No I/O, locks, logging or allocation |
| `publisher.cpp` | Publisher thread: pops trades, encodes JSON, produces to `trades` keyed by symbol, flushes on shutdown |
| `rdkafka.h` | Small RAII wrappers over librdkafka's C API |

## Build targets

| Target | What | Links |
|---|---|---|
| `vortex_core` | Header-only library: `core/`, `matching/`, `service/` | nothing outside the standard library |
| `vortex_kafka` | Static library: `kafka/*.cpp` and `codec/*.cpp` | `vortex_core`, librdkafka, simdjson, yaml-cpp |
| `vortex_engine` | The program (`src/main.cpp`) | `vortex_kafka` |
| `engine_tests` | Golden replay and SPSC tests | `vortex_core`, GoogleTest |
| `latency_bench` | Matching latency benchmark | `vortex_core` |

## Tests

Kept deliberately small (ADR 0011):

- **Golden replay** (`tests/golden_replay_test.cpp`): a fixed, seeded stream of requests goes through the engine and every resulting event must match the recorded files in `tests/golden/`. It proves matching behaviour did not change.
- **SPSC queue** (`tests/spsc_queue_test.cpp`): two threads push and pop through the queue; nothing may be lost or reordered. Under ThreadSanitizer (`make test-tsan`) it also checks for data races.

## Where to start reading

1. `src/kafka/service.h` for the shape of the service
2. `src/kafka/engine_thread.cpp` for what happens to one request
3. `src/service/exchange_core.h`, then `src/matching/matching_engine.h`
4. `src/matching/order_book.h` for the matching rules themselves

The TCP gateway, bots and trader terminal of the original `cpp_exchange` were removed in M5 (ADR 0015); they remain in this folder's git history.
