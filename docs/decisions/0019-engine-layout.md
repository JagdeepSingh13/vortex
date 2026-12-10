# 0019. Engine source layout: service/, one file per thread, two CMake libraries

- Status: accepted
- Date: 2026-12-10
- Milestone: between M7 and M9 (engine tidy-up, no milestone)

## Context

After M5 the engine worked, but its layout still showed its history:

- `src/exchange/exchange_core.h` used the namespace `exchange::gateway`, although the TCP gateway was removed in M5 (ADR 0015).
- `src/kafka_main.cpp` (439 lines) held the consumer thread, the engine thread, the publisher thread and `main`, sharing state through file-level globals.
- The order generator shared by the tests and the benchmark sat in `engine/support/`, a vague name.
- CMake had one header-only target (`cpp_exchange`) for everything, so nothing in the build showed that matching does not depend on Kafka.
- `engine/readme.md` mixed build steps with study notes.

Jagdeep wants the code easy to understand and to explain. CLAUDE.md says to avoid engine changes beyond what a milestone needs while M2.5 is deferred; he approved this tidy-up as an exception on 2026-12-10, on the condition that matching behaviour does not change.

The tutorial the engine came from published a part 2 (a binary TCP gateway with sessions). Jagdeep decided not to adopt it: orders enter through Kafka in this project, and ADR 0015 already removed that kind of layer.

## Options

1. **Reorganise without changing logic**: rename, move and split files; split CMake targets. Pros: easier to read and explain; the golden replay test proves matching is unchanged. Cons: file paths in older docs and ADRs point to old names.
2. **Also restructure the matching code** (split `order_book.h` by feature, remove the unused execution reports and book updates on the engine thread). Pros: smaller files, less work per order. Cons: touches the hot path; that is optimisation work for M2.5 and needs before/after benchmarks.
3. **Leave it as it is.** Pros: no risk. Cons: the layout keeps describing a system that no longer exists.

## Decision

Option 1 (Jagdeep, 2026-12-10).

- `src/exchange/` became `src/service/`, namespace `exchange::service`.
- `kafka_main.cpp` became `src/main.cpp` (wiring only) plus `kafka/consumer.cpp`, `kafka/engine_thread.cpp` and `kafka/publisher.cpp`. Shared state moved from globals into `kafka/service.h`: `Options` (now including the warm-up), `Stats` and `RunState` (stop and done flags, latency window). The signal handler reaches `RunState` through one pointer set before the handlers are installed.
- The format conversion files, which never talk to Kafka (`order_decoder.h`, `trade_encoder.h`, `symbol_config.{h,cpp}`, `messages.h`), moved from `kafka/` to `src/codec/`, namespace `exchange::codec`. The small headers `latency.h` and `engine_thread.h` were folded into `kafka/service.h`. Each folder now holds five files and one idea (Jagdeep found twelve files in `kafka/` confusing; chosen over merging everything into one folder or putting the three threads back into one file).
- `engine/support/` became `engine/testing/`, namespace `exchange::testing`.
- CMake: `vortex_core` (header-only: core, matching, service; carries warnings, `-fno-exceptions` and sanitizer flags), `vortex_kafka` (static library of the thread and codec files; librdkafka, simdjson, yaml-cpp), `vortex_engine`, `engine_tests` and `latency_bench`. Tests and benchmark link `vortex_core` only. Output paths are unchanged.
- `engine/README.md` maps the code; the study notes moved unchanged to `docs/learn/15-engine-study-notes.md`.

## Consequences

- Each thread can be read on its own, and the build shows the dependency direction: core, matching and service never need a Kafka library.
- Earlier ADRs (0014, 0015) keep the old file names; they record what was true when written.
- How this was verified (2026-12-10): the Docker build image could not be used (no network for downloads), so checks ran natively on an Apple M-series Mac with Apple clang 21 and Homebrew GCC 16: golden replay and SPSC tests pass after every step, also under AddressSanitizer + UBSan and ThreadSanitizer (Apple clang); the new CMake file configures and builds the tests with stand-in packages; the Kafka files compile and link against each other, with librdkafka declared by a stand-in header. **Not yet verified:** `codec/symbol_config.cpp` (needs yaml-cpp headers, not installed here; only its namespace and include path changed), the build in the pinned Linux container, `make test-all` there, and a live run on Kafka (`make engine-run`, `make trades-check`). Do these before merging.
- Found on the way, not changed: `bench/latency_bench.cpp` uses the x86 `rdtscp` timer (`x86intrin.h`), so the benchmark, and with it `make engine`, which builds every target, cannot build on an arm64 machine such as this Mac's Docker VM. Needs an arm64 timer (for example the `cntvct_el0` counter) or a build option to skip the benchmark.
- M9's ADRs start at 0020.
