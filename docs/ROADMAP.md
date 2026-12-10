# Roadmap

One milestone at a time, one branch per milestone (`mN-short-name`). A milestone is done when every acceptance criterion below passes on a clean clone. Status: **draft, written in M0, revise as we learn**.

| # | Milestone | Branch |
|---|-----------|--------|
| M0 | Repository bootstrap | `m0-bootstrap` |
| M1 | Event contracts and symbol config | `m1-contracts` |
| M2 | Engine test suite and benchmark harness | `m2-engine-tests` |
| M2.5 | Engine performance optimisation (**deferred**, optional) | `m2.5-engine-perf` |
| M3 | Local Kafka (KRaft) | `m3-local-kafka` |
| M4 | Order simulator | `m4-simulator` |
| M5 | Engine Kafka I/O (orders in, trades out) | `m5-engine-kafka` |
| M6 | Bronze ingestion into Iceberg | `m6-bronze` |
| M8 | Live prices and live candles (Spring Boot + Redis), **done before M7** | `m8-api` |
| M7 | Silver tables | `m7-silver` |
| M9 | dbt gold models and Airflow | `m9-gold` |
| M9.5 | Real-time analytics (ClickHouse + Grafana) | `m9.5-clickhouse` |
| M9.7 | Market assistant (agentic AI: questions and alerts) | `m9.7-market-assistant` |
| M10 | AWS via Terraform | `m10-aws` |
| M11 | Dashboard, CI and presentation polish | `m11-polish` |

## M0 — Repository bootstrap
- Folder layout from `CLAUDE.md`, `.gitignore`, `.env.example`, README.
- `cpp_exchange` imported into `engine/` with its history (ADR 0001).
- Engine builds in a pinned Linux container (ADR 0002); toolchain versions recorded (ADR 0003).
- **Acceptance:** on a clean clone, `make engine && make test` succeeds and `engine_smoke_test` passes.

## M1 — Event contracts and symbol config
- `schemas/order.v1.json` and `schemas/trade.v1.json` (JSON Schema draft 2020-12), documented in `docs/ARCHITECTURE.md`.
- `config/symbols.yaml`: symbol, tick size, lot size, display decimals, engine price scale.
- Decisions: ticks and lots in events (ADR 0004), trade identity (ADR 0005), aggressor side (ADR 0006), contract tests in a Python container (ADR 0007).
- **Acceptance:** `make test` passes on a clean clone: every valid example in `schemas/examples/` passes, every invalid example fails for exactly its stated reason, and `symbols.yaml` converts exactly to engine units.

## M2 — Engine test suite and benchmark harness
- GoogleTest (ADR 0008) with a deliberately small suite (ADR 0011): golden replay test for matching behaviour, multi-threaded SPSC queue test; ASan/UBSan and TSan builds in `make test-all`.
- Engine stamps wall-clock `event_time_ns` (UTC epoch) once per request; the logical clock stays for deterministic matching (ADR 0009).
- `make bench` writes a dated file to `benchmarks/results/` with machine and conditions (ADR 0010).
- **Acceptance:** `make test-all` passes on a clean clone; one benchmark result file committed with real measurements.

## M2.5 — Engine performance optimisation
**Status: deferred (2026-10-31).** The engine is already large and complex, so engine code stays as it is for now; pick this up after the pipeline works end to end, if there is time. Numbered 2.5 so later milestone numbers, which ADRs refer to, stay the same.

Findings so far (no code changed):
- `perf` works inside a privileged Docker container on WSL2, including hardware counters (cycles, instructions, cache misses, branch misses).
- In a short 200k-request benchmark run, 38% of `perf record` samples were the kernel zero-filling pages (`clear_page_rep`) while the engine's large pools were touched for the first time: a startup cost, not the matching path. Profiling must sample only after warm-up.

- Profile the engine on the benchmark workload and record where time goes.
- Optimise one hot spot at a time; each change is its own commit with a before/after `make bench` result and, if it is a significant design choice, an ADR.
- Hard constraint: the golden replay test passes **unchanged** after every change (matching behaviour identical).
- **Acceptance:** a profile write-up in `benchmarks/`, at least one optimisation with a measured, repeatable improvement beyond run-to-run noise (latency percentiles ±6%, throughput ±13% on this machine), `make test-all` green on a clean clone.

## M3 — Local Kafka (KRaft)
- `infra/docker/docker-compose.yml` with a single-broker Kafka in KRaft mode, pinned image.
- `make up`, `make down`, `make topics` (`orders`, `trades`, partitions keyed by symbol).
- `make kafka-check` (round trip on a temporary topic, per-key partition check), CLI shortcuts, optional Kafka UI (`make up-ui`), `make kafka-perf` (ADR 0012).
- **Acceptance:** on a clean clone, `make up && make topics && make kafka-check` passes; one Kafka benchmark result committed.

## M4 — Order simulator
- Python simulator (`simulator/`) producing valid `order.v1` events keyed by symbol; configurable rate and symbols.
- `make sim`.
- Six symbols spread 2 per partition, order ids unique per participant (`order.v1` amended with approval), idempotent producer with the murmur2 partitioner, open-loop pacing, `make sim-bench` (ADR 0013).
- **Acceptance:** on a clean clone, `make up && make topics && make sim` delivers valid orders to all 3 partitions; `make test-sim` passes; one simulator benchmark result committed.

## M5 — Engine Kafka I/O
- Engine consumes `orders`, publishes `trades` via librdkafka.
- Matching thread hands trades to a publisher thread through a lock-free SPSC queue; no allocation, locks, logging or I/O on the matching thread.
- Three threads (consumer, engine, publisher) over two SPSC queues; librdkafka 2.3.0, simdjson 3.6.4, yaml-cpp 0.8.0; `trade.v1` gains buyer/seller participant ids (amended, approved); aggressor side proven harmless by a full golden-output diff; trade key corrected to (engine_run_id, symbol, match_id); TCP/bots/terminal layer removed (ADR 0014, 0015).
- **Acceptance:** on a clean clone, `make up && make topics`, `make engine-run` and `make sim` produce trades that `make trades-check` accepts; `make test-all` passes; one end-to-end benchmark result committed.

## M6 — Bronze ingestion into Iceberg
- SeaweedFS (MinIO stopped publishing images) + Iceberg REST catalog in docker-compose; Spark 4.1.3 + Iceberg 1.12.0 image with SHA-256-pinned jars (ADR 0016).
- PySpark Structured Streaming job `trades` → `vortex.bronze.trades`: parsed columns + raw message + Kafka metadata, `ingest_time_ns` separate from `event_time_ns`.
- `make stream-bronze`, `make bronze-check`, `make bronze-restart-test`, `make bronze-bench`.
- **Acceptance:** on a clean clone, bronze reconciles exactly with Kafka (`make bronze-check`); the job killed with SIGKILL twice mid-stream still reconciles (`make bronze-restart-test`); one bronze benchmark result committed.

## M8 — Live prices and live candles
Done **before M7** (decided 2026-10-31): it does not depend on silver, and it makes the system visible sooner. Numbers are kept so earlier references stay valid.
- New Spring Boot service in `api/` (market data only; order entry moved to M11): consume `trades` and keep, in Redis, the last price and the current 1-minute candle (OHLCV) per symbol, updated on every trade by an atomic Lua script, pipelined per Kafka batch. GET live prices and recent candles (ADR 0017).
- The **hot path** for live market data; the lakehouse (bronze → silver → gold) stays the **cold path**, authoritative and rebuildable. The engine only matches: no prices or candles are computed in it.
- A terminal candle viewer (Java, reads Redis), redraw interval configurable (default 1 s).
- **Acceptance:** unit tests for business logic; Testcontainers integration tests for Kafka and Redis; on a clean clone, live candles visible in the terminal (`make candles`) while the engine and simulator run; one latency benchmark result committed.

## M7 — Silver tables
- `silver.trades`: deduplicated on (`engine_run_id`, `symbol`, `match_id`), typed, partitioned by symbol and day.
- **Acceptance:** dedup test; deliberately late events land in the correct partition.

## M9 — dbt gold models and Airflow
- dbt models: 1-minute candles (OHLCV), VWAP, per-symbol daily stats; integers converted to decimals here.
- Airflow DAGs: scheduled dbt runs, data quality checks, Iceberg maintenance (compaction, snapshot expiry).
- `make dbt`.
- **Acceptance:** dbt tests (not_null, unique, accepted ranges) pass; late-event candle test passes.

## M9.5 — Real-time analytics (ClickHouse)
Added 2026-11-01, after the lakehouse so its results can be checked against gold from the start. Design choices go in an ADR at the start of the milestone.
- ClickHouse reads `trades` from Kafka continuously; every trade is queryable within seconds, with all fields (including participants and aggressor side).
- Live Grafana dashboard for questions across the market: top movers, buy vs sell pressure, market activity, large trades, volume by participant, rolling volatility, pipeline freshness. Ad-hoc SQL over live data.
- Not a source of truth: gold stays authoritative. ClickHouse's numbers are reconciled against gold.
- **Acceptance:** trades reach ClickHouse within seconds while the simulator runs (measured); a ClickHouse vs gold reconciliation for the same time range passes; the dashboard runs from a clean clone.

## M9.7 — Market assistant (agentic AI)
Added 2026-12-10, after M9.5 because it queries gold and ClickHouse and searches the dbt docs. A chat agent for people using the platform, planned with LangGraph (confirmed in the ADR). The LLM understands the request and writes SQL or an alert rule; plain code runs everything. Live alerts never go through the LLM.
- **Router:** each message is classified as a question or an alert request; when unsure, the assistant asks instead of guessing.
- **Question path:** find relevant tables by searching dbt model and column docs (RAG); the LLM writes SQL using those docs and earlier chat turns (follow-ups work); the SQL runs as a read-only database user with a row limit and timeout; on error the LLM fixes the query, up to a fixed number of retries; the answer is a table or chart and always shows the SQL that ran. If retries run out, it says it could not answer and shows the last error.
- **Alert path:** the LLM drafts a typed rule (symbol, condition, threshold, window), not free text; code validates it (symbol exists, values within limits) and sends it back to be fixed if invalid; code tests the rule on past data and reports how often it would have fired; the graph pauses for human approval (LangGraph `interrupt`); approved rules are saved; rejected rules are not.
- **Live alert checker:** a small service with no LLM evaluates saved rules against the live Redis prices from M8 and shows fired alerts to the user.
- **Evals:** a test set of questions with known correct answers and alert requests with expected rules, scored automatically; results committed as a dated file with the model and conditions.
- **Decisions for an ADR at the start of the milestone:** LLM provider and model, agent framework and exact versions (every new dependency approved first), where rules are stored, chat interface until the M11 dashboard (simple web page or terminal), how dbt docs are indexed for search, cost limits per request.
- API keys live only in `.env`; `.env.example` lists the variable names.
- **Acceptance:** the question eval set and the alert eval set pass at a threshold agreed in the ADR (measured, with model and date); the SQL user provably cannot write; no alert rule is saved without approval (test); an approved rule fires on live prices while the simulator runs; the assistant runs from a clean clone with only an API key added to `.env`.

## M10 — AWS via Terraform
- `infra/terraform/`: S3 bucket(s) and catalog for the lakehouse; the rest stays local unless we decide otherwise (ADR).
- **Acceptance:** `terraform plan` clean. `apply` only with Jagdeep's explicit approval; cost estimate written first.

## M11 — Dashboard, CI and presentation polish
- Order entry API (`POST /orders` → `order.v1` on Kafka, order ids per participant), moved here from M8.
- Dashboard over gold models; GitHub Actions running `make test`.
- Final architecture diagram, demo script, measured numbers in README.
- **Acceptance:** CI green on `main`; demo runs end to end from a clean clone.
