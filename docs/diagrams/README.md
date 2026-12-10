# Diagrams

Two pictures cover the whole project. Solid borders are built; dashed borders are planned, with the milestone in the title.

## The whole system

![vortex system](img/system.svg)

| Part | Code | Read more |
|---|---|---|
| Simulator | `simulator/` | [learn 09](../learn/09-order-simulator.md) |
| Kafka topics | `infra/docker/`, `make topics` | [ARCHITECTURE: Kafka topics](../ARCHITECTURE.md#kafka-topics), [learn 08](../learn/08-kafka-basics.md) |
| Matching engine | `engine/` | the engine picture below, [engine/README.md](../../engine/README.md) |
| Units | `config/symbols.yaml` | [ARCHITECTURE: Units](../ARCHITECTURE.md#units), ADR 0004 |
| Hot path (market data service, Redis) | `api/` | [learn 12](../learn/12-live-market-data.md), ADR 0017 |
| Bronze | `streaming/` | [learn 11](../learn/11-bronze-lakehouse.md), ADR 0016 |
| Silver | `streaming/` | [learn 14](../learn/14-silver-dedup-merge.md), ADR 0018 |
| Gold, Airflow, ClickHouse, AWS, dashboard | not built yet | [ROADMAP](../ROADMAP.md) M9 to M11 |

## Inside the engine

![vortex engine](img/engine.svg)

The file-by-file map is in [engine/README.md](../../engine/README.md); the layout is explained in ADR 0019.

## Redrawing

Both pictures are defined in [build/diagrams.py](build/diagrams.py): cards, arrows, colors and words. It uses only Python's standard library, so redrawing needs no download.

```bash
python3 docs/diagrams/build/diagrams.py
```

This rewrites `img/system.svg` and `img/engine.svg`. Open them in a browser to check nothing overlaps before committing.

The style comes from the kestrel project's clean diagrams: one idea per picture, cards with a title and a few plain lines, short straight arrows with labels beside them, dashed borders for planned parts.
