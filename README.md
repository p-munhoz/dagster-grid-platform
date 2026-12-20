# Dagster Grid Platform (`dagster-in-production`)

Companion repository for the **Dagster in Production** series on [blog.pmunhoz.com](https://blog.pmunhoz.com).

The platform ingests and models **100% open, zero-auth European electricity and weather data** (Energy-Charts, eSett Open Data, Elexon BMRS XML, and Open-Meteo), plus a controllable local **Flaky Feed** service. Starting in Part 6, the codebase is organized around a declarative **Asset Factory** (`SourceSpec`), package **auto-discovery**, and **two independent gRPC code locations** (`market_ingestion` and `grid_analytics`).

## Series Progression

| Part | Tag / Branch | Topic |
|---|---|---|
| Part 1 | `part-01` / `part-01-first-assets` | Thinking in Assets: Idempotent `landing -> raw` (Energy-Charts + DuckDB) |
| Part 2 | `part-02` / `part-02-resources-observability` | Resources, Config, and Custom `HttpAuditResource` (+ eSett Open Data) |
| Part 3 | `part-03` / `part-03-partitions-backfills` | Partitions, IANA Timezones (DST), Publication Lag & Backfills (`EXP16`) |
| Part 4 | `part-04` / `part-04-quality-graph-assets` | `AssetCheck` Contracts, Bounded XML (`Elexon BMRS`), and `@graph_asset` (`Open-Meteo`) |
| Part 5 | `part-05` / `part-05-sensors-alerting` | Production Sensors (DB-Backed, No Cursor), Retries, Alerting & Fallbacks |
| Part 6 | `part-06` / `part-06-factories-code-locations` | Auto-Discovery, Declarative Asset Factories & Multi-Code Locations (gRPC) |
| Part 7 | `part-07` / `part-07-dagster-dbt-bridge` | Bridging Python Ingestion and Analytics with `dagster-dbt` |
| **Part 8** | `part-08` / `part-08-testing-cicd` | Testing Dagster & Securing CI/CD (AST Env Guardrails, BuildKit, GitHub Actions) |
| Part 9 | `part-09` *(upcoming)* | Operating the Control Plane (`dagster.yaml`, Concurrency, `event_logs`) |

## Quickstart (Part 6)

Run offline tests (covering the Asset Factory, package auto-discovery, global `AssetKey` uniqueness, and cross-location lineage):

```bash
uv sync
uv run pytest -v
```

Launch both code locations locally via `workspace.yaml` (no Docker needed):

```bash
make dev
```

Or boot the full Docker Compose stack including both **gRPC code location servers** (`:4000` and `:4001`):

```bash
make up
make check-grpc
make dev-grpc
```
