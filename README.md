# Dagster Grid Platform (`dagster-in-production`)

Companion repository for the **Dagster in Production** series on [blog.pmunhoz.com](https://blog.pmunhoz.com).

The platform ingests and models **100% open, zero-auth European electricity and weather data** (Energy-Charts, eSett Open Data, Elexon BMRS XML, and Open-Meteo), plus a controllable local **Flaky Feed** service from Part 5 onward to test retries, self-healing sensors, alerting, and fallbacks deterministically.

## Series Progression

| Part | Tag / Branch | Topic |
|---|---|---|
| Part 1 | `part-01` / `part-01-first-assets` | Thinking in Assets: Idempotent `landing -> raw` (Energy-Charts + DuckDB) |
| Part 2 | `part-02` / `part-02-resources-observability` | Resources, Config, and Custom `HttpAuditResource` (+ eSett Open Data) |
| Part 3 | `part-03` / `part-03-partitions-backfills` | Partitions, IANA Timezones (DST), Publication Lag & Backfills (`EXP16`) |
| Part 4 | `part-04` / `part-04-quality-graph-assets` | `AssetCheck` Contracts, Bounded XML (`Elexon BMRS`), and `@graph_asset` (`Open-Meteo`) |
| **Part 5** | `part-05` / `part-05-sensors-alerting` | Production Sensors (DB-Backed, No Cursor), Retries, Alerting & Fallbacks (Docker Compose + Postgres + SeaweedFS S3) |
| Part 6 | `part-06` *(upcoming)* | Auto-Discovery, Declarative Asset Factories & Multi-Code Locations |
| Part 7 | `part-07` *(upcoming)* | Bridging Python Ingestion and Analytics with `dagster-dbt` |
| Part 8 | `part-08` *(upcoming)* | Testing Dagster & Securing CI/CD |
| Part 9 | `part-09` *(upcoming)* | Operating the Control Plane (`dagster.yaml`, Concurrency, `event_logs`) |

## Quickstart (Part 5)

Requires [uv](https://docs.astral.sh/uv/), Python 3.12, and Docker Compose (for the PostgreSQL + SeaweedFS S3 + Flaky Feed + Webhook Receiver stack). Offline tests run without Docker:

```bash
uv sync
uv run pytest -v
```

Start the Docker Compose infrastructure and run Dagster against **SeaweedFS S3** and **PostgreSQL**:

```bash
make up
make dev-docker
```

Simulate upstream failures and inspect the resulting retries, fallback runs, and webhook alerts:

```bash
make flake-fail-twice   # RetryPolicy(max_retries=2) recovers silently
make flake-corrupt      # Blocking AssetCheck fails -> immediate alert
make flake-down         # 3 consecutive failures -> CRITICAL alert + Open-Meteo fallback
make check-alerts
make check-pg
make check-s3
```
