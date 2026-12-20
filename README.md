# Dagster Grid Platform (`dagster-in-production`)

Companion repository for the **Dagster in Production** series on [blog.pmunhoz.com](https://blog.pmunhoz.com).

The platform ingests and models **100% open, zero-auth European electricity and weather data** (Energy-Charts, eSett Open Data, Elexon BMRS XML, and Open-Meteo). It uses a two-layer ingestion model (**`landing`** verbatim snapshots on object storage -> **`raw`** typed warehouse tables) that feeds downstream analytics and dbt models in later parts.

## Series Progression

| Part | Tag / Branch | Topic |
|---|---|---|
| Part 1 | `part-01` / `part-01-first-assets` | Thinking in Assets: Idempotent `landing -> raw` (Energy-Charts + DuckDB) |
| Part 2 | `part-02` / `part-02-resources-observability` | Resources, Config, and Custom `HttpAuditResource` (+ eSett Open Data) |
| **Part 3** | `part-03` / `part-03-partitions-backfills` | Partitions, IANA Timezones (DST), Publication Lag & Backfills (`EXP16`) |
| Part 4 | `part-04` *(upcoming)* | `AssetCheck` Contracts, Bounded XML (`Elexon BMRS`), and `@graph_asset` (`Open-Meteo`) |
| Part 5 | `part-05` *(upcoming)* | Production Sensors (DB-Backed, No Cursor), Retries, Alerting & Fallbacks |
| Part 6 | `part-06` *(upcoming)* | Auto-Discovery, Declarative Asset Factories & Multi-Code Locations |
| Part 7 | `part-07` *(upcoming)* | Bridging Python Ingestion and Analytics with `dagster-dbt` |
| Part 8 | `part-08` *(upcoming)* | Testing Dagster & Securing CI/CD |
| Part 9 | `part-09` *(upcoming)* | Operating the Control Plane (`dagster.yaml`, Concurrency, `event_logs`) |

## Quickstart (Part 3)

Requires [uv](https://docs.astral.sh/uv/) and Python 3.12. No API keys or Docker required for Parts 1 to 4.

```bash
uv sync
uv run pytest -v
```

Materialize DST transition days (92 and 100 intervals), run a single-run backfill across three days in one HTTP call, and fetch lagged `eSett EXP16` production volumes:

```bash
make materialize-dst
make backfill-autumn
make materialize-exp16
make check-db
```
