# Dagster Grid Platform (`dagster-in-production`)

Companion repository for the **Dagster in Production** series on [blog.pmunhoz.com](https://blog.pmunhoz.com).

The platform ingests and models **100% open, zero-auth European electricity and weather data** (Energy-Charts, eSett Open Data, Elexon BMRS XML, and Open-Meteo), plus a controllable local **Flaky Feed** service. It progresses across nine tagged commits from `uv` + DuckDB on a laptop to a complete production topology with `dagster-webserver`, `dagster-daemon`, two gRPC code locations, PostgreSQL 16, SeaweedFS S3, `dagster-dbt`, CI guardrails, and control-plane tuning.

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
| Part 8 | `part-08` / `part-08-testing-cicd` | Testing Dagster & Securing CI/CD (AST Env Guardrails, BuildKit, GitHub Actions) |
| **Part 9** | `part-09` / `part-09-production-ops` | Operating the Control Plane (`dagster.yaml`, Concurrency, K8s Reference, `event_logs`) |

## Quickstart (Part 9: Full Production Topology)

Run the full offline CI suite (Ruff, AST env-var audit, `dbt parse`, code-location loader, unit + integration tests):

```bash
uv sync
make ci
```

Boot the full 8-container production topology (`dagster-webserver` on `:3000`, `dagster-daemon`, `code-market-ingestion` on `:4000`, `code-grid-analytics` on `:4001`, PostgreSQL 16 with separate `grid_warehouse` & `dagster_control` DBs, SeaweedFS S3, Flaky Feed, and Webhook Receiver):

```bash
make up-prod
make check-grpc
make purge-event-logs-dry-run
```

Open the Dagster UI at `http://localhost:3000`, and tear down cleanly with `make down-prod`.
