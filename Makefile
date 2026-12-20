.PHONY: init-dagster-home sync dev dev-workspace dev-docker dev-grpc up down up-prod stop-prod reset-prod down-prod purge-event-logs-dry-run test test-unit test-integration lint ci check-env-vars check-code-locations dbt-parse materialize-dbt check-grpc materialize-dst backfill-autumn materialize-exp16 materialize-part4 flake-ok flake-fail-twice flake-down flake-corrupt check-db check-pg check-s3 check-alerts check-http-audit

export DAGSTER_HOME ?= $(CURDIR)/dagster_home

init-dagster-home:
	mkdir -p "$(DAGSTER_HOME)"

sync:
	uv sync

dev: | init-dagster-home
	uv run dagster dev -w workspace.yaml

dev-workspace: | init-dagster-home
	uv run dagster dev -w workspace.yaml

dev-docker: | init-dagster-home
	GRID_STORAGE_BACKEND=s3 GRID_WAREHOUSE_BACKEND=postgres uv run dagster dev -w workspace.yaml

dev-grpc: | init-dagster-home
	uv run dagster-webserver -w workspace.grpc.yaml -h 0.0.0.0 -p 3000

up:
	docker compose up -d --build --wait

down:
	docker compose down -v

up-prod:
	docker compose -f docker-compose.prod.yml up -d --build --wait

stop-prod:
	docker compose -f docker-compose.prod.yml down

reset-prod:
	docker compose -f docker-compose.prod.yml down -v

down-prod: reset-prod

purge-event-logs-dry-run:
	uv run python scripts/purge_event_logs.py --older-than-days 90

test:
	uv run pytest -v

test-unit:
	uv run pytest tests/unit -v

test-integration:
	uv run pytest tests/integration -v

lint:
	uv run ruff check src tests services scripts

check-env-vars:
	uv run python scripts/check_env_vars.py

check-code-locations:
	uv run python scripts/check_code_locations.py

ci: lint check-env-vars dbt-parse check-code-locations test-unit test-integration

dbt-parse:
	uv run dbt parse --project-dir dbt_grid --profiles-dir dbt_grid

materialize-dbt: | init-dagster-home
	uv run dagster asset materialize --select 'stg_energy_charts_spot_prices,stg_esett_imbalance_prices,stg_esett_production_volumes,stg_open_meteo_weather,mart_european_grid_daily' -m grid_platform.definitions

check-grpc:
	uv run dagster api grpc-health-check -h localhost -p 4000
	uv run dagster api grpc-health-check -h localhost -p 4001

flake-ok:
	curl -sf -X POST http://localhost:8001/admin/mode -H 'Content-Type: application/json' -d '{"mode":"ok","runs":["2026-11-23T00Z","2026-11-23T06Z","2026-11-23T12Z"]}' && echo

flake-fail-twice:
	curl -sf -X POST http://localhost:8001/admin/mode -H 'Content-Type: application/json' -d '{"mode":"fail_n_times","fail_count":2,"runs":["2026-11-23T00Z"]}' && echo

flake-down:
	curl -sf -X POST http://localhost:8001/admin/mode -H 'Content-Type: application/json' -d '{"mode":"always_fail","runs":["2026-11-23T00Z","2026-11-23T06Z"]}' && echo

flake-corrupt:
	curl -sf -X POST http://localhost:8001/admin/mode -H 'Content-Type: application/json' -d '{"mode":"corrupt_schema","runs":["2026-11-23T00Z","2026-11-23T12Z"]}' && echo

materialize-dst: | init-dagster-home
	uv run dagster asset materialize --select 'landing_energy_charts_spot_prices,raw_energy_charts_spot_prices' --partition 'FR|2026-03-29' -m grid_platform.definitions
	uv run dagster asset materialize --select 'landing_energy_charts_spot_prices,raw_energy_charts_spot_prices' --partition 'FR|2026-10-25' -m grid_platform.definitions
	uv run dagster asset materialize --select 'landing_esett_imbalance_prices,raw_esett_imbalance_prices' --partition '2026-10-25|FI' -m grid_platform.definitions

backfill-autumn: | init-dagster-home
	uv run dagster asset materialize --select 'landing_energy_charts_spot_prices,raw_energy_charts_spot_prices' --partition-range 'FR|2026-10-24...FR|2026-10-26' -m grid_platform.definitions

materialize-exp16: | init-dagster-home
	uv run dagster asset materialize --select 'landing_esett_production_volumes,raw_esett_production_volumes' --partition '2026-11-23|FI' -m grid_platform.definitions

materialize-part4: | init-dagster-home
	uv run dagster asset materialize --select 'landing_elexon_generation,raw_elexon_generation' --partition '2026-12-06' -m grid_platform.definitions
	uv run dagster asset materialize --select 'landing_open_meteo_weather,raw_open_meteo_weather' --partition '2026-11-23|stockholm' -m grid_platform.definitions
	uv run dagster asset materialize --select 'landing_esett_production_volumes,raw_esett_production_volumes' --partition '2026-11-23|SE3' -m grid_platform.definitions
	uv run dagster asset materialize --select 'sweden_temp_vs_generation_daily' --partition '2026-11-23' -m grid_platform.definitions

check-db:
	uv run python -c "import duckdb; con = duckdb.connect('data/warehouse/grid.duckdb', read_only=True); tables = [r[0] + '.' + r[1] for r in con.execute(\"SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema IN ('raw', 'analytics', 'ops') ORDER BY 1, 2\").fetchall()]; print('Tables:', tables); [print(f'\n--- {t} ---\n' + con.sql(f'SELECT * FROM {t} LIMIT 5').fetchdf().to_string(index=False)) for t in tables]"

check-pg:
	uv run python -c "import psycopg; con = psycopg.connect('host=localhost port=5439 dbname=grid_warehouse user=grid password=grid'); cur = con.cursor(); cur.execute(\"SELECT table_schema || '.' || table_name FROM information_schema.tables WHERE table_schema IN ('raw', 'analytics', 'ops') ORDER BY 1\"); tables = [r[0] for r in cur.fetchall()]; print('Postgres tables:', tables); [print(f'\n--- {t} ---', cur.execute(f'SELECT COUNT(*) FROM {t}').fetchone()[0], 'rows') for t in tables]"

check-s3:
	uv run python -c "from grid_platform.resources.storage import S3StorageResource; s3 = S3StorageResource(); client = s3.create_s3_client(); keys = s3._list_keys(client, ''); print(f'{len(keys)} object(s) in s3://{s3.bucket}'); [print(' ', k) for k in keys[:20]]"

check-alerts:
	curl -sf http://localhost:8002/alerts && echo

check-http-audit:
	uv run python -c "import json; from pathlib import Path; files = sorted(Path('data/http_audit').rglob('*.jsonl')); print(f'{len(files)} audit file(s)'); [print(f.parent.name + '/' + f.name, [(e['method'], e['status_code'], e['elapsed_ms'], e['url']) for e in (json.loads(line) for line in f.read_text().splitlines() if line.strip())]) for f in files[-6:]]"
