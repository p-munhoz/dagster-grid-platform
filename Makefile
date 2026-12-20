.PHONY: init-dagster-home sync dev test lint materialize-dst backfill-autumn materialize-exp16 materialize-part4 check-db check-http-audit

export DAGSTER_HOME ?= $(CURDIR)/dagster_home

init-dagster-home:
	mkdir -p "$(DAGSTER_HOME)"

sync:
	uv sync

dev: | init-dagster-home
	uv run dagster dev

test:
	uv run pytest -v

lint:
	uv run ruff check src tests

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
	uv run python -c "import duckdb; con = duckdb.connect('data/warehouse/grid.duckdb', read_only=True); tables = [r[0] + '.' + r[1] for r in con.execute(\"SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema IN ('raw', 'analytics') ORDER BY 1, 2\").fetchall()]; print('Tables:', tables); [print(f'\n--- {t} ---\n' + con.sql(f'SELECT * FROM {t} LIMIT 5').fetchdf().to_string(index=False)) for t in tables]"

check-http-audit:
	uv run python -c "import json; from pathlib import Path; files = sorted(Path('data/http_audit').rglob('*.jsonl')); print(f'{len(files)} audit file(s)'); [print(f.parent.name + '/' + f.name, [(e['method'], e['status_code'], e['elapsed_ms'], e['url']) for e in (json.loads(line) for line in f.read_text().splitlines() if line.strip())]) for f in files[-6:]]"
