.PHONY: init-dagster-home sync dev test lint materialize-dst backfill-autumn materialize-exp16 check-db check-http-audit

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

check-db:
	uv run python -c "import duckdb; con = duckdb.connect('data/warehouse/grid.duckdb', read_only=True); print('--- Energy-Charts ---'); print(con.sql('SELECT bidding_zone, delivery_date, COUNT(*) AS rows, ROUND(MIN(price_eur_mwh), 2) AS min_eur, ROUND(MAX(price_eur_mwh), 2) AS max_eur FROM raw.energy_charts_spot_prices GROUP BY ALL ORDER BY delivery_date').fetchdf().to_string(index=False)); print('\n--- eSett EXP14 ---'); print(con.sql('SELECT mba, delivery_date, COUNT(*) AS rows, ROUND(MIN(imbl_sales_price), 2) AS min_eur, ROUND(MAX(imbl_sales_price), 2) AS max_eur FROM raw.esett_imbalance_prices GROUP BY ALL ORDER BY delivery_date').fetchdf().to_string(index=False)); print('\n--- eSett EXP16 ---'); print(con.sql('SELECT mba, delivery_date, COUNT(*) AS rows, ROUND(AVG(wind), 1) AS avg_wind_mw, ROUND(AVG(total), 1) AS avg_total_mw FROM raw.esett_production_volumes GROUP BY ALL ORDER BY delivery_date').fetchdf().to_string(index=False))"

check-http-audit:
	uv run python -c "import json; from pathlib import Path; files = sorted(Path('data/http_audit').rglob('*.jsonl')); print(f'{len(files)} audit file(s)'); [print(f.parent.name + '/' + f.name, [(e['method'], e['status_code'], e['elapsed_ms'], e['url']) for e in (json.loads(line) for line in f.read_text().splitlines() if line.strip())]) for f in files[-6:]]"
