.PHONY: init-dagster-home sync dev materialize test lint check-db check-http-audit

export DAGSTER_HOME ?= $(CURDIR)/dagster_home

init-dagster-home:
	mkdir -p "$(DAGSTER_HOME)"

sync:
	uv sync

dev: | init-dagster-home
	uv run dagster dev

materialize: | init-dagster-home
	uv run dagster asset materialize --select '*' -m grid_platform.definitions

test:
	uv run pytest -v

lint:
	uv run ruff check src tests

check-db:
	uv run python -c "import duckdb; con = duckdb.connect('data/warehouse/grid.duckdb', read_only=True); print('--- Energy-Charts ---'); print(con.sql('SELECT bidding_zone, delivery_date, COUNT(*) AS rows, ROUND(MIN(price_eur_mwh), 2) AS min_eur, ROUND(MAX(price_eur_mwh), 2) AS max_eur FROM raw.energy_charts_spot_prices GROUP BY ALL ORDER BY delivery_date').fetchdf().to_string(index=False)); print('\n--- eSett EXP14 ---'); print(con.sql('SELECT mba, delivery_date, COUNT(*) AS rows, ROUND(MIN(imbl_sales_price), 2) AS min_eur, ROUND(MAX(imbl_sales_price), 2) AS max_eur FROM raw.esett_imbalance_prices GROUP BY ALL ORDER BY delivery_date').fetchdf().to_string(index=False))"

check-http-audit:
	uv run python -c "import json; from pathlib import Path; files = sorted(Path('data/http_audit').rglob('*.jsonl')); print(f'{len(files)} audit file(s)'); [print(f.parent.name + '/' + f.name, [(e['method'], e['status_code'], e['elapsed_ms'], e['url']) for e in (json.loads(line) for line in f.read_text().splitlines() if line.strip())]) for f in files[-4:]]"
