.PHONY: init-dagster-home sync dev materialize test lint check-db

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
	uv run python -c "import duckdb; con = duckdb.connect('data/warehouse/grid.duckdb', read_only=True); print(con.sql('SELECT bidding_zone, delivery_date, COUNT(*) AS rows, ROUND(MIN(price_eur_mwh), 2) AS min_eur, ROUND(MAX(price_eur_mwh), 2) AS max_eur FROM raw.energy_charts_spot_prices GROUP BY ALL ORDER BY delivery_date').fetchdf().to_string(index=False))"
