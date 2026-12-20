from datetime import date
from pathlib import Path

import dagster as dg
import duckdb
import pandas as pd
import pytest
from dagster_dbt import DbtCliResource

from grid_platform.assets.dbt import (
    GridDbtTranslator,
    dbt_project,
    grid_dbt_assets,
)
from grid_platform.assets.energy_charts import CREATE_SPOT_PRICES_SQL, SPOT_PRICES_COLUMNS
from grid_platform.assets.esett import (
    CREATE_ESETT_PRICES_SQL,
    CREATE_ESETT_VOLUMES_SQL,
    ESETT_PRICES_COLUMNS,
    ESETT_VOLUMES_COLUMNS,
)
from grid_platform.assets.open_meteo import CREATE_OPEN_METEO_SQL, OPEN_METEO_COLUMNS
from grid_platform.definitions import defs as merged_defs
from grid_platform.resources.warehouse import DuckDBWarehouseResource


def test_dbt_translator_maps_sources_enables_eager_automation_and_rejects_unknown() -> None:
    translator = GridDbtTranslator()

    assert translator.get_asset_key(
        {"resource_type": "source", "source_name": "raw", "name": "energy_charts_spot_prices"}
    ) == dg.AssetKey("raw_energy_charts_spot_prices")
    assert translator.get_asset_key(
        {"resource_type": "source", "source_name": "raw", "name": "open_meteo_hourly_weather"}
    ) == dg.AssetKey("raw_open_meteo_weather")

    with pytest.raises(ValueError, match="Unmapped dbt raw source 'typo_table'"):
        translator.get_asset_key(
            {"resource_type": "source", "source_name": "raw", "name": "typo_table"}
        )

    # Full lineage graph links market_ingestion Python assets -> dbt staging -> dbt mart.
    graph = merged_defs.resolve_asset_graph()
    assert graph.get(dg.AssetKey("stg_energy_charts_spot_prices")).parent_keys == {
        dg.AssetKey("raw_energy_charts_spot_prices")
    }
    assert graph.get(dg.AssetKey("mart_european_grid_daily")).parent_keys == {
        dg.AssetKey("stg_energy_charts_spot_prices"),
        dg.AssetKey("stg_esett_imbalance_prices"),
        dg.AssetKey("stg_esett_production_volumes"),
        dg.AssetKey("stg_open_meteo_weather"),
    }

    # Staging models drop ~any_deps_missing() (partitioned raw_* parents), while marts use
    # plain eager() so the mart waits until every unpartitioned staging view exists.
    staging_condition = dg.AutomationCondition.eager().without(
        ~dg.AutomationCondition.any_deps_missing()
    )
    for key in grid_dbt_assets.keys:
        expected = (
            staging_condition
            if key.to_user_string().startswith("stg_")
            else dg.AutomationCondition.eager()
        )
        assert grid_dbt_assets.specs_by_key[key].automation_condition == expected

    # dbt schema tests on mart_european_grid_daily surface as Dagster AssetChecks.
    check_keys = {spec.name for spec in grid_dbt_assets.check_specs}
    assert any("not_null_mart_european_grid_daily_delivery_date" in name for name in check_keys)
    assert any("unique_mart_european_grid_daily_delivery_date" in name for name in check_keys)


def test_dbt_automation_condition_triggers_staging_without_premature_mart() -> None:
    with dg.instance_for_test() as instance:
        r0 = dg.evaluate_automation_conditions(defs=merged_defs, instance=instance)
        assert r0.get_num_requested(dg.AssetKey("stg_energy_charts_spot_prices")) == 0
        assert r0.get_num_requested(dg.AssetKey("mart_european_grid_daily")) == 0

        # Only spot prices land: staging triggers, mart must NOT trigger while 3 staging views
        # are still missing.
        instance.report_runless_asset_event(
            dg.AssetMaterialization(
                asset_key=dg.AssetKey("raw_energy_charts_spot_prices"),
                partition="FR|2026-11-23",
            )
        )
        r1 = dg.evaluate_automation_conditions(
            defs=merged_defs, instance=instance, cursor=r0.cursor
        )
        assert r1.get_num_requested(dg.AssetKey("stg_energy_charts_spot_prices")) == 1
        assert r1.get_num_requested(dg.AssetKey("mart_european_grid_daily")) == 0

        # Once stg_energy_charts_spot_prices materializes and the remaining 3 raw_* sources land,
        # all remaining staging views AND mart_european_grid_daily are requested together.
        instance.report_runless_asset_event(
            dg.AssetMaterialization(asset_key=dg.AssetKey("stg_energy_charts_spot_prices"))
        )
        for key_name, part_key in (
            ("raw_esett_imbalance_prices", "2026-11-23|SE3"),
            ("raw_esett_production_volumes", "2026-11-23|SE3"),
            ("raw_open_meteo_weather", "2026-11-23|stockholm"),
        ):
            instance.report_runless_asset_event(
                dg.AssetMaterialization(asset_key=dg.AssetKey(key_name), partition=part_key)
            )
        r2 = dg.evaluate_automation_conditions(
            defs=merged_defs, instance=instance, cursor=r1.cursor
        )
        assert r2.get_num_requested(dg.AssetKey("stg_esett_imbalance_prices")) == 1
        assert r2.get_num_requested(dg.AssetKey("stg_esett_production_volumes")) == 1
        assert r2.get_num_requested(dg.AssetKey("stg_open_meteo_weather")) == 1
        assert r2.get_num_requested(dg.AssetKey("mart_european_grid_daily")) == 1


def test_dbt_build_end_to_end_on_duckdb_warehouse(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = tmp_path / "warehouse" / "grid.duckdb"
    warehouse = DuckDBWarehouseResource(db_path=str(db_path))
    now_utc = pd.Timestamp("2026-12-07T08:00:00Z")
    ts_utc = pd.Timestamp("2026-11-23T10:00:00Z")
    d = date(2026, 11, 23)

    warehouse.replace_slice(
        schema="raw",
        table="energy_charts_spot_prices",
        create_table_sql=CREATE_SPOT_PRICES_SQL,
        delete_where_sql="bidding_zone = ? AND delivery_date = ?",
        delete_params=["FR", d],
        columns=SPOT_PRICES_COLUMNS,
        df=pd.DataFrame(
            [
                {
                    "bidding_zone": "FR",
                    "delivery_date": d,
                    "timestamp_utc": ts_utc,
                    "price_eur_mwh": 110.5,
                    "resolution_minutes": 15,
                    "ingested_at_utc": now_utc,
                }
            ]
        ),
    )
    warehouse.replace_slice(
        schema="raw",
        table="esett_imbalance_prices",
        create_table_sql=CREATE_ESETT_PRICES_SQL,
        delete_where_sql="mba = ? AND delivery_date = ?",
        delete_params=["SE3", d],
        columns=ESETT_PRICES_COLUMNS,
        df=pd.DataFrame(
            [
                {
                    "mba": "SE3",
                    "delivery_date": d,
                    "timestamp_utc": ts_utc,
                    "imbl_sales_price": 12.25,
                    "imbl_purchase_price": 12.25,
                    "up_reg_price": 40.0,
                    "down_reg_price": 10.0,
                    "main_dir_reg_power_per_mba": -1.0,
                    "imbl_spot_difference_price": -5.0,
                    "up_reg_price_frr_a": 18.0,
                    "down_reg_price_frr_a": 5.0,
                    "value_of_avoided_activation": None,
                    "incentivising_component": None,
                    "ingested_at_utc": now_utc,
                }
            ]
        ),
    )
    warehouse.replace_slice(
        schema="raw",
        table="esett_production_volumes",
        create_table_sql=CREATE_ESETT_VOLUMES_SQL,
        delete_where_sql="mba = ? AND delivery_date = ?",
        delete_params=["SE3", d],
        columns=ESETT_VOLUMES_COLUMNS,
        df=pd.DataFrame(
            [
                {
                    "mba": "SE3",
                    "delivery_date": d,
                    "timestamp_utc": ts_utc,
                    "bio": 100.0,
                    "hydro": 800.0,
                    "nuclear": 1000.0,
                    "other": 50.0,
                    "solar": 0.0,
                    "thermal": 150.0,
                    "wind": 350.0,
                    "wind_offshore": None,
                    "total": 2450.0,
                    "ingested_at_utc": now_utc,
                }
            ]
        ),
    )
    warehouse.replace_slice(
        schema="raw",
        table="open_meteo_hourly_weather",
        create_table_sql=CREATE_OPEN_METEO_SQL,
        delete_where_sql="site = ? AND delivery_date = ?",
        delete_params=["stockholm", d],
        columns=OPEN_METEO_COLUMNS,
        df=pd.DataFrame(
            [
                {
                    "site": "stockholm",
                    "delivery_date": d,
                    "timestamp_utc": ts_utc,
                    "temperature_2m_c": 1.5,
                    "relative_humidity_2m_pct": 85.0,
                    "wind_speed_10m_kmh": 14.0,
                    "surface_pressure_hpa": 1011.2,
                    "ingested_at_utc": now_utc,
                }
            ]
        ),
    )

    monkeypatch.setenv("DBT_TARGET", "duckdb")
    monkeypatch.setenv("DBT_DUCKDB_PATH", str(db_path))

    result = dg.materialize(
        [grid_dbt_assets],
        resources={"dbt": DbtCliResource(project_dir=dbt_project, target="duckdb")},
    )
    assert result.success
    check_evals = result.get_asset_check_evaluations()
    assert len(check_evals) == 2
    assert all(ev.passed for ev in check_evals)

    with duckdb.connect(str(db_path), read_only=True) as con:
        row = con.execute(
            """
            SELECT
                CAST(delivery_date AS VARCHAR),
                fr_avg_spot_eur_mwh,
                se3_avg_imbl_eur_mwh,
                se3_avg_total_mw,
                stockholm_avg_temp_2m_c
            FROM analytics.mart_european_grid_daily
            """
        ).fetchone()
    assert row == ("2026-11-23", 110.5, 12.25, 2450.0, 1.5)
