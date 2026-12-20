import json
from pathlib import Path

import dagster as dg
import duckdb
import pytest

from grid_platform.assets import energy_charts


def _raw_payload_text(first_price: float) -> str:
    base_ts = 1796079600
    payload = {
        "license_info": "CC BY 4.0 (test fixture)",
        "unix_seconds": [base_ts + i * 900 for i in range(4)],
        "price": [first_price, 118.0, None, -5.25],
        "unit": "EUR / MWh",
        "deprecated": False,
    }
    return json.dumps(payload, separators=(",", ":")) + "\n"


def test_landing_preserves_revisions_and_raw_load_is_idempotent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GRID_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("GRID_TARGET_DATE", "2026-12-01")

    revisions = iter([_raw_payload_text(120.5), _raw_payload_text(125.0)])
    seen_bodies: list[str] = []

    def _fake_fetch(bidding_zone: str, delivery_date: str) -> str:
        body = next(revisions)
        seen_bodies.append(body)
        return body

    monkeypatch.setattr(energy_charts, "fetch_energy_charts_prices_raw", _fake_fetch)

    assets = [
        energy_charts.landing_energy_charts_spot_prices,
        energy_charts.raw_energy_charts_spot_prices,
    ]

    assert dg.materialize(assets).success
    assert dg.materialize(assets).success

    landing_dir = (
        tmp_path / "landing" / "energy_charts" / "spot_prices" / "bzn=FR" / "date=2026-12-01"
    )
    landing_files = sorted(landing_dir.glob("*.json"))
    assert len(landing_files) == 2
    assert landing_files[0].read_text(encoding="utf-8") == seen_bodies[0]
    assert landing_files[1].read_text(encoding="utf-8") == seen_bodies[1]

    db_path = tmp_path / "warehouse" / "grid.duckdb"
    with duckdb.connect(str(db_path), read_only=True) as con:
        rows = con.execute(
            """
            SELECT bidding_zone, delivery_date, price_eur_mwh, resolution_minutes
            FROM raw.energy_charts_spot_prices
            ORDER BY timestamp_utc
            """
        ).fetchall()

    assert len(rows) == 4
    assert rows[0][0] == "FR"
    assert str(rows[0][1]) == "2026-12-01"
    assert rows[0][2] == 125.0
    assert rows[2][2] is None
    assert rows[3][2] == -5.25
    assert rows[0][3] == 15


def test_resolve_target_date_defaults_from_dagster_run_timestamp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import UTC, datetime, timedelta

    from grid_platform.settings import PARIS_TZ, resolve_target_date

    monkeypatch.delenv("GRID_TARGET_DATE", raising=False)
    resolved: list[object] = []

    @dg.asset
    def _probe(context: dg.AssetExecutionContext) -> None:
        resolved.append(resolve_target_date(context))

    with dg.instance_for_test() as instance:
        assert dg.materialize([_probe], instance=instance).success

    expected_yesterday = (datetime.now(UTC).astimezone(PARIS_TZ) - timedelta(days=1)).date()
    assert resolved == [expected_yesterday]
