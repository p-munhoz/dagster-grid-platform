from datetime import UTC, datetime, timedelta
from typing import Literal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI(title="Flaky Forecast Feed", version="0.1.0")

ModeName = Literal["ok", "fail_n_times", "always_fail", "rate_limit", "corrupt_schema"]


class ModeConfig(BaseModel):
    mode: ModeName = "ok"
    fail_count: int = 2
    runs: list[str] | None = None


_STATE: dict = {
    "mode": "ok",
    "fail_count": 2,
    "attempts_by_run": {},
    "runs": ["2026-11-23T00Z", "2026-11-23T06Z", "2026-11-23T12Z"],
}


def _generate_forecast_points(run_id: str, truncated: bool = False) -> list[dict]:
    # Parse YYYY-MM-DDTHHZ into a UTC anchor timestamp.
    base_dt = datetime.strptime(run_id, "%Y-%m-%dT%HZ").replace(tzinfo=UTC)
    horizon_hours = 6 if truncated else 24
    points = []
    for hour in range(horizon_hours):
        ts = base_dt + timedelta(hours=hour)
        points.append(
            {
                "timestamp_utc": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "forecast_load_mw": round(2400.0 + (hour % 8) * 65.5, 2),
                "forecast_price_eur_mwh": round(85.0 + abs(hour - 12) * 4.2, 2),
            }
        )
    return points


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "mode": _STATE["mode"]}


@app.get("/admin/mode")
def get_mode() -> dict:
    return {
        "mode": _STATE["mode"],
        "fail_count": _STATE["fail_count"],
        "runs": _STATE["runs"],
        "attempts_by_run": _STATE["attempts_by_run"],
    }


@app.post("/admin/mode")
def set_mode(cfg: ModeConfig) -> dict:
    _STATE["mode"] = cfg.mode
    _STATE["fail_count"] = cfg.fail_count
    _STATE["attempts_by_run"] = {}
    if cfg.runs is not None:
        _STATE["runs"] = cfg.runs
    return get_mode()


@app.get("/runs")
def list_runs() -> dict:
    return {"runs": list(_STATE["runs"])}


@app.get("/runs/{run_id}")
def get_run_forecast(run_id: str) -> dict:
    if run_id not in _STATE["runs"]:
        raise HTTPException(status_code=404, detail=f"Unknown forecast run_id: {run_id}")

    attempts = _STATE["attempts_by_run"].get(run_id, 0) + 1
    _STATE["attempts_by_run"][run_id] = attempts
    mode = _STATE["mode"]

    if mode == "always_fail":
        raise HTTPException(status_code=503, detail=f"Upstream outage for {run_id}")

    if mode == "rate_limit":
        raise HTTPException(status_code=429, detail=f"Rate limit exceeded for {run_id}")

    if mode == "fail_n_times" and attempts <= _STATE["fail_count"]:
        raise HTTPException(
            status_code=503,
            detail=f"Transient error {attempts}/{_STATE['fail_count']} for {run_id}",
        )

    if mode == "corrupt_schema":
        return {
            "forecast_run_id": run_id,
            "site": "stockholm",
            "points": _generate_forecast_points(run_id, truncated=True),
        }

    return {
        "forecast_run_id": run_id,
        "site": "stockholm",
        "points": _generate_forecast_points(run_id, truncated=False),
    }
