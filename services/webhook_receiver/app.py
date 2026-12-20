from datetime import UTC, datetime

from fastapi import FastAPI, Request

app = FastAPI(title="Alert Webhook Receiver", version="0.1.0")

_ALERTS: list[dict] = []


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "received_alerts": len(_ALERTS)}


@app.post("/alerts")
async def receive_alert(request: Request) -> dict:
    payload = await request.json()
    record = {
        "received_at_utc": datetime.now(UTC).isoformat(),
        "payload": payload,
    }
    _ALERTS.append(record)
    return {"status": "accepted", "index": len(_ALERTS) - 1}


@app.get("/alerts")
def list_alerts() -> dict:
    return {"count": len(_ALERTS), "alerts": list(_ALERTS)}


@app.delete("/alerts")
def clear_alerts() -> dict:
    cleared = len(_ALERTS)
    _ALERTS.clear()
    return {"cleared": cleared}
