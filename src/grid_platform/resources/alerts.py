import uuid
from datetime import UTC, datetime
from typing import Any

import dagster as dg
import httpx

from grid_platform.resources.warehouse import BaseWarehouseResource

CREATE_ALERTS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS ops.pipeline_alerts (
    alert_id VARCHAR PRIMARY KEY,
    created_at_utc TIMESTAMPTZ NOT NULL,
    run_id VARCHAR NOT NULL,
    job_name VARCHAR NOT NULL,
    partition_key VARCHAR,
    alert_type VARCHAR NOT NULL,
    severity VARCHAR NOT NULL,
    message VARCHAR NOT NULL,
    run_url VARCHAR NOT NULL,
    webhook_delivered BOOLEAN NOT NULL
)
"""


class AlertWebhookResource(dg.ConfigurableResource):
    """Dispatches structured alert cards to a webhook and logs them into ops.pipeline_alerts."""

    webhook_url: str = "http://localhost:8002/alerts"
    dagster_ui_url: str = "http://localhost:3000"
    enabled: bool = True
    timeout_seconds: float = 10.0

    def create_transport(self) -> httpx.BaseTransport:
        return httpx.HTTPTransport()

    def build_run_url(self, run_id: str) -> str:
        return f"{self.dagster_ui_url.rstrip('/')}/runs/{run_id}"

    def dispatch_webhook(self, card: dict[str, Any]) -> bool:
        if not self.enabled or not self.webhook_url:
            return False
        with httpx.Client(
            transport=self.create_transport(),
            timeout=self.timeout_seconds,
        ) as client:
            response = client.post(self.webhook_url, json=card)
            response.raise_for_status()
        return True

    def record_and_send_alert(
        self,
        warehouse: BaseWarehouseResource,
        run_id: str,
        job_name: str,
        partition_key: str | None,
        alert_type: str,
        severity: str,
        message: str,
        extra: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        alert_id = str(uuid.uuid4())
        created_at_utc = datetime.now(UTC)
        run_url = self.build_run_url(run_id)

        card: dict[str, Any] = {
            "alert_id": alert_id,
            "created_at_utc": created_at_utc.isoformat(),
            "run_id": run_id,
            "job_name": job_name,
            "partition_key": partition_key,
            "alert_type": alert_type,
            "severity": severity,
            "message": message,
            "run_url": run_url,
            **(extra or {}),
        }

        delivered = False
        try:
            delivered = self.dispatch_webhook(card)
        except Exception:
            delivered = False

        warehouse.execute("CREATE SCHEMA IF NOT EXISTS ops")
        warehouse.execute(CREATE_ALERTS_TABLE_SQL)
        warehouse.execute(
            """
            INSERT INTO ops.pipeline_alerts (
                alert_id,
                created_at_utc,
                run_id,
                job_name,
                partition_key,
                alert_type,
                severity,
                message,
                run_url,
                webhook_delivered
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                alert_id,
                created_at_utc,
                run_id,
                job_name,
                partition_key,
                alert_type,
                severity,
                message,
                run_url,
                delivered,
            ],
        )

        return {**card, "webhook_delivered": delivered}
