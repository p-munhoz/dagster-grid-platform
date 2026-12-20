import io
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import dagster as dg
import duckdb
import httpx
from botocore.exceptions import ClientError

from grid_platform.assets.flaky_feed import landing_flaky_forecast, raw_flaky_forecast
from grid_platform.partitions import FLAKY_RUN_PARTITIONS
from grid_platform.resources.alerts import AlertWebhookResource
from grid_platform.resources.flaky_feed import FlakyFeedClientResource
from grid_platform.resources.http_audit import HttpAuditResource
from grid_platform.resources.storage import LocalStorageResource, S3StorageResource
from grid_platform.resources.warehouse import DuckDBWarehouseResource
from grid_platform.sensors import (
    flaky_feed_db_sensor,
    flaky_feed_fallback_sensor,
    flaky_feed_ingestion_job,
    pipeline_failure_alert_sensor,
)


class _FakeS3Client:
    """Minimal in-memory boto3 S3 client stub for offline unit testing."""

    def __init__(self) -> None:
        self.buckets: set[str] = set()
        self.objects: dict[tuple[str, str], bytes] = {}

    def head_bucket(self, Bucket: str) -> dict:
        if Bucket not in self.buckets:
            raise ClientError({"Error": {"Code": "404", "Message": "Not Found"}}, "HeadBucket")
        return {}

    def create_bucket(self, Bucket: str) -> dict:
        self.buckets.add(Bucket)
        return {}

    def put_object(self, Bucket: str, Key: str, Body: bytes, **_kwargs: Any) -> dict:
        self.objects[(Bucket, Key)] = Body
        return {}

    def list_objects_v2(self, Bucket: str, Prefix: str = "", **_kwargs: Any) -> dict:
        matches = [
            {"Key": key}
            for (bucket, key) in sorted(self.objects.keys())
            if bucket == Bucket and key.startswith(Prefix)
        ]
        return {"Contents": matches, "IsTruncated": False}

    def get_object(self, Bucket: str, Key: str) -> dict:
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}


def _forecast_payload(run_id: str, hours: int = 24) -> str:
    base_dt = datetime.strptime(run_id, "%Y-%m-%dT%HZ").replace(tzinfo=UTC)
    points = [
        {
            "timestamp_utc": (base_dt + timedelta(hours=h)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "forecast_load_mw": round(2400.0 + h * 15.0, 2),
            "forecast_price_eur_mwh": 92.5,
        }
        for h in range(hours)
    ]
    return json.dumps({"forecast_run_id": run_id, "site": "stockholm", "points": points})


def test_s3_storage_resource_roundtrip_chunks_override_and_streaming() -> None:
    fake_client = _FakeS3Client()

    class _TestS3Storage(S3StorageResource):
        def create_s3_client(self) -> Any:
            return fake_client

    storage = _TestS3Storage(bucket="test-bucket")
    t1 = datetime(2026, 12, 7, 10, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 7, 10, 5, 0, tzinfo=UTC)

    chunk_uri = storage.write_landing_chunk_text(
        source="energy_charts",
        dataset="spot_prices",
        scope_key="bzn=FR",
        start_date=date(2026, 10, 24),
        end_date=date(2026, 10, 26),
        raw_body='{"source":"chunk"}',
        fetched_at_utc=t1,
    )
    assert chunk_uri.startswith("s3://test-bucket/landing/energy_charts/spot_prices/bzn=FR/chunks/")

    _, fetched_chunk, body_chunk = storage.read_latest_landing_text(
        "energy_charts", "spot_prices", "bzn=FR", date(2026, 10, 25)
    )
    assert body_chunk == '{"source":"chunk"}'
    assert fetched_chunk == t1

    # Newer single-day snapshot overrides the earlier chunk for 2026-10-25.
    storage.write_landing_text(
        source="energy_charts",
        dataset="spot_prices",
        scope_key="bzn=FR",
        delivery_date=date(2026, 10, 25),
        raw_body='{"source":"single-day"}',
        fetched_at_utc=t2,
    )
    _, fetched_single, body_single = storage.read_latest_landing_text(
        "energy_charts", "spot_prices", "bzn=FR", date(2026, 10, 25)
    )
    assert body_single == '{"source":"single-day"}'
    assert fetched_single == t2

    # Streaming XML works through open_latest_landing_stream.
    storage.write_landing_text(
        source="elexon",
        dataset="fuelhh",
        scope_key="country=GB",
        delivery_date=date(2026, 12, 6),
        raw_body="<Data><Item/></Data>",
        fetched_at_utc=t2,
        extension="xml",
    )
    with storage.open_latest_landing_stream(
        "elexon", "fuelhh", "country=GB", date(2026, 12, 6), extension="xml"
    ) as (name, ts, stream):
        assert name.endswith(".xml")
        assert ts == t2
        assert stream.read() == b"<Data><Item/></Data>"

    audit_uri = storage.write_http_audit_jsonl("run1", "20261207T100500000000Z", [{"ok": True}])
    assert audit_uri == "s3://test-bucket/http_audit/run_id=run1/20261207T100500000000Z.jsonl"


def test_flaky_feed_retries_recover_and_blocking_check_preserves_good_rows(
    tmp_path: Path,
) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))
    call_count = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        call_count += 1
        # Fail first 2 calls with 503 -> RetryPolicy(max_retries=2) recovers on attempt 3.
        if call_count <= 2:
            return httpx.Response(503, json={"detail": "transient outage"})
        if call_count == 3:
            return httpx.Response(200, text=_forecast_payload("2026-11-23T00Z", hours=24))
        # 4th call returns truncated 6-hour payload -> blocking check must keep prior 24 rows.
        return httpx.Response(200, text=_forecast_payload("2026-11-23T00Z", hours=6))

    class _MockHttpAudit(HttpAuditResource):
        def create_base_transport(self) -> httpx.BaseTransport:
            return httpx.MockTransport(_handler)

    flaky_client = FlakyFeedClientResource(http_audit=_MockHttpAudit(storage=storage))
    resources = {"storage": storage, "warehouse": warehouse, "flaky_feed": flaky_client}
    assets = [landing_flaky_forecast, raw_flaky_forecast]

    with dg.instance_for_test() as instance:
        instance.add_dynamic_partitions(FLAKY_RUN_PARTITIONS.name, ["2026-11-23T00Z"])
        # Use in-process execution so RetryPolicy executes all 3 attempts in one materialize call.
        res_ok = dg.materialize(
            assets,
            resources=resources,
            partition_key="2026-11-23T00Z",
            instance=instance,
        )
        assert res_ok.success
        assert call_count == 3

        res_corrupt = dg.materialize(
            assets,
            resources=resources,
            partition_key="2026-11-23T00Z",
            instance=instance,
            raise_on_error=False,
        )
        assert not res_corrupt.success
        assert any(
            e.check_name == "flaky_forecast_expected_hours" and not e.passed
            for e in res_corrupt.get_asset_check_evaluations()
        )

    with duckdb.connect(str(warehouse.resolved_path()), read_only=True) as con:
        count = con.execute(
            "SELECT COUNT(*) FROM raw.flaky_forecasts WHERE forecast_run_id = '2026-11-23T00Z'"
        ).fetchone()[0]
    assert count == 24


def test_db_backed_sensor_diffs_warehouse_skips_in_flight_and_caps_attempts(
    tmp_path: Path,
) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))
    available = ["2026-11-23T00Z", "2026-11-23T06Z", "2026-11-23T12Z"]

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/runs":
            return httpx.Response(200, json={"runs": available})
        if request.url.path.startswith("/runs/"):
            run_id = request.url.path.rsplit("/", 1)[-1]
            return httpx.Response(200, text=_forecast_payload(run_id, hours=24))
        return httpx.Response(404)

    class _MockHttpAudit(HttpAuditResource):
        def create_base_transport(self) -> httpx.BaseTransport:
            return httpx.MockTransport(_handler)

    flaky_client = FlakyFeedClientResource(http_audit=_MockHttpAudit(storage=storage))
    resources = {"storage": storage, "warehouse": warehouse, "flaky_feed": flaky_client}

    with dg.instance_for_test() as instance:
        # Materialize 00Z into DuckDB so it already exists in raw.flaky_forecasts.
        instance.add_dynamic_partitions(FLAKY_RUN_PARTITIONS.name, ["2026-11-23T00Z"])
        assert dg.materialize(
            [landing_flaky_forecast, raw_flaky_forecast],
            resources=resources,
            partition_key="2026-11-23T00Z",
            instance=instance,
        ).success

        # Create one in-flight STARTED run for 06Z and 3 prior FAILURE runs for 12Z.
        job_def = dg.Definitions(
            assets=[landing_flaky_forecast, raw_flaky_forecast],
            jobs=[flaky_feed_ingestion_job],
            resources=resources,
        ).resolve_job_def(flaky_feed_ingestion_job.name)
        instance.create_run_for_job(
            job_def=job_def,
            tags={"dagster/partition": "2026-11-23T06Z"},
            status=dg.DagsterRunStatus.STARTED,
        )
        for _ in range(3):
            instance.create_run_for_job(
                job_def=job_def,
                tags={"dagster/partition": "2026-11-23T12Z"},
                status=dg.DagsterRunStatus.FAILURE,
            )

        with dg.build_sensor_context(
            instance=instance,
            resources={"flaky_feed": flaky_client, "warehouse": warehouse},
        ) as ctx:
            skip_result = flaky_feed_db_sensor(ctx)
            assert isinstance(skip_result, dg.SkipReason)
            assert "2026-11-23T12Z" in (skip_result.skip_message or "")

            # Now add a brand new 18Z run -> sensor must register & request ONLY 18Z.
            available.append("2026-11-23T18Z")
            sensor_result = flaky_feed_db_sensor(ctx)
            assert isinstance(sensor_result, dg.SensorResult)
            assert [r.partition_key for r in sensor_result.run_requests] == ["2026-11-23T18Z"]
            first_key = sensor_result.run_requests[0].run_key
            assert first_key == "flaky:2026-11-23T18Z:gen=0:attempt=1"

            # Simulate a CANCELED first attempt -> next tick emits attempt=2 (fresh run_key).
            instance.create_run_for_job(
                job_def=job_def,
                tags={"dagster/partition": "2026-11-23T18Z"},
                status=dg.DagsterRunStatus.CANCELED,
            )
            after_cancel = flaky_feed_db_sensor(ctx)
            assert isinstance(after_cancel, dg.SensorResult)
            assert after_cancel.run_requests[0].run_key == "flaky:2026-11-23T18Z:gen=0:attempt=2"

            # Execute 18Z via flaky_feed_ingestion_job -> SUCCESS, 24 rows in DuckDB.
            instance.add_dynamic_partitions(FLAKY_RUN_PARTITIONS.name, ["2026-11-23T18Z"])
            assert job_def.execute_in_process(
                partition_key="2026-11-23T18Z",
                tags=sensor_result.run_requests[0].tags,
                instance=instance,
            ).success
            count_before = int(
                warehouse.query_df(
                    "SELECT COUNT(*) AS n FROM raw.flaky_forecasts "
                    "WHERE forecast_run_id = '2026-11-23T18Z'"
                ).iloc[0]["n"]
            )
            assert count_before == 24

            # Manually delete 18Z from the warehouse -> sensor must emit a NEW run_key
            # (gen=1) so Dagster does not deduplicate the self-healing repair run.
            with duckdb.connect(str(warehouse.resolved_path())) as con:
                con.execute(
                    "DELETE FROM raw.flaky_forecasts WHERE forecast_run_id = '2026-11-23T18Z'"
                )

            repair_result = flaky_feed_db_sensor(ctx)
            assert isinstance(repair_result, dg.SensorResult)
            assert [r.partition_key for r in repair_result.run_requests] == ["2026-11-23T18Z"]
            repair_key = repair_result.run_requests[0].run_key
            assert repair_key == "flaky:2026-11-23T18Z:gen=1:attempt=1"
            assert repair_key != first_key

            assert job_def.execute_in_process(
                partition_key="2026-11-23T18Z",
                tags=repair_result.run_requests[0].tags,
                instance=instance,
            ).success
            count_after = int(
                warehouse.query_df(
                    "SELECT COUNT(*) AS n FROM raw.flaky_forecasts "
                    "WHERE forecast_run_id = '2026-11-23T18Z'"
                ).iloc[0]["n"]
            )
            assert count_after == 24


def test_alert_sensor_thresholds_check_failures_and_fallback_sensor(tmp_path: Path) -> None:
    warehouse = DuckDBWarehouseResource(db_path=str(tmp_path / "warehouse" / "grid.duckdb"))
    received_webhooks: list[dict] = []

    def _webhook_handler(request: httpx.Request) -> httpx.Response:
        received_webhooks.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"status": "accepted"})

    class _MockAlertWebhook(AlertWebhookResource):
        def create_transport(self) -> httpx.BaseTransport:
            return httpx.MockTransport(_webhook_handler)

    alerts = _MockAlertWebhook(webhook_url="http://mock-webhook/alerts")
    storage = LocalStorageResource(base_dir=str(tmp_path))
    http_audit = HttpAuditResource(storage=storage)
    job_def = dg.Definitions(
        assets=[landing_flaky_forecast, raw_flaky_forecast],
        jobs=[flaky_feed_ingestion_job],
        resources={
            "storage": storage,
            "warehouse": warehouse,
            "flaky_feed": FlakyFeedClientResource(http_audit=http_audit),
        },
    ).resolve_job_def(flaky_feed_ingestion_job.name)

    with dg.instance_for_test() as instance:
        # Failure #1 and #2 -> suppressed (noise-free threshold = 3).
        for idx in range(2):
            failed_run = instance.create_run_for_job(
                job_def=job_def,
                tags={"dagster/partition": "2026-11-23T00Z"},
                status=dg.DagsterRunStatus.FAILURE,
            )
            ctx = dg.build_run_status_sensor_context(
                sensor_name="pipeline_failure_alert_sensor",
                dagster_instance=instance,
                dagster_run=failed_run,
                dagster_event=dg.DagsterEvent(
                    event_type_value="PIPELINE_FAILURE",
                    job_name=flaky_feed_ingestion_job.name,
                    message=f"HTTP 503 outage #{idx + 1}",
                ),
            )
            res = pipeline_failure_alert_sensor(ctx, warehouse=warehouse, alerts=alerts)
            assert isinstance(res, dg.SkipReason)
        assert len(received_webhooks) == 0

        # Failure #3 -> fires CRITICAL alert + logs to ops.pipeline_alerts!
        third_run = instance.create_run_for_job(
            job_def=job_def,
            tags={"dagster/partition": "2026-11-23T00Z"},
            status=dg.DagsterRunStatus.FAILURE,
        )
        ctx3 = dg.build_run_status_sensor_context(
            sensor_name="pipeline_failure_alert_sensor",
            dagster_instance=instance,
            dagster_run=third_run,
            dagster_event=dg.DagsterEvent(
                event_type_value="PIPELINE_FAILURE",
                job_name=flaky_feed_ingestion_job.name,
                message="HTTP 503 outage #3",
            ),
        )
        pipeline_failure_alert_sensor(ctx3, warehouse=warehouse, alerts=alerts)
        assert len(received_webhooks) == 1
        assert received_webhooks[0]["alert_type"] == "consecutive_job_failures"
        assert third_run.run_id in received_webhooks[0]["run_url"]

        # Blocking AssetCheck failure -> alerts IMMEDIATELY even after a SUCCESS run!
        instance.create_run_for_job(
            job_def=job_def,
            tags={"dagster/partition": "2026-11-23T06Z"},
            status=dg.DagsterRunStatus.SUCCESS,
        )
        check_fail_run = instance.create_run_for_job(
            job_def=job_def,
            tags={"dagster/partition": "2026-11-23T12Z"},
            status=dg.DagsterRunStatus.FAILURE,
        )
        ctx_check = dg.build_run_status_sensor_context(
            sensor_name="pipeline_failure_alert_sensor",
            dagster_instance=instance,
            dagster_run=check_fail_run,
            dagster_event=dg.DagsterEvent(
                event_type_value="PIPELINE_FAILURE",
                job_name=flaky_feed_ingestion_job.name,
                message="DagsterAssetCheckFailedError: 1 blocking asset check failed",
            ),
        )
        pipeline_failure_alert_sensor(ctx_check, warehouse=warehouse, alerts=alerts)
        assert len(received_webhooks) == 2
        assert received_webhooks[1]["alert_type"] == "asset_check_failed"

        # Fallback sensor turns failed flaky run into an Open-Meteo Stockholm RunRequest.
        fb_ctx = dg.build_run_status_sensor_context(
            sensor_name="flaky_feed_fallback_sensor",
            dagster_instance=instance,
            dagster_run=third_run,
            dagster_event=dg.DagsterEvent(
                event_type_value="PIPELINE_FAILURE",
                job_name=flaky_feed_ingestion_job.name,
                message="HTTP 503",
            ),
        )
        fb_req = flaky_feed_fallback_sensor(fb_ctx)
        assert isinstance(fb_req, dg.RunRequest)
        assert str(fb_req.partition_key) == "2026-11-23|stockholm"
        assert fb_req.run_key == f"fallback:{third_run.run_id}"

    # Verify both alerts were persisted in ops.pipeline_alerts.
    alerts_df = warehouse.query_df(
        """
        SELECT alert_type, severity, webhook_delivered
        FROM ops.pipeline_alerts
        ORDER BY created_at_utc
        """
    )
    assert list(alerts_df["alert_type"]) == ["consecutive_job_failures", "asset_check_failed"]
    assert all(alerts_df["webhook_delivered"])
