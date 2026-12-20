from datetime import UTC, datetime

import dagster as dg

from grid_platform.assets.flaky_feed import landing_flaky_forecast, raw_flaky_forecast
from grid_platform.assets.open_meteo import landing_open_meteo_weather, raw_open_meteo_weather
from grid_platform.partitions import FLAKY_RUN_PARTITIONS, OPEN_METEO_PARTITIONS
from grid_platform.resources.alerts import AlertWebhookResource
from grid_platform.resources.flaky_feed import FlakyFeedClientResource
from grid_platform.resources.warehouse import BaseWarehouseResource

MAX_SENSOR_AUTO_ATTEMPTS = 3
CONSECUTIVE_FAILURE_THRESHOLD = 3

flaky_feed_ingestion_job = dg.define_asset_job(
    name="flaky_feed_ingestion_job",
    selection=dg.AssetSelection.assets(
        landing_flaky_forecast,
        raw_flaky_forecast,
    ),
    tags={
        "api_concurrency_key": "flaky_feed",
        "dagster/max_runtime": "300",
        "dagster/retry_strategy": "FROM_FAILURE",
    },
)

open_meteo_fallback_job = dg.define_asset_job(
    name="open_meteo_fallback_job",
    selection=dg.AssetSelection.assets(
        landing_open_meteo_weather,
        raw_open_meteo_weather,
    ),
    tags={
        "api_concurrency_key": "open_meteo",
        "dagster/max_runtime": "300",
        "dagster/retry_strategy": "FROM_FAILURE",
    },
)


def _is_asset_check_failure(context: dg.RunFailureSensorContext) -> bool:
    failure_msg = (context.failure_event.message or "") if context.failure_event else ""
    if (
        "DagsterAssetCheckFailedError" in failure_msg
        or "blocking asset check failed" in failure_msg
    ):
        return True
    for step_event in context.get_step_failure_events():
        step_data = step_event.event_specific_data
        error_info = getattr(step_data, "error", None)
        if error_info and "DagsterAssetCheckFailedError" in (error_info.message or ""):
            return True
    return False


@dg.sensor(
    job=flaky_feed_ingestion_job,
    minimum_interval_seconds=30,
    description=(
        "DB-backed self-healing sensor with no JSON cursor: diffs available Flaky Feed runs "
        "against raw.flaky_forecasts, registers DynamicPartitions, and launches missing runs."
    ),
)
def flaky_feed_db_sensor(
    context: dg.SensorEvaluationContext,
    flaky_feed: FlakyFeedClientResource,
    warehouse: BaseWarehouseResource,
) -> dg.SensorResult | dg.SkipReason:
    available_runs = flaky_feed.list_available_runs(
        run_id=datetime.now(UTC).strftime("sensor-%Y%m%dT%H%M%SZ"),
        job_name="flaky_feed_db_sensor",
    )
    if not available_runs:
        return dg.SkipReason("Flaky Feed returned zero available runs.")

    existing_in_db: set[str] = set()
    if warehouse.table_exists("raw", "flaky_forecasts"):
        df = warehouse.query_df("SELECT DISTINCT forecast_run_id FROM raw.flaky_forecasts")
        if not df.empty:
            existing_in_db = {str(v) for v in df["forecast_run_id"].tolist()}

    active_runs = context.instance.get_runs(
        filters=dg.RunsFilter(
            job_name=flaky_feed_ingestion_job.name,
            statuses=[
                dg.DagsterRunStatus.QUEUED,
                dg.DagsterRunStatus.STARTING,
                dg.DagsterRunStatus.STARTED,
            ],
        )
    )
    in_flight = {
        run.tags.get("dagster/partition")
        for run in active_runs
        if run.tags.get("dagster/partition")
    }

    missing = sorted(set(available_runs) - existing_in_db - in_flight)
    if not missing:
        return dg.SkipReason(
            f"All {len(available_runs)} Flaky Feed run(s) are already in DB or in flight."
        )

    run_requests: list[dg.RunRequest] = []
    skipped_exhausted: list[str] = []

    for forecast_run_id in missing:
        terminal_runs = context.instance.get_runs(
            filters=dg.RunsFilter(
                job_name=flaky_feed_ingestion_job.name,
                statuses=[
                    dg.DagsterRunStatus.SUCCESS,
                    dg.DagsterRunStatus.FAILURE,
                    dg.DagsterRunStatus.CANCELED,
                ],
                tags={"dagster/partition": forecast_run_id},
            ),
        )
        # Count prior successful loads so deleting a slice from the warehouse bumps the
        # repair generation and produces a fresh run_key that Dagster will not deduplicate.
        # CANCELED runs count as an attempt since the last success so an interrupted run
        # recovers automatically on the next tick while still respecting MAX_SENSOR_AUTO_ATTEMPTS.
        generation = sum(
            1 for run in terminal_runs if run.status == dg.DagsterRunStatus.SUCCESS
        )
        attempts_since_last_success = 0
        for run in terminal_runs:
            if run.status in (dg.DagsterRunStatus.FAILURE, dg.DagsterRunStatus.CANCELED):
                attempts_since_last_success += 1
            else:
                break

        if attempts_since_last_success >= MAX_SENSOR_AUTO_ATTEMPTS:
            skipped_exhausted.append(forecast_run_id)
            continue

        attempt = attempts_since_last_success + 1
        run_requests.append(
            dg.RunRequest(
                run_key=f"flaky:{forecast_run_id}:gen={generation}:attempt={attempt}",
                partition_key=forecast_run_id,
                tags={
                    "source": "flaky_feed",
                    "repair_generation": str(generation),
                    "auto_attempt": str(attempt),
                },
            )
        )

    if not run_requests:
        return dg.SkipReason(
            f"Skipped {len(skipped_exhausted)} run(s) that already reached "
            f"{MAX_SENSOR_AUTO_ATTEMPTS} failed attempts: {', '.join(skipped_exhausted)}"
        )

    return dg.SensorResult(
        run_requests=run_requests,
        dynamic_partitions_requests=[FLAKY_RUN_PARTITIONS.build_add_request(missing)],
    )


@dg.run_failure_sensor(
    name="pipeline_failure_alert_sensor",
    minimum_interval_seconds=30,
    description=(
        "Noise-free failure alerting: alerts immediately on blocking AssetCheck failures, "
        "and after 3 consecutive job failures once step RetryPolicy retries are exhausted."
    ),
)
def pipeline_failure_alert_sensor(
    context: dg.RunFailureSensorContext,
    warehouse: BaseWarehouseResource,
    alerts: AlertWebhookResource,
) -> dg.SkipReason | None:
    run = context.dagster_run
    job_name = run.job_name
    partition_key = run.tags.get("dagster/partition")
    is_check_failure = _is_asset_check_failure(context)
    force_immediate = run.tags.get("alert_on_first_failure") == "true"

    if is_check_failure:
        alert_type = "asset_check_failed"
        severity = "ERROR"
        reason = "Blocking AssetCheck failed; warehouse table kept prior valid data."
    else:
        recent_runs = context.instance.get_runs(
            filters=dg.RunsFilter(
                job_name=job_name,
                statuses=[dg.DagsterRunStatus.SUCCESS, dg.DagsterRunStatus.FAILURE],
            ),
            limit=CONSECUTIVE_FAILURE_THRESHOLD,
        )
        consecutive_failures = 0
        for item in recent_runs:
            if item.status == dg.DagsterRunStatus.FAILURE:
                consecutive_failures += 1
            else:
                break

        if not force_immediate and consecutive_failures < CONSECUTIVE_FAILURE_THRESHOLD:
            context.log.info(
                f"Suppressing alert for {job_name} run={run.run_id} "
                f"({consecutive_failures}/{CONSECUTIVE_FAILURE_THRESHOLD} consecutive failures)."
            )
            return dg.SkipReason(
                f"{consecutive_failures}/{CONSECUTIVE_FAILURE_THRESHOLD} consecutive failures "
                f"for {job_name}; waiting for threshold before alerting."
            )

        alert_type = "consecutive_job_failures"
        severity = "CRITICAL"
        reason = (
            f"Job {job_name} failed {consecutive_failures} consecutive time(s) after retries."
        )

    failure_msg = (context.failure_event.message or "") if context.failure_event else ""
    result = alerts.record_and_send_alert(
        warehouse=warehouse,
        run_id=run.run_id,
        job_name=job_name,
        partition_key=partition_key,
        alert_type=alert_type,
        severity=severity,
        message=f"{reason} {failure_msg[:400]}".strip(),
    )
    context.log.info(
        f"Recorded alert {result['alert_id']} ({alert_type}, "
        f"webhook_delivered={result['webhook_delivered']}) for run={run.run_id}"
    )
    return None


@dg.run_failure_sensor(
    name="flaky_feed_fallback_sensor",
    monitored_jobs=[flaky_feed_ingestion_job],
    request_job=open_meteo_fallback_job,
    minimum_interval_seconds=30,
    description=(
        "When flaky_feed_ingestion_job fails after retries, trigger Open-Meteo Stockholm "
        "for the same delivery date as an automatic fallback."
    ),
)
def flaky_feed_fallback_sensor(
    context: dg.RunFailureSensorContext,
) -> dg.RunRequest | dg.SkipReason:
    run = context.dagster_run
    partition_key = run.tags.get("dagster/partition")
    if not partition_key or len(partition_key) < 10:
        return dg.SkipReason(f"Failed run {run.run_id} has no valid forecast_run_id partition.")

    delivery_date = partition_key[:10]
    fallback_partition = OPEN_METEO_PARTITIONS.get_partition_key_from_str(
        f"{delivery_date}|stockholm"
    )
    return dg.RunRequest(
        run_key=f"fallback:{run.run_id}",
        partition_key=fallback_partition,
        tags={
            "triggered_by": "flaky_feed_fallback_sensor",
            "failed_run_id": run.run_id,
            "failed_partition": partition_key,
        },
    )
