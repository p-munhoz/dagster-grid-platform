import gzip
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest
import sqlalchemy
import yaml
from dagster._core.instance.config import dagster_instance_config
from dagster._core.storage.partition_status_cache import AssetPartitionStatus

from grid_platform.assets.elexon import landing_elexon_generation
from grid_platform.assets.energy_charts import landing_energy_charts_spot_prices
from grid_platform.assets.esett import (
    landing_esett_imbalance_prices,
    landing_esett_production_volumes,
)
from grid_platform.assets.flaky_feed import landing_flaky_forecast
from grid_platform.assets.open_meteo import landing_open_meteo_weather
from grid_platform.schedules import (
    energy_charts_daily_job,
    esett_imbalance_daily_job,
    esett_volumes_lagged_job,
)
from grid_platform.sensors import flaky_feed_ingestion_job, open_meteo_fallback_job

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import purge_event_logs  # noqa: E402


def test_production_dagster_yaml_matches_dagster_instance_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for key, val in {
        "DAGSTER_PG_HOST": "postgres",
        "DAGSTER_PG_PORT": "5432",
        "DAGSTER_PG_DB": "dagster_control",
        "DAGSTER_PG_USER": "grid",
        "DAGSTER_PG_PASSWORD": "grid",
        "DAGSTER_COMPUTE_LOGS_BUCKET": "dagster-logs",
        "DAGSTER_COMPUTE_LOGS_ENDPOINT_URL": "http://seaweedfs:8333",
        "AWS_DEFAULT_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(key, val)

    # dagster_instance_config parses AND schema-validates deploy/dagster/dagster.yaml.
    parsed_cfg, _ = dagster_instance_config(str(REPO_ROOT / "deploy" / "dagster"))
    limits = parsed_cfg["concurrency"]["runs"]["tag_concurrency_limits"]
    keys = {entry["key"] for entry in limits}
    assert {"dagster/backfill", "api_concurrency_key", "dagster/sensor_name"} <= keys
    assert parsed_cfg["concurrency"]["pools"]["default_limit"] == 1
    assert parsed_cfg["compute_logs"]["class"] == "S3ComputeLogManager"
    assert parsed_cfg["compute_logs"]["config"]["prefix"] == "compute-logs"


def test_k8s_reference_manifests_enforce_non_root_k8s_launcher_and_compute_logs() -> None:
    cm = yaml.safe_load((REPO_ROOT / "deploy" / "k8s" / "dagster-configmap.yaml").read_text())
    k8s_dagster_cfg = yaml.safe_load(cm["data"]["dagster.yaml"])
    assert k8s_dagster_cfg["run_launcher"]["class"] == "K8sRunLauncher"
    assert k8s_dagster_cfg["run_launcher"]["config"]["image_pull_policy"] == "IfNotPresent"
    assert k8s_dagster_cfg["concurrency"]["pools"]["default_limit"] == 1
    assert k8s_dagster_cfg["compute_logs"]["class"] == "S3ComputeLogManager"
    assert k8s_dagster_cfg["compute_logs"]["config"]["use_ssl"] is True

    docs = list(
        yaml.safe_load_all((REPO_ROOT / "deploy" / "k8s" / "code-locations.yaml").read_text())
    )
    deployments = [d for d in docs if d and d.get("kind") == "Deployment"]
    assert len(deployments) == 2
    for dep in deployments:
        sec = dep["spec"]["template"]["spec"]["securityContext"]
        assert sec["runAsNonRoot"] is True
        assert sec["runAsUser"] == 1000


def test_jobs_and_landing_assets_declare_concurrency_pools_and_operational_tags() -> None:
    for job in [
        energy_charts_daily_job,
        esett_imbalance_daily_job,
        esett_volumes_lagged_job,
        flaky_feed_ingestion_job,
        open_meteo_fallback_job,
    ]:
        tags = job.tags or {}
        assert "api_concurrency_key" in tags
        assert int(tags["dagster/max_runtime"]) > 0
        assert tags["dagster/retry_strategy"] == "FROM_FAILURE"

    # Op-level pools apply to ad-hoc UI materializations and backfills, not just defined jobs.
    assert landing_energy_charts_spot_prices.op.pool == "energy_charts"
    assert landing_esett_imbalance_prices.op.pool == "esett"
    assert landing_esett_production_volumes.op.pool == "esett"
    assert landing_elexon_generation.op.pool == "elexon"
    assert landing_open_meteo_weather.op.pool == "open_meteo"
    assert landing_flaky_forecast.op.pool == "flaky_feed"


def test_purge_event_logs_sql_and_failed_partition_status_survival() -> None:
    count_sql = purge_event_logs.build_candidate_count_sql()
    select_sql = purge_event_logs.build_batch_select_sql()
    delete_sql = purge_event_logs.build_batch_delete_sql()
    assert "NOT IN" in count_sql
    assert "LIMIT %s" in select_sql
    assert "LIMIT %s" in delete_sql
    assert "ASSET_MATERIALIZATION" in purge_event_logs.PRESERVED_EVENT_TYPES
    assert "ASSET_MATERIALIZATION_PLANNED" in purge_event_logs.PRESERVED_EVENT_TYPES
    assert "ASSET_CHECK_EVALUATION" in purge_event_logs.PRESERVED_EVENT_TYPES

    part = dg.StaticPartitionsDefinition(["2026-11-23|FI", "2026-11-24|FI"])

    @dg.asset(partitions_def=part)
    def sample_partitioned_asset(context: dg.AssetExecutionContext) -> int:
        if context.partition_key == "2026-11-24|FI":
            raise RuntimeError("simulated upstream failure")
        return 1

    with dg.instance_for_test() as inst:
        dg.materialize([sample_partitioned_asset], partition_key="2026-11-23|FI", instance=inst)
        dg.materialize(
            [sample_partitioned_asset],
            partition_key="2026-11-24|FI",
            instance=inst,
            raise_on_error=False,
        )
        with inst.event_log_storage.index_connection() as conn:
            conn.execute(
                sqlalchemy.text(
                    "DELETE FROM event_logs WHERE dagster_event_type IS NULL "
                    "OR dagster_event_type NOT IN :preserved"
                ).bindparams(sqlalchemy.bindparam("preserved", expanding=True)),
                {"preserved": list(purge_event_logs.PRESERVED_EVENT_TYPES)},
            )
        statuses = inst.get_status_by_partition(
            sample_partitioned_asset.key, list(part.get_partition_keys()), part
        )
        assert statuses == {
            "2026-11-23|FI": AssetPartitionStatus.MATERIALIZED,
            "2026-11-24|FI": AssetPartitionStatus.FAILED,
        }


def test_purge_event_logs_archives_jsonl_gz_to_disk_and_s3_before_delete(tmp_path: Path) -> None:
    class FakeS3Client:
        def __init__(self) -> None:
            self.uploads: list[tuple[str, str, bytes]] = []

        def put_object(self, *, Bucket: str, Key: str, Body: bytes, **_kwargs: object) -> None:
            self.uploads.append((Bucket, Key, Body))

    sample_rows = [
        (
            101,
            "run-abc",
            '{"message": "started"}',
            "STEP_START",
            datetime(2025, 1, 15, 8, 0, tzinfo=UTC),
            "landing_energy_charts_spot_prices",
            None,
            "FR|2025-01-15",
        ),
        (
            102,
            "run-abc",
            '{"message": "finished"}',
            "STEP_SUCCESS",
            datetime(2025, 1, 15, 8, 1, tzinfo=UTC),
            "landing_energy_charts_spot_prices",
            None,
            "FR|2025-01-15",
        ),
    ]
    fake_s3 = FakeS3Client()
    written = purge_event_logs.archive_batch(
        rows=sample_rows,
        batch_index=1,
        run_date="2026-12-08",
        archive_dir=tmp_path,
        s3_bucket="dagster-logs",
        s3_prefix="event-logs-archive",
        s3_client=fake_s3,
    )

    assert len(written) == 2
    local_archive = tmp_path / "dt=2026-12-08" / "event_logs_batch_0001_ids_101_102.jsonl.gz"
    assert local_archive.exists()
    decoded_lines = gzip.decompress(local_archive.read_bytes()).decode("utf-8").splitlines()
    assert len(decoded_lines) == 2
    first = json.loads(decoded_lines[0])
    assert first["id"] == 101
    assert first["dagster_event_type"] == "STEP_START"
    assert first["timestamp"] == "2025-01-15T08:00:00+00:00"

    assert len(fake_s3.uploads) == 1
    bucket, key, body = fake_s3.uploads[0]
    assert bucket == "dagster-logs"
    assert key == "event-logs-archive/dt=2026-12-08/event_logs_batch_0001_ids_101_102.jsonl.gz"
    assert gzip.decompress(body).decode("utf-8").splitlines() == decoded_lines


def test_purge_event_logs_rejects_apply_without_archive_target() -> None:
    with pytest.raises(ValueError, match="without an archive destination"):
        purge_event_logs.inspect_and_purge(
            conninfo="host=invalid",
            older_than_days=90,
            batch_size=5000,
            apply=True,
            archive_dir=None,
            s3_prefix=None,
        )


def test_prod_compose_enforces_bucket_scoped_compute_log_credentials() -> None:
    import check_env_vars

    errors = check_env_vars.validate_env_contract(
        src_root=REPO_ROOT / "src",
        contract_path=REPO_ROOT / "deploy" / "env.contract.yaml",
        compose_path=REPO_ROOT / "docker-compose.prod.yml",
    )
    assert errors == []

    s3_cfg = json.loads((REPO_ROOT / "docker" / "seaweedfs" / "s3.prod.json").read_text())
    identities = {item["name"]: item for item in s3_cfg["identities"]}
    assert {"grid-init", "grid-ingestion", "grid-compute-logs"} <= set(identities)
    assert all("grid-landing" in action for action in identities["grid-ingestion"]["actions"])
    assert all("dagster-logs" in action for action in identities["grid-compute-logs"]["actions"])
