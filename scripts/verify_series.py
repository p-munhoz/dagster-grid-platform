#!/usr/bin/env python3
"""End-to-end verification CLI for every Git tag (part-01 .. part-09) of dagster-grid-platform.

Checks out each requested tag into an isolated temporary git worktree (never modifying your
working tree), runs Ruff + pytest, and optionally executes live Dagster CLI / Docker Compose
materializations and asserts the exact rows, checks, S3 objects, gRPC endpoints, and webhooks
produced by that part.

Usage examples:
  python3 scripts/verify_series.py list
  python3 scripts/verify_series.py verify --all
  python3 scripts/verify_series.py verify part-01 part-02 part-03 part-04 --live
  python3 scripts/verify_series.py verify --all --live
  python3 scripts/verify_series.py playground part-04 --ui
"""

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

ALL_PARTS = [
    "part-01",
    "part-02",
    "part-03",
    "part-04",
    "part-05",
    "part-06",
    "part-07",
    "part-08",
    "part-09",
]

PART_DESCRIPTIONS: dict[str, str] = {
    "part-01": "Energy-Charts landing -> raw (2x materialize, 96 rows idempotent, 2 snapshots)",
    "part-02": "ConfigurableResource + eSett EXP14 + HttpAuditResource (96/96 join, JSONL audit)",
    "part-03": "MultiPartitions + DST (92/100) + single_run backfill (1 HTTP call) + EXP16",
    "part-04": "Blocking AssetChecks + Elexon XML (960) + Open-Meteo (24) + @graph_asset",
    "part-05": "Docker Compose (Postgres + SeaweedFS S3 + Flaky Feed + Webhook) + sensors",
    "part-06": "SourceSpec factory + auto-discovery + 2 gRPC code locations (:4000/:4001)",
    "part-07": "dagster-dbt bridge + GridDbtTranslator + live Postgres mart_european_grid_daily",
    "part-08": "make ci (unit + integration + AST env audit + code-location check + BuildKit)",
    "part-09": "Full 8-container prod stack (webserver :3000 + daemon 8/8 + event_logs purge)",
}

MATERIALIZE_ALL_CMD = [
    "uv",
    "run",
    "dagster",
    "asset",
    "materialize",
    "--select",
    "*",
    "-m",
    "grid_platform.definitions",
]


@dataclass
class CheckResult:
    tag: str
    passed: bool
    duration_s: float
    summary: str
    error: str | None = None


def _run(
    cmd: list[str],
    cwd: Path,
    env: dict[str, str] | None = None,
    verbose: bool = False,
) -> subprocess.CompletedProcess[str]:
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    proc = subprocess.run(
        cmd,
        cwd=str(cwd),
        env=merged_env,
        text=True,
        capture_output=not verbose,
    )
    if proc.returncode != 0:
        out = ""
        if not verbose:
            tail = ((proc.stdout or "") + "\n" + (proc.stderr or "")).strip().splitlines()[-30:]
            out = "\n".join(tail)
        raise RuntimeError(f"Command failed ({proc.returncode}): {cmd}\n{out}")
    return proc


def _run_py(
    cwd: Path,
    code: str,
    env: dict[str, str] | None = None,
    verbose: bool = False,
) -> str:
    proc = _run(["uv", "run", "python", "-c", code], cwd=cwd, env=env, verbose=verbose)
    return (proc.stdout or "").strip()


def _verify_offline(tag: str, wt: Path, verbose: bool) -> str:
    _run(["uv", "sync"], cwd=wt, verbose=verbose)
    ruff_targets = ["src", "tests"]
    if (wt / "services").exists():
        ruff_targets.append("services")
    if (wt / "scripts").exists():
        ruff_targets.append("scripts")
    _run(["uv", "run", "ruff", "check", *ruff_targets], cwd=wt, verbose=verbose)

    if tag in ("part-08", "part-09"):
        _run(["make", "ci"], cwd=wt, verbose=verbose)
        return "make ci OK"

    proc = _run(["uv", "run", "pytest", "-q"], cwd=wt, verbose=verbose)
    summary_line = ""
    if proc.stdout:
        for line in reversed(proc.stdout.splitlines()):
            if "passed" in line:
                summary_line = line.strip()
                break
    return f"ruff OK; {summary_line or 'pytest OK'}"


def _verify_live_part_01(wt: Path, verbose: bool) -> str:
    env = {"GRID_TARGET_DATE": "2026-12-06"}
    _run(MATERIALIZE_ALL_CMD, cwd=wt, env=env, verbose=verbose)
    _run(MATERIALIZE_ALL_CMD, cwd=wt, env=env, verbose=verbose)
    return _run_py(
        wt,
        """
import duckdb
from pathlib import Path

snap_dir = Path('data/landing/energy_charts/spot_prices/bzn=FR/date=2026-12-06')
snaps = list(snap_dir.glob('*.json'))
assert len(snaps) == 2, f'Expected 2 landing snapshots, got {len(snaps)}'
with duckdb.connect('data/warehouse/grid.duckdb', read_only=True) as con:
    row = con.execute('''
        SELECT COUNT(*), ROUND(MIN(price_eur_mwh), 2), ROUND(MAX(price_eur_mwh), 2)
        FROM raw.energy_charts_spot_prices
        WHERE bidding_zone = 'FR' AND delivery_date = DATE '2026-12-06'
    ''').fetchone()
assert row == (96, 208.57, 323.15), f'Unexpected Part 1 DB row: {row}'
print(f'2 snapshots, DuckDB FR 2026-12-06={row}')
""",
        verbose=verbose,
    )


def _verify_live_part_02(wt: Path, verbose: bool) -> str:
    env = {"GRID_TARGET_DATE": "2026-12-06"}
    _run(MATERIALIZE_ALL_CMD, cwd=wt, env=env, verbose=verbose)
    _run(MATERIALIZE_ALL_CMD, cwd=wt, env=env, verbose=verbose)
    return _run_py(
        wt,
        """
import duckdb
from pathlib import Path

audits = list(Path('data/http_audit').rglob('*.jsonl'))
assert len(audits) >= 4, f'Expected >=4 HTTP audit JSONL files across 2 runs, got {len(audits)}'
with duckdb.connect('data/warehouse/grid.duckdb', read_only=True) as con:
    ec = con.execute('SELECT COUNT(*) FROM raw.energy_charts_spot_prices').fetchone()[0]
    es = con.execute('SELECT COUNT(*) FROM raw.esett_imbalance_prices').fetchone()[0]
    joined = con.execute('''
        SELECT COUNT(*)
        FROM raw.energy_charts_spot_prices a
        INNER JOIN raw.esett_imbalance_prices b
          ON a.timestamp_utc = b.timestamp_utc AND a.delivery_date = b.delivery_date
    ''').fetchone()[0]
assert (ec, es, joined) == (96, 96, 96), f'Unexpected Part 2 counts: {(ec, es, joined)}'
print(f'EC=96, EXP14=96, exact join=96/96, http_audit={len(audits)}')
""",
        verbose=verbose,
    )


def _verify_live_part_03(wt: Path, verbose: bool) -> str:
    _run(["make", "materialize-dst"], cwd=wt, verbose=verbose)
    _run(["make", "backfill-autumn"], cwd=wt, verbose=verbose)
    _run(["make", "materialize-exp16"], cwd=wt, verbose=verbose)
    return _run_py(
        wt,
        """
import json, duckdb
from pathlib import Path

with duckdb.connect('data/warehouse/grid.duckdb', read_only=True) as con:
    ec = dict(con.execute('''
        SELECT CAST(delivery_date AS VARCHAR), COUNT(*)
        FROM raw.energy_charts_spot_prices
        GROUP BY delivery_date
    ''').fetchall())
    exp14 = con.execute('''
        SELECT COUNT(*) FROM raw.esett_imbalance_prices
        WHERE delivery_date = DATE '2026-10-25'
    ''').fetchone()[0]
    exp16 = con.execute('''
        SELECT COUNT(*) FROM raw.esett_production_volumes
        WHERE delivery_date = DATE '2026-11-23'
    ''').fetchone()[0]

expected_ec = {
    '2026-03-29': 92,
    '2026-10-24': 96,
    '2026-10-25': 100,
    '2026-10-26': 96,
}
assert ec == expected_ec, ec
assert (exp14, exp16) == (100, 96), (exp14, exp16)
backfill_logged = any(
    'start=2026-10-24&end=2026-10-26' in e.get('url', '')
    for f in Path('data/http_audit').rglob('*.jsonl')
    for e in (json.loads(line) for line in f.read_text().splitlines() if line.strip())
)
assert backfill_logged, 'Expected single HTTP call for 2026-10-24..2026-10-26'
print('DST 92/100 OK, 3-day backfill in 1 HTTP call, EXP14=100, EXP16=96')
""",
        verbose=verbose,
    )


def _verify_live_part_04(wt: Path, verbose: bool) -> str:
    _run(["make", "materialize-part4"], cwd=wt, verbose=verbose)
    return _run_py(
        wt,
        """
import duckdb
from grid_platform.checks import (
    check_elexon_generation_no_duplicates,
    check_esett_volumes_core_columns_non_null,
)
from grid_platform.resources.warehouse import DuckDBWarehouseResource

wh = DuckDBWarehouseResource(db_path='data/warehouse/grid.duckdb')
assert check_elexon_generation_no_duplicates(warehouse=wh).passed
assert check_esett_volumes_core_columns_non_null(warehouse=wh).passed

with duckdb.connect('data/warehouse/grid.duckdb', read_only=True) as con:
    el = con.execute('''
        SELECT COUNT(*), COUNT(DISTINCT fuel_type), MIN(generation_mw)
        FROM raw.elexon_generation
    ''').fetchone()
    om = con.execute('SELECT COUNT(*) FROM raw.open_meteo_hourly_weather').fetchone()[0]
    an = con.execute('''
        SELECT matched_hours, avg_temperature_2m_c, avg_total_generation_mw
        FROM analytics.sweden_temp_vs_generation_daily
    ''').fetchone()
assert el[0] == 960 and el[1] == 20 and el[2] < 0, el
assert om == 24, om
assert an == (24, 1.36, 2414.26), an
print(f'Elexon={el[0]}/{el[1]} fuels (min={el[2]} MW), Open-Meteo=24h, analytics={an}, checks OK')
""",
        verbose=verbose,
    )


def _verify_live_part_05(wt: Path, verbose: bool) -> str:
    env = {"GRID_STORAGE_BACKEND": "s3", "GRID_WAREHOUSE_BACKEND": "postgres"}
    _run(["make", "up"], cwd=wt, verbose=verbose)
    try:
        _run(["make", "materialize-part4"], cwd=wt, env=env, verbose=verbose)
        _run(["make", "flake-fail-twice"], cwd=wt, verbose=verbose)
        return _run_py(
            wt,
            """
import dagster as dg
import httpx
from grid_platform.assets.flaky_feed import landing_flaky_forecast, raw_flaky_forecast
from grid_platform.checks import (
    check_elexon_generation_no_duplicates,
    check_esett_volumes_core_columns_non_null,
)
from grid_platform.partitions import FLAKY_RUN_PARTITIONS
from grid_platform.resources.alerts import AlertWebhookResource
from grid_platform.resources.flaky_feed import FlakyFeedClientResource
from grid_platform.resources.http_audit import HttpAuditResource
from grid_platform.resources.storage import S3StorageResource
from grid_platform.resources.warehouse import PostgresWarehouseResource
from grid_platform.sensors import pipeline_failure_alert_sensor

s3, pg = S3StorageResource(), PostgresWarehouseResource()
flaky = FlakyFeedClientResource(http_audit=HttpAuditResource(storage=s3))
alerts = AlertWebhookResource()
assert check_elexon_generation_no_duplicates(warehouse=pg).passed
assert check_esett_volumes_core_columns_non_null(warehouse=pg).passed

res_map = {'storage': s3, 'warehouse': pg, 'flaky_feed': flaky}
assets = [landing_flaky_forecast, raw_flaky_forecast]

with dg.instance_for_test() as inst:
    inst.add_dynamic_partitions(FLAKY_RUN_PARTITIONS.name, ['2026-11-23T00Z'])
    ok = dg.materialize(assets, resources=res_map, partition_key='2026-11-23T00Z', instance=inst)
    assert ok.success

    httpx.post(
        'http://localhost:8001/admin/mode', json={'mode': 'corrupt_schema'}
    ).raise_for_status()
    bad = dg.materialize(
        assets,
        resources=res_map,
        partition_key='2026-11-23T00Z',
        instance=inst,
        raise_on_error=False,
    )
    assert not bad.success
    run = inst.get_run_by_id(bad.run_id)
    fctx = dg.build_run_status_sensor_context(
        sensor_name='pipeline_failure_alert_sensor',
        dagster_instance=inst,
        dagster_run=run,
        dagster_event=dg.DagsterEvent(
            event_type_value='PIPELINE_FAILURE',
            job_name=run.job_name,
            message='DagsterAssetCheckFailedError: flaky_forecast_expected_hours',
        ),
    )
    pipeline_failure_alert_sensor(fctx, warehouse=pg, alerts=alerts)

flaky_n = int(pg.query_df('SELECT COUNT(*) AS n FROM raw.flaky_forecasts').iloc[0]['n'])
alert_n = int(pg.query_df('SELECT COUNT(*) AS n FROM ops.pipeline_alerts').iloc[0]['n'])
wh_count = httpx.get('http://localhost:8002/alerts').json()['count']
s3_objs = len(s3._list_keys(s3.create_s3_client(), ''))
assert flaky_n == 24 and alert_n == 1 and wh_count == 1 and s3_objs >= 8
print(f'Postgres OK (flaky=24 preserved, alerts=1), Webhook=1, SeaweedFS={s3_objs} objects')
""",
            env=env,
            verbose=verbose,
        )
    finally:
        _run(["make", "down"], cwd=wt, verbose=verbose)


def _verify_live_part_06(wt: Path, verbose: bool) -> str:
    _run(["make", "up"], cwd=wt, verbose=verbose)
    try:
        _run(["make", "check-grpc"], cwd=wt, verbose=verbose)
        return _run_py(
            wt,
            """
import dagster as dg
from dagster._core.workspace.load import load_workspace_process_context_from_yaml_paths

with dg.instance_for_test() as inst:
    with load_workspace_process_context_from_yaml_paths(inst, ['workspace.grpc.yaml']) as ctx:
        req = ctx.create_request_context()
        entries = req.get_code_location_entries()
        assert sorted(entries.keys()) == ['grid_analytics', 'market_ingestion']
        assert all(e.load_error is None for e in entries.values())
        key = dg.AssetKey('sweden_temp_vs_generation_daily')
        parents = sorted(k.to_user_string() for k in req.asset_graph.get(key).parent_keys)
        assert parents == ['raw_esett_production_volumes', 'raw_open_meteo_weather']
print('gRPC :4000 & :4001 healthy; cross-gRPC lineage verified')
""",
            verbose=verbose,
        )
    finally:
        _run(["make", "down"], cwd=wt, verbose=verbose)


def _verify_live_part_07(wt: Path, verbose: bool) -> str:
    env = {
        "GRID_STORAGE_BACKEND": "s3",
        "GRID_WAREHOUSE_BACKEND": "postgres",
        "DBT_TARGET": "postgres",
    }
    _run(["make", "up"], cwd=wt, verbose=verbose)
    try:
        _run(["make", "check-grpc"], cwd=wt, verbose=verbose)
        slices = [
            ("landing_energy_charts_spot_prices,raw_energy_charts_spot_prices", "FR|2026-11-23"),
            ("landing_esett_imbalance_prices,raw_esett_imbalance_prices", "2026-11-23|SE3"),
            ("landing_esett_production_volumes,raw_esett_production_volumes", "2026-11-23|SE3"),
            ("landing_open_meteo_weather,raw_open_meteo_weather", "2026-11-23|stockholm"),
        ]
        for select, part in slices:
            _run(
                [
                    "uv",
                    "run",
                    "dagster",
                    "asset",
                    "materialize",
                    "--select",
                    select,
                    "--partition",
                    part,
                    "-m",
                    "grid_platform.definitions",
                ],
                cwd=wt,
                env=env,
                verbose=verbose,
            )
        _run(["make", "materialize-dbt"], cwd=wt, env=env, verbose=verbose)
        return _run_py(
            wt,
            """
import psycopg

dsn = 'host=localhost port=5439 dbname=grid_warehouse user=grid password=grid'
with psycopg.connect(dsn) as con, con.cursor() as cur:
    cur.execute('''
        SELECT
            CAST(delivery_date AS VARCHAR),
            fr_spot_intervals,
            se3_imbalance_intervals,
            se3_avg_total_mw,
            stockholm_avg_temp_2m_c
        FROM analytics.mart_european_grid_daily
    ''')
    row = cur.fetchone()
assert row[0] == '2026-11-23' and row[1] == 96 and row[2] == 96, row
assert float(row[3]) == 2414.26 and float(row[4]) == 1.36, row
print(f'Postgres dbt mart OK: {row}')
""",
            env=env,
            verbose=verbose,
        )
    finally:
        _run(["make", "down"], cwd=wt, verbose=verbose)


def _verify_live_part_08(wt: Path, verbose: bool) -> str:
    tag_img = "grid-code-location:verify-p08"
    _run(
        ["docker", "build", "-f", "Dockerfile.code-location", "-t", tag_img, "."],
        cwd=wt,
        verbose=verbose,
    )
    try:
        probe = (
            "import os; from zoneinfo import ZoneInfo; "
            "assert os.getuid() == 1000; "
            "print(os.getuid(), ZoneInfo('Europe/Paris'), ZoneInfo('Europe/London'))"
        )
        proc = _run(
            ["docker", "run", "--rm", tag_img, "python", "-c", probe],
            cwd=wt,
            verbose=verbose,
        )
        return f"Hardened BuildKit image OK ({(proc.stdout or '').strip()})"
    finally:
        subprocess.run(["docker", "rmi", "-f", tag_img], capture_output=True)


def _verify_live_part_09(wt: Path, verbose: bool) -> str:
    _run(["make", "up-prod"], cwd=wt, verbose=verbose)
    try:
        out = _run_py(
            wt,
            """
import time, boto3, httpx

time.sleep(5)
info = httpx.get('http://localhost:3000/server_info', timeout=10.0).json()
q = (
    '{ workspaceOrError { ... on Workspace { locationEntries { name loadStatus } } } '
    'instance { daemonHealth { allDaemonStatuses { daemonType healthy required } } } }'
)
data = httpx.post('http://localhost:3000/graphql', json={'query': q}, timeout=15.0).json()['data']
locs = data['workspaceOrError']['locationEntries']
daemons = data['instance']['daemonHealth']['allDaemonStatuses']
assert sorted(l['name'] for l in locs) == ['grid_analytics', 'market_ingestion']
assert all(l['loadStatus'] == 'LOADED' for l in locs)
healthy = sum(1 for d in daemons if d['healthy'])
assert healthy == len(daemons), daemons

launch_mut = (
    'mutation($p: ExecutionParams!) { launchRun(executionParams: $p) { '
    '__typename ... on LaunchRunSuccess { run { runId status } } '
    '... on PythonError { message } } }'
)
variables = {
    'p': {
        'selector': {
            'repositoryLocationName': 'market_ingestion',
            'repositoryName': '__repository__',
            'jobName': 'energy_charts_daily_job',
        },
        'executionMetadata': {
            'tags': [{'key': 'dagster/partition', 'value': 'FR|2026-11-23'}]
        },
    }
}
launch = httpx.post(
    'http://localhost:3000/graphql',
    json={'query': launch_mut, 'variables': variables},
    timeout=15.0,
).json()['data']['launchRun']
assert launch['__typename'] == 'LaunchRunSuccess', launch
run_id = launch['run']['runId']

status_q = 'query($id: ID!) { runOrError(runId: $id) { ... on Run { status } } }'
status = None
for _ in range(45):
    r = httpx.post(
        'http://localhost:3000/graphql',
        json={'query': status_q, 'variables': {'id': run_id}},
        timeout=10.0,
    ).json()
    status = r['data']['runOrError']['status']
    if status in ('SUCCESS', 'FAILURE', 'CANCELED'):
        break
    time.sleep(2)
assert status == 'SUCCESS', status

from botocore.exceptions import ClientError

s3 = boto3.client(
    's3',
    endpoint_url='http://localhost:8333',
    aws_access_key_id='grid-logs-access-key',
    aws_secret_access_key='grid-logs-secret-key',
    region_name='us-east-1',
)
keys = [
    o['Key']
    for o in s3.list_objects_v2(Bucket='dagster-logs', Prefix='compute-logs').get('Contents', [])
]
assert any(run_id in k for k in keys), keys
try:
    s3.list_objects_v2(Bucket='grid-landing')
    raise AssertionError('Expected AccessDenied for compute-logs identity on grid-landing')
except ClientError as exc:
    assert exc.response['Error']['Code'] == 'AccessDenied', exc
s3_ing = boto3.client(
    's3',
    endpoint_url='http://localhost:8333',
    aws_access_key_id='grid-access-key',
    aws_secret_access_key='grid-secret-key',
    region_name='us-east-1',
)
try:
    s3_ing.list_objects_v2(Bucket='dagster-logs')
    raise AssertionError('Expected AccessDenied for ingestion identity on dagster-logs')
except ClientError as exc:
    assert exc.response['Error']['Code'] == 'AccessDenied', exc
print(
    f"Webserver {info['dagster_version']}, 2/2 LOADED, {healthy}/{len(daemons)} daemons, "
    f"S3 compute logs={len(keys)} objs (2-way bucket AccessDenied OK)"
)
""",
            verbose=verbose,
        )
        _run(["make", "purge-event-logs-dry-run"], cwd=wt, verbose=verbose)
        return f"{out}; event_logs dry-run OK"
    finally:
        _run(["make", "down-prod"], cwd=wt, verbose=verbose)


LIVE_VERIFIERS = {
    "part-01": _verify_live_part_01,
    "part-02": _verify_live_part_02,
    "part-03": _verify_live_part_03,
    "part-04": _verify_live_part_04,
    "part-05": _verify_live_part_05,
    "part-06": _verify_live_part_06,
    "part-07": _verify_live_part_07,
    "part-08": _verify_live_part_08,
    "part-09": _verify_live_part_09,
}


def verify_tag(tag: str, live: bool, keep: bool, verbose: bool) -> CheckResult:
    t0 = time.monotonic()
    tmp_dir = Path(tempfile.gettempdir()) / f"dagster-verify-{tag}-{uuid.uuid4().hex[:8]}"
    tmp_dir.mkdir(parents=True, exist_ok=False)
    compose_env = {"COMPOSE_PROJECT_NAME": f"grid-verify-{tag}"}
    try:
        _run(
            ["git", "worktree", "add", "--detach", str(tmp_dir), tag],
            cwd=REPO_ROOT,
            verbose=verbose,
        )
        offline_summary = _verify_offline(tag, tmp_dir, verbose=verbose)
        live_summary = ""
        if live:
            prev_compose = os.environ.get("COMPOSE_PROJECT_NAME")
            os.environ["COMPOSE_PROJECT_NAME"] = compose_env["COMPOSE_PROJECT_NAME"]
            try:
                live_summary = " | LIVE: " + LIVE_VERIFIERS[tag](tmp_dir, verbose=verbose)
            finally:
                if prev_compose is None:
                    os.environ.pop("COMPOSE_PROJECT_NAME", None)
                else:
                    os.environ["COMPOSE_PROJECT_NAME"] = prev_compose
        return CheckResult(
            tag=tag,
            passed=True,
            duration_s=round(time.monotonic() - t0, 1),
            summary=f"{offline_summary}{live_summary}",
        )
    except Exception as exc:
        return CheckResult(
            tag=tag,
            passed=False,
            duration_s=round(time.monotonic() - t0, 1),
            summary="FAILED",
            error=str(exc),
        )
    finally:
        if keep:
            print(f"[KEEP] Worktree preserved at: {tmp_dir}")
        else:
            subprocess.run(
                ["git", "worktree", "remove", "--force", str(tmp_dir)],
                cwd=str(REPO_ROOT),
                capture_output=True,
            )
            shutil.rmtree(tmp_dir, ignore_errors=True)


def run_playground(tag: str, launch_ui: bool) -> int:
    dest = Path(tempfile.gettempdir()) / f"dagster-playground-{tag}"
    if dest.exists():
        subprocess.run(
            ["git", "worktree", "remove", "--force", str(dest)],
            cwd=str(REPO_ROOT),
            capture_output=True,
        )
        shutil.rmtree(dest, ignore_errors=True)

    print(f"Creating isolated worktree for {tag} at {dest} ...")
    _run(["git", "worktree", "add", "--detach", str(dest), tag], cwd=REPO_ROOT, verbose=True)
    _run(["uv", "sync"], cwd=dest, verbose=True)

    if tag in ("part-01", "part-02", "part-03", "part-04"):
        print(f"Running live materialization for {tag} so local DuckDB is populated ...")
        summary = LIVE_VERIFIERS[tag](dest, verbose=True)
        print(f"[OK] {tag}: {summary}")

    has_workspace = (dest / "workspace.yaml").exists()
    cmd = ["uv", "run", "dagster", "dev"] + (["-w", "workspace.yaml"] if has_workspace else [])
    print(f"\nPlayground ready at: {dest}")
    if launch_ui:
        print(f"Launching Dagster UI: {' '.join(cmd)}")
        subprocess.run(cmd, cwd=str(dest))
    else:
        print(f"  cd {dest}")
        print(f"  {' '.join(cmd)}")
        print(f"When done: git -C {REPO_ROOT} worktree remove --force {dest}")
    return 0


DOCKER_PARTS = {"part-05", "part-06", "part-07", "part-08", "part-09"}


def _check_docker_available() -> None:
    proc = subprocess.run(["docker", "info"], capture_output=True, text=True)
    if proc.returncode != 0:
        raise SystemExit(
            "Docker daemon is not reachable (start Docker / OrbStack before running --live "
            "on part-05..part-09)."
        )


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify or explore any dagster-grid-platform tag.")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("list", help="List all parts and what each check verifies.")

    p_verify = sub.add_parser("verify", help="Verify tags in isolated git worktrees.")
    p_verify.add_argument("parts", nargs="*", help="Tags to verify (e.g. part-01 part-04).")
    p_verify.add_argument("--all", action="store_true", help="Verify all 9 tags.")
    p_verify.add_argument(
        "--live",
        action="store_true",
        help="Also run live API / Docker materializations and data assertions.",
    )
    p_verify.add_argument(
        "--keep",
        action="store_true",
        help="Keep temporary worktrees on disk for inspection.",
    )
    p_verify.add_argument("-v", "--verbose", action="store_true", help="Stream command output.")

    p_play = sub.add_parser("playground", help="Create a pre-populated playground for one tag.")
    p_play.add_argument("part", choices=ALL_PARTS, help="Tag to inspect (e.g. part-04).")
    p_play.add_argument(
        "--ui",
        action="store_true",
        help="Launch `dagster dev` inside the playground immediately.",
    )

    args = parser.parse_args()

    if args.command == "list":
        for tag in ALL_PARTS:
            print(f"  {tag} : {PART_DESCRIPTIONS[tag]}")
        return 0

    if args.command == "playground":
        return run_playground(args.part, launch_ui=args.ui)

    targets = ALL_PARTS if args.all else args.parts
    if not targets:
        parser.error("Specify one or more parts (e.g. part-01) or --all.")

    if args.live and any(t in DOCKER_PARTS for t in targets):
        _check_docker_available()

    results: list[CheckResult] = []
    for tag in targets:
        print(f"==> Verifying {tag} ({'offline + live' if args.live else 'offline'}) ...")
        res = verify_tag(tag, live=args.live, keep=args.keep, verbose=args.verbose)
        results.append(res)
        status = "PASS" if res.passed else "FAIL"
        print(f"    [{status}] {tag} ({res.duration_s}s): {res.summary}")
        if res.error:
            print(f"    ERROR: {res.error}\n")

    print("\n=== Series Verification Summary ===")
    for res in results:
        mark = "OK  " if res.passed else "FAIL"
        print(f"  [{mark}] {res.tag} ({res.duration_s:5.1f}s) | {res.summary}")

    return 0 if all(r.passed for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
