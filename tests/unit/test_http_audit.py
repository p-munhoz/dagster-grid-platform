import gzip
import json
from pathlib import Path

import httpx
import pytest

from grid_platform.resources.http_audit import (
    HttpAuditResource,
    raise_for_status_scrubbed,
    scrub_url,
)
from grid_platform.resources.storage import LocalStorageResource


def _read_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def test_scrub_url_redacts_userinfo_and_sensitive_query_params() -> None:
    raw = (
        "https://alice:hunter2@api.example.com:8443/prices"
        "?bzn=FR&key=k-111&api_key=k-222&securityToken=tok-333"
    )
    cleaned = scrub_url(raw)
    assert "alice" not in cleaned
    assert "hunter2" not in cleaned
    assert "k-111" not in cleaned
    assert "k-222" not in cleaned
    assert "tok-333" not in cleaned
    assert "[REDACTED]@api.example.com:8443" in cleaned
    assert "bzn=FR" in cleaned


def test_http_audit_scrubs_headers_urls_bodies_and_401_exception(tmp_path: Path) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    http_audit = HttpAuditResource(
        storage=storage,
        max_body_bytes=256,
    )

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/auth":
            return httpx.Response(
                200,
                json={"access_token": "jwt-super-secret", "expires_in": 3600},
                headers={"Set-Cookie": "session=secret-cookie"},
            )
        if request.url.path == "/unauthorized":
            return httpx.Response(401, text="invalid api key")
        return httpx.Response(200, text="x" * 500)

    transport = httpx.MockTransport(_handler)

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        with http_audit.client(
            run_id="run-abc",
            job_name="market_job",
            transport=transport,
        ) as client:
            client.get(
                "https://user:pass123@api.example.com/auth?key=secret-key&bzn=FR",
                headers={"Authorization": "Bearer jwt-123", "X-API-Key": "k-999"},
            )
            client.get("https://api.example.com/big")
            resp = client.get("https://api.example.com/unauthorized?api_key=leaked-401-key")
            raise_for_status_scrubbed(resp)

    assert "leaked-401-key" not in str(exc_info.value)
    assert "401" in str(exc_info.value)

    audit_files = list((tmp_path / "http_audit" / "run_id=run-abc").glob("*.jsonl"))
    assert len(audit_files) == 1
    raw_audit_text = audit_files[0].read_text(encoding="utf-8")
    secrets = ("pass123", "secret-key", "jwt-123", "k-999", "jwt-super-secret", "leaked-401-key")
    for secret in secrets:
        assert secret not in raw_audit_text

    entries = _read_jsonl(audit_files[0])
    assert len(entries) == 3

    auth_entry, big_entry, err_entry = entries
    assert auth_entry["request_headers"]["authorization"] == "[REDACTED]"
    assert auth_entry["request_headers"]["x-api-key"] == "[REDACTED]"
    assert auth_entry["response_headers"]["set-cookie"] == "[REDACTED]"
    assert json.loads(auth_entry["response_body"]) == {
        "access_token": "[REDACTED]",
        "expires_in": 3600,
    }
    assert big_entry["truncated"] is True
    assert big_entry["response_bytes"] == 500
    assert err_entry["status_code"] == 401


def test_http_audit_records_timeouts_and_connection_errors(tmp_path: Path) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    http_audit = HttpAuditResource(storage=storage)

    def _failing_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/timeout":
            raise httpx.ReadTimeout(f"timed out calling {request.url}")
        raise httpx.ConnectError(f"connection refused for {request.url}")

    transport = httpx.MockTransport(_failing_handler)

    with pytest.raises(httpx.ReadTimeout) as timeout_exc:
        with http_audit.client(run_id="r-net", job_name="j-net", transport=transport) as client:
            client.get("https://api.example.com/timeout?api_key=timeout-secret")
    assert "timeout-secret" not in str(timeout_exc.value)

    with pytest.raises(httpx.ConnectError) as conn_exc:
        with http_audit.client(run_id="r-net", job_name="j-net", transport=transport) as client:
            client.get("https://bob:secretpw@api.example.com/down")
    assert "secretpw" not in str(conn_exc.value)

    audit_files = sorted((tmp_path / "http_audit" / "run_id=r-net").glob("*.jsonl"))
    assert len(audit_files) == 2

    all_text = "".join(f.read_text(encoding="utf-8") for f in audit_files)
    assert "timeout-secret" not in all_text
    assert "secretpw" not in all_text

    entries = [_read_jsonl(f)[0] for f in audit_files]
    assert [e["error_type"] for e in entries] == ["ReadTimeout", "ConnectError"]
    assert all(e["status_code"] is None for e in entries)
    assert all(e["elapsed_ms"] is not None for e in entries)


def test_http_audit_handles_gzip_responses_and_scrubs_redirect_location(
    tmp_path: Path,
) -> None:
    storage = LocalStorageResource(base_dir=str(tmp_path))
    http_audit = HttpAuditResource(storage=storage)

    raw_json = b'{"status":"ok","values":[1,2,3]}'
    compressed = gzip.compress(raw_json)

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/redirect":
            return httpx.Response(
                302,
                headers={"Location": "https://api.example.com/next?token=redirect-secret&bzn=FR"},
            )
        return httpx.Response(
            200,
            content=compressed,
            headers={
                "Content-Encoding": "gzip",
                "Content-Length": str(len(compressed)),
                "Content-Type": "application/json",
            },
        )

    transport = httpx.MockTransport(_handler)

    with http_audit.client(run_id="r-gz", job_name="j-gz", transport=transport) as client:
        redir = client.get("https://api.example.com/redirect")
        assert redir.status_code == 302
        gz_resp = client.get("https://api.example.com/compressed")
        assert gz_resp.status_code == 200
        assert gz_resp.json() == {"status": "ok", "values": [1, 2, 3]}

    audit_files = list((tmp_path / "http_audit" / "run_id=r-gz").glob("*.jsonl"))
    assert len(audit_files) == 1
    raw_audit = audit_files[0].read_text(encoding="utf-8")
    assert "redirect-secret" not in raw_audit

    entries = _read_jsonl(audit_files[0])
    assert len(entries) == 2
    assert "token=%5BREDACTED%5D" in entries[0]["response_headers"]["location"]
    assert "bzn=FR" in entries[0]["response_headers"]["location"]
    assert json.loads(entries[1]["response_body"]) == {"status": "ok", "values": [1, 2, 3]}
