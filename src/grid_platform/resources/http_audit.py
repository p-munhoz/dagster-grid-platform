import json
import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from time import perf_counter
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import dagster as dg
import httpx

from grid_platform.resources.storage import BaseStorageResource

REDACTED = "[REDACTED]"
SENSITIVE_HEADERS = frozenset(
    {
        "authorization",
        "proxy-authorization",
        "x-api-key",
        "api-key",
        "x-auth-token",
        "cookie",
        "set-cookie",
    }
)
URL_HEADERS = frozenset({"location", "referer", "content-location"})
STRIP_REBUILT_HEADERS = frozenset({"content-encoding", "content-length"})
SENSITIVE_QUERY_PARAMS = frozenset(
    {
        "key",
        "api_key",
        "apikey",
        "token",
        "access_token",
        "refresh_token",
        "id_token",
        "securitytoken",
        "auth",
        "secret",
        "client_secret",
        "password",
        "sig",
        "signature",
    }
)
SENSITIVE_BODY_KEYS = frozenset(
    {
        "access_token",
        "refresh_token",
        "id_token",
        "token",
        "api_key",
        "apikey",
        "secret",
        "client_secret",
        "password",
    }
)

_URL_IN_TEXT_RE = re.compile(r"https?://[^\s'\"<>]+")


def scrub_headers(headers: httpx.Headers) -> dict[str, str]:
    """Return a copy of HTTP headers with credential values and embedded URLs scrubbed."""
    scrubbed: dict[str, str] = {}
    for key, value in headers.items():
        lower = key.lower()
        if lower in SENSITIVE_HEADERS:
            scrubbed[key] = REDACTED
        elif lower in URL_HEADERS:
            scrubbed[key] = scrub_url(value)
        else:
            scrubbed[key] = value
    return scrubbed


def scrub_url(raw_url: str) -> str:
    """Redact userinfo credentials (user:pass@host) and sensitive query params in a URL."""
    parts = urlsplit(raw_url)

    netloc = parts.netloc
    if parts.username is not None or parts.password is not None:
        host = parts.hostname or ""
        if ":" in host:
            host = f"[{host}]"
        port_part = f":{parts.port}" if parts.port is not None else ""
        netloc = f"{REDACTED}@{host}{port_part}"

    query = parts.query
    if query:
        scrubbed_pairs = [
            (k, REDACTED if k.lower() in SENSITIVE_QUERY_PARAMS else v)
            for k, v in parse_qsl(query, keep_blank_values=True)
        ]
        query = urlencode(scrubbed_pairs)

    return urlunsplit((parts.scheme, netloc, parts.path, query, parts.fragment))


def scrub_text_urls(text: str) -> str:
    """Scrub any embedded URLs inside exception messages or error strings."""
    return _URL_IN_TEXT_RE.sub(lambda m: scrub_url(m.group(0)), text)


def _redact_json_node(node: Any) -> Any:
    if isinstance(node, dict):
        return {
            k: REDACTED if k.lower() in SENSITIVE_BODY_KEYS else _redact_json_node(v)
            for k, v in node.items()
        }
    if isinstance(node, list):
        return [_redact_json_node(item) for item in node]
    return node


def scrub_response_body(raw_bytes: bytes, max_body_bytes: int) -> tuple[str, bool]:
    """Scrub known credential keys in JSON bodies, then truncate to max_body_bytes.

    Non-JSON bodies are decoded and truncated as received; only JSON keys in
    SENSITIVE_BODY_KEYS are redacted automatically.
    """
    decoded = raw_bytes.decode("utf-8", errors="replace")
    try:
        parsed = json.loads(decoded)
    except ValueError:
        text = decoded
    else:
        text = json.dumps(_redact_json_node(parsed), separators=(",", ":"))

    encoded = text.encode("utf-8")
    truncated = len(encoded) > max_body_bytes
    if truncated:
        text = encoded[:max_body_bytes].decode("utf-8", errors="replace")
    return text, truncated


def raise_for_status_scrubbed(response: httpx.Response) -> None:
    """Raise httpx.HTTPStatusError with any URL credentials redacted from the message."""
    if not response.is_error:
        return
    clean_url = scrub_url(str(response.request.url))
    message = (
        f"Client/Server error '{response.status_code} {response.reason_phrase}' "
        f"for url '{clean_url}'"
    )
    raise httpx.HTTPStatusError(message, request=response.request, response=response)


class AuditTransport(httpx.BaseTransport):
    """httpx transport wrapper capturing responses, timeouts, and connection errors."""

    def __init__(
        self,
        wrapped: httpx.BaseTransport,
        run_id: str,
        job_name: str,
        max_body_bytes: int,
        record_entry: Callable[[dict[str, Any]], None],
    ) -> None:
        self._wrapped = wrapped
        self._run_id = run_id
        self._job_name = job_name
        self._max_body_bytes = max_body_bytes
        self._record_entry = record_entry

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        raw_url = str(request.url)
        t0 = perf_counter()

        try:
            response = self._wrapped.handle_request(request)
            raw_bytes = response.read()
        except Exception as exc:
            elapsed_ms = round((perf_counter() - t0) * 1000.0, 2)
            scrubbed_msg = scrub_text_urls(str(exc))
            self._record_entry(
                {
                    "timestamp_utc": datetime.now(UTC).isoformat(),
                    "run_id": self._run_id,
                    "job_name": self._job_name,
                    "method": request.method,
                    "url": scrub_url(raw_url),
                    "request_headers": scrub_headers(request.headers),
                    "status_code": None,
                    "error_type": type(exc).__name__,
                    "error_message": scrubbed_msg,
                    "elapsed_ms": elapsed_ms,
                    "response_headers": {},
                    "response_bytes": 0,
                    "truncated": False,
                    "response_body": None,
                }
            )
            if isinstance(exc, httpx.HTTPError) and scrubbed_msg != str(exc):
                raise type(exc)(scrubbed_msg) from None
            raise

        elapsed_ms = round((perf_counter() - t0) * 1000.0, 2)
        preview_text, truncated = scrub_response_body(raw_bytes, self._max_body_bytes)
        self._record_entry(
            {
                "timestamp_utc": datetime.now(UTC).isoformat(),
                "run_id": self._run_id,
                "job_name": self._job_name,
                "method": request.method,
                "url": scrub_url(raw_url),
                "request_headers": scrub_headers(request.headers),
                "status_code": response.status_code,
                "error_type": None,
                "error_message": None,
                "elapsed_ms": elapsed_ms,
                "response_headers": scrub_headers(response.headers),
                "response_bytes": len(raw_bytes),
                "truncated": truncated,
                "response_body": preview_text,
            }
        )

        rebuilt_headers = [
            (k, v)
            for k, v in response.headers.multi_items()
            if k.lower() not in STRIP_REBUILT_HEADERS
        ]
        return httpx.Response(
            status_code=response.status_code,
            headers=rebuilt_headers,
            content=raw_bytes,
            request=request,
            extensions=response.extensions,
        )

    def close(self) -> None:
        self._wrapped.close()


class HttpAuditResource(dg.ConfigurableResource):
    """Records outbound HTTP exchanges (responses and transport errors) as JSONL by run_id."""

    storage: dg.ResourceDependency[BaseStorageResource]
    max_body_bytes: int = 65_536
    timeout_seconds: float = 30.0

    def create_base_transport(self) -> httpx.BaseTransport:
        """Override in tests to inject httpx.MockTransport without changing API clients."""
        return httpx.HTTPTransport()

    @contextmanager
    def client(
        self,
        run_id: str,
        job_name: str,
        transport: httpx.BaseTransport | None = None,
    ) -> Iterator[httpx.Client]:
        """Yield an httpx.Client whose transport audits every request, response, and error."""
        entries: list[dict[str, Any]] = []

        def _flush() -> None:
            if not entries:
                return
            audit_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
            self.storage.write_http_audit_jsonl(
                run_id=run_id,
                audit_id=audit_id,
                entries=list(entries),
            )
            entries.clear()

        base_transport = transport if transport is not None else self.create_base_transport()
        wrapped_transport = AuditTransport(
            wrapped=base_transport,
            run_id=run_id,
            job_name=job_name,
            max_body_bytes=self.max_body_bytes,
            record_entry=entries.append,
        )

        with httpx.Client(timeout=self.timeout_seconds, transport=wrapped_transport) as http_client:
            try:
                yield http_client
            finally:
                _flush()
