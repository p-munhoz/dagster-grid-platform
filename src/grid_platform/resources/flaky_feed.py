import dagster as dg

from grid_platform.resources.http_audit import (
    HttpAuditResource,
    raise_for_status_scrubbed,
)


class FlakyFeedClientResource(dg.ConfigurableResource):
    """Client for the local Flaky Feed service used to test sensors, retries, and fallbacks."""

    http_audit: dg.ResourceDependency[HttpAuditResource]
    base_url: str = "http://localhost:8001"

    def list_available_runs(self, run_id: str, job_name: str) -> list[str]:
        """Return available forecast run IDs (e.g. ['2026-11-23T00Z', ...])."""
        with self.http_audit.client(run_id=run_id, job_name=job_name) as client:
            response = client.get(f"{self.base_url}/runs")
            raise_for_status_scrubbed(response)
            payload = response.json()
            return [str(item) for item in payload.get("runs", [])]

    def fetch_forecast_raw(
        self,
        forecast_run_id: str,
        run_id: str,
        job_name: str,
    ) -> str:
        """Fetch verbatim forecast JSON for a single forecast_run_id."""
        with self.http_audit.client(run_id=run_id, job_name=job_name) as client:
            response = client.get(f"{self.base_url}/runs/{forecast_run_id}")
            raise_for_status_scrubbed(response)
            return response.text
