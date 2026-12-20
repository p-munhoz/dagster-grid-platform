import time

import dagster as dg

from grid_platform.resources.http_audit import (
    HttpAuditResource,
    raise_for_status_scrubbed,
)


class EnergyChartsClientResource(dg.ConfigurableResource):
    """Client for the public Energy-Charts API (Fraunhofer ISE)."""

    http_audit: dg.ResourceDependency[HttpAuditResource]
    base_url: str = "https://api.energy-charts.info"
    max_retries: int = 3
    retry_backoff_seconds: float = 1.5

    def fetch_spot_prices_raw(
        self,
        bidding_zone: str,
        start_date: str,
        end_date: str,
        run_id: str,
        job_name: str,
    ) -> str:
        """Fetch verbatim JSON for [start_date, end_date], retrying HTTP 429 with backoff."""
        with self.http_audit.client(run_id=run_id, job_name=job_name) as client:
            for attempt in range(self.max_retries + 1):
                response = client.get(
                    f"{self.base_url}/price",
                    params={"bzn": bidding_zone, "start": start_date, "end": end_date},
                )
                if response.status_code == 429 and attempt < self.max_retries:
                    retry_after = response.headers.get("Retry-After")
                    if retry_after and retry_after.isdigit():
                        delay = float(retry_after)
                    else:
                        delay = self.retry_backoff_seconds * (2**attempt)
                    time.sleep(delay)
                    continue

                raise_for_status_scrubbed(response)
                return response.text

        raise RuntimeError("Exhausted retries fetching Energy-Charts spot prices")
