import dagster as dg

from grid_platform.resources.http_audit import (
    HttpAuditResource,
    raise_for_status_scrubbed,
)


class OpenMeteoClientResource(dg.ConfigurableResource):
    """Client for the public Open-Meteo historical weather archive API."""

    http_audit: dg.ResourceDependency[HttpAuditResource]
    base_url: str = "https://archive-api.open-meteo.com/v1"

    def fetch_hourly_archive_raw(
        self,
        latitude: float,
        longitude: float,
        start_date: str,
        end_date: str,
        run_id: str,
        job_name: str,
    ) -> str:
        """Fetch hourly temperature, humidity, wind, and surface pressure archive JSON in UTC."""
        with self.http_audit.client(run_id=run_id, job_name=job_name) as client:
            response = client.get(
                f"{self.base_url}/archive",
                params={
                    "latitude": latitude,
                    "longitude": longitude,
                    "start_date": start_date,
                    "end_date": end_date,
                    "hourly": (
                        "temperature_2m,relative_humidity_2m,wind_speed_10m,surface_pressure"
                    ),
                    "timezone": "UTC",
                },
            )
            raise_for_status_scrubbed(response)
            return response.text
