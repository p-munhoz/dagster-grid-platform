import dagster as dg
from pydantic import Field


class LoadConfig(dg.Config):
    """Per-asset options that can safely vary per op without breaking slice alignment."""

    preview_rows: int = Field(default=5, ge=1, le=20)
