select
    site,
    delivery_date,
    timestamp_utc,
    temperature_2m_c,
    relative_humidity_2m_pct,
    wind_speed_10m_kmh,
    surface_pressure_hpa,
    ingested_at_utc
from {{ source('raw', 'open_meteo_hourly_weather') }}
