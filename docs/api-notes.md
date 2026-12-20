# Open Energy API Notes (Verified 2026-12-07)

All four data sources used in this repository require **no account and no API key**.

## 1. Energy-Charts (Fraunhofer ISE)
- **Spot prices**: `GET https://api.energy-charts.info/price?bzn=FR&start=YYYY-MM-DD&end=YYYY-MM-DD`
- **Public power mix**: `GET https://api.energy-charts.info/public_power?country=fr&start=YYYY-MM-DD&end=YYYY-MM-DD`
- **License**: `CC BY 4.0` (source: Bundesnetzagentur | SMARD.de).
- **Verified quirks**:
  - **15-minute resolution**: returns 96 intervals for a normal day (92 on spring DST transition, 100 on autumn DST transition).
  - **Local CET/CEST boundaries**: `start=2026-12-01` starts at `1796079600` (`2026-11-30T23:00:00Z` = `2026-12-01T00:00:00+01:00` in `Europe/Paris`). Always store UTC and derive the business `delivery_date` in `Europe/Paris`.

## 2. eSett Open Data (Nordic Imbalance Settlement)
- **MBA discovery**: `GET https://api.opendata.esett.com/EXP14/MBAOptions` (case-sensitive: `MBAOptions`, not `MbaOptions`).
- **Prices**: `GET https://api.opendata.esett.com/EXP14/Prices?start=...Z&end=...Z&mba=10YFI_1________U`
- **Volumes**: `GET https://api.opendata.esett.com/EXP16/Volumes?start=...Z&end=...Z&mba=10YFI_1________U`
- **Verified quirks**:
  - **Non-uniform EIC codes**: Finland/Norway use underscores (`10YFI_1________U`), Denmark uses dashes (`10YDK-1--------W`). Passing a hyphenated FI code returns HTTP 200 with `[]` (silent empty response). Always discover codes via `/MBAOptions`.
  - **Publication lag**: `EXP14/Prices` is available within days, while `EXP16/Volumes` lags by ~10–14 days for settlement.
  - **Legitimate nulls**: `windOffshore` is `null` for Finland (`FI`); count nulls explicitly rather than dropping rows.

## 3. Elexon Insights / BMRS (UK)
- **Half-hourly generation (XML)**: `GET https://data.elexon.co.uk/bmrs/api/v1/datasets/FUELHH?publishDateTimeFrom=...Z&publishDateTimeTo=...Z&format=xml`
- **XML shape**: `<DatasetResponseOfAugmentedOutturnData><Data><AugmentedOutturnData>...</AugmentedOutturnData></Data></DatasetResponseOfAugmentedOutturnData>`.
- **Use in series**: streaming `iterparse` XML parsing, `PascalCase -> snake_case` normalization, chunked loading.

## 4. Open-Meteo (Weather Archive & Forecasts)
- **Archive**: `GET https://archive-api.open-meteo.com/v1/archive?latitude=59.3293&longitude=18.0686&start_date=YYYY-MM-DD&end_date=YYYY-MM-DD&hourly=temperature_2m,relative_humidity_2m,wind_speed_10m,surface_pressure&timezone=UTC`
- **Verified quirk**: ISO8601 timestamps omit the trailing `Z` even when `timezone=UTC` is requested; attach UTC timezone explicitly on parse.
