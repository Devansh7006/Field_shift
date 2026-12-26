# Agent 1 Caching & TTL Guide

From the fork root, use PowerShell with the backend virtual environment activated.

```powershell
Set-Location fieldshift
python -m pip install -r requirements.txt
docker compose -p fieldshift-cache -f compose.redis.yaml up -d --wait
$env:FIELDSHIFT_REDIS_URL="redis://127.0.0.1:6379/0"
$env:FIELDSHIFT_WEATHER_TTL_SECONDS="600"
$env:FIELDSHIFT_CELL_TTL_SECONDS="900"
$env:FIELDSHIFT_STATIC_TTL_SECONDS="86400"
python -m uvicorn phase2_backend.monitor_app:app --host 127.0.0.1 --port 8000
```

If Redis already listens on port 6379, use that instance and skip Compose. To run with Kafka, install `requirements-kafka.txt` and use `./start-kafka.ps1` instead of the uvicorn line. For persistent settings put the environment values in `fieldshift/.env` and restart. Never commit credentials.

### Fetcher TTLs & Cache Layers

| Fetcher | Primary Persistence | Redis Namespace & Default TTL | Fallback When Redis Is Off |
|---|---|---|---|
| **Open-Meteo** | SQLite `DailyTelemetry` | `fieldshift:openmeteo:v1` (`600s` / 10 min) | SQLite 14-day forecast coverage (`SQLite reuse`), or direct API |
| **NASA POWER** | SQLite delta sync | `fieldshift:nasacell:v1` (`900s` / 15 min per 0.25° cell) | Process-local 900s cell cache (`Memory cache`) |
| **Sentinel-2 STAC** | SQLite `ParcelHeatmap` | `fieldshift:stacmeta:v1` (`900s` / 15 min per 0.1° cell) | Process-local 900s STAC check + SQLite raster |
| **Copernicus DEM** | Permanent SQLite `ParcelHeatmap.elevation_json` | `fieldshift:dem:v1` (`86400s` / 24 hr) | SQLite DB reuse (`SQLite reuse · Static`) |
| **ISRIC SoilGrids** | Permanent SQLite `FarmParcel.soilgrids_json` | `fieldshift:soil:v1` (`86400s` / 24 hr) | SQLite DB reuse (`SQLite reuse · Static`) |

Run a fresh analysis twice for the same location within ten minutes. Open-Meteo should show `Redis hit · TTL 600s` on the second run. To inspect remaining seconds in another terminal from the backend folder:

```powershell
docker compose -p fieldshift-cache -f compose.redis.yaml exec -T redis redis-cli --scan --pattern "fieldshift:*"
```

Copy a returned key into `redis-cli TTL <key>` using the same Docker command prefix. A hit does not reset expiry. The first request after expiry refreshes the data. Upstream errors are not cached. With Redis disabled, blank URL, or nonpositive TTL, FieldShift uses SQLite coverage and in-process spatial caches seamlessly. Live GDACS/EONET hazard alerts are intentionally not cached.

For the integration test, set `TEST_REDIS_URL` to a dedicated Redis test database such as `redis://127.0.0.1:6379/15` and run `python -m pytest -q tests/test_weather_cache.py`. It uses real Redis with simulated responses. Without this variable the live Redis integration test skips.
