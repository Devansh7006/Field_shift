# Open-Meteo forecast caching

From the fork root, use PowerShell with the backend virtual environment activated.

```powershell
Set-Location fieldshift
python -m pip install -r requirements.txt
docker compose -p fieldshift-cache -f compose.redis.yaml up -d --wait
$env:FIELDSHIFT_REDIS_URL="redis://127.0.0.1:6379/0"
$env:FIELDSHIFT_WEATHER_TTL_SECONDS="600"
python -m uvicorn phase2_backend.monitor_app:app --host 127.0.0.1 --port 8000
```

If Redis already listens on port 6379, use that instance and skip Compose. To run with Kafka, install requirements-kafka.txt and use `./start-kafka.ps1` instead of the uvicorn line. For persistent settings put the two environment values in fieldshift/.env and restart. Never commit credentials.

Run a fresh analysis twice for the same location within ten minutes. Open-Meteo should show Redis hit on the second run. To inspect remaining seconds in another terminal from the backend folder:

```powershell
docker compose -p fieldshift-cache -f compose.redis.yaml exec -T redis redis-cli --scan --pattern "fieldshift:openmeteo:*"
```

Copy a returned key into `redis-cli TTL <key>` using the same Docker command prefix. A hit does not reset expiry. The first request after expiry refreshes the forecast. The key includes the India calendar date, coordinates rounded as sent to Open-Meteo, history and forecast lengths, TTL and format version. Only weather data is cached. Cache results are shared across parcels with identical query parameters. Agent 1 still persists telemetry in SQLite.

The default TTL is 600 seconds. A blank URL or nonpositive TTL restores the original SQLite coverage check. With Redis enabled, forecast coverage in SQLite cannot override expiry. Redis connection failures cause a direct upstream request. Upstream errors are not cached. The cache is disposable and local Compose limits it to 128 MB with LRU eviction. Concurrent requests for one key share a fetch within one backend process. Separate processes may refresh simultaneously. Forecasts may be stale during the TTL. This does not cache GDACS/EONET alerts or change Kafka.

For the integration test, set TEST_REDIS_URL to a dedicated Redis test database such as redis://127.0.0.1:6379/15 and run `python -m pytest -q tests/test_weather_cache.py`. It uses real Redis with simulated weather responses. Without this variable the Redis integration test skips.
