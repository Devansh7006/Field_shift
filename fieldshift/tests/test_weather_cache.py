from contextlib import nullcontext
import os
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock

import pytest
import redis

from phase1_ingest import live_weather_bridge as bridge, weather_cache as cache
from phase2_backend.delta_sync import check_and_sync_live_weather


@pytest.fixture
def weather(monkeypatch):
    monkeypatch.setattr(cache.settings, "redis_url", "redis://127.0.0.1:6379/15")
    monkeypatch.setattr(cache.settings, "weather_ttl", 60)
    fetch = Mock(return_value={
        "time": ["2026-01-01"], "temperature_2m_max": [38], "temperature_2m_min": [20],
        "relative_humidity_2m_mean": [50], "wind_speed_10m_max": [20],
        "wind_gusts_10m_max": [51], "weather_code": [95], "precipitation_sum": [2],
        "et0_fao_evapotranspiration": [3], "shortwave_radiation_sum": [18],
    })
    monkeypatch.setattr(bridge, "_fetch_daily", fetch)
    return fetch


def test_disabled(weather, monkeypatch):
    monkeypatch.setattr(cache.settings, "weather_ttl", 0)
    monkeypatch.setattr(cache, "client", lambda url: pytest.fail("Redis accessed"))
    assert bridge.fetch_live_weather_bridge(1, 2)["cache"] == "disabled"


def test_cache_failure(weather, monkeypatch):
    store = Mock()
    monkeypatch.setattr(cache, "client", lambda url: store)
    store.pipeline.side_effect = redis.ConnectionError()
    assert bridge.fetch_live_weather_bridge(1, 2)["cache"] == "bypass"
    store.pipeline.side_effect = None
    pipe = Mock()
    store.pipeline.return_value = nullcontext(pipe)
    pipe.get.return_value.ttl.return_value.execute.return_value = [b"broken", 40]
    store.set.side_effect = redis.TimeoutError()
    result = bridge.fetch_live_weather_bridge(1, 2)
    assert result["cache"] == "bypass" and result["storm_gust_days"] == 1
    assert weather.call_count == 2


@pytest.mark.skipif(not os.getenv("TEST_REDIS_URL"), reason="requires dedicated Redis test DB")
def test_redis_lifecycle(weather, monkeypatch):
    url = os.environ["TEST_REDIS_URL"]
    monkeypatch.setattr(cache.settings, "redis_url", url)
    # Unique test coordinates keep test records separate from ordinary queries.
    lat = 10 + (time.time_ns() % 100000) / 10000
    def read(i):
        return check_and_sync_live_weather(str(i), lat, 71)

    with ThreadPoolExecutor(max_workers=8) as pool:
        runs = list(pool.map(read, range(12)))
    assert weather.call_count == 1
    assert sum(r["sync_action"] == "redis_hit" for r in runs) == 11
    assert all(r["storm_gust_days"] == 1 for r in runs)
    bridge.fetch_live_weather_bridge(lat, 72)
    bridge.fetch_live_weather_bridge(lat, 71, forecast_days=7)
    assert weather.call_count == 3
    monkeypatch.setattr(cache.settings, "weather_ttl", 1)
    assert read(1)["cache"] == "miss"
    assert read(2)["cache"] == "hit"
    time.sleep(1.1)
    assert read(3)["cache"] == "miss"
    weather.return_value = {}
    assert bridge.fetch_live_weather_bridge(lat, 73)["status"] == "error"
    assert bridge.fetch_live_weather_bridge(lat, 73)["cache"] == "miss"
    weather.side_effect = RuntimeError("upstream failure")
    with pytest.raises(RuntimeError):
        bridge.fetch_live_weather_bridge(lat, 73)


def test_settings_handles_blank_ttl_and_quoted_redis_url():
    import os
    import subprocess
    import sys

    env = {
        **os.environ,
        "FIELDSHIFT_WEATHER_TTL_SECONDS": "",
        "FIELDSHIFT_REDIS_URL": ' "redis://localhost:6379/0" ',
    }
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            "from config.settings import settings; assert settings.weather_ttl == 600; assert settings.redis_url == 'redis://localhost:6379/0'",
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


def test_delta_sync_falls_back_to_sqlite_when_redis_and_upstream_fail(monkeypatch):
    from phase2_backend import delta_sync

    monkeypatch.setattr(delta_sync.weather_cache, "enabled", lambda: True)
    monkeypatch.setattr(
        delta_sync,
        "fetch_live_weather_bridge",
        lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("Open-Meteo timeout")),
    )
    monkeypatch.setattr(
        delta_sync,
        "_load_valid_sqlite_forecast",
        lambda zone_id, t0: {
            "source": "SQLite DB Verified (14d Forecast up to date)",
            "cache": "sqlite",
            "status": "ok",
            "sync_action": "db_match_skip",
            "records": [{"date": "2026-12-27"}],
        },
    )

    res = delta_sync.check_and_sync_live_weather("FRM_MRT_DAURALA_01", 29.1, 77.7)
    assert res["cache"] == "sqlite"
    assert res["sync_action"] == "db_match_skip"
    assert "SQLite DB Fallback" in res["source"]
    assert "RuntimeError" in res["source"]


def test_cached_json_hit_malformed_and_bypass(monkeypatch):
    from contextlib import nullcontext
    from unittest.mock import Mock
    import redis as redis_mod

    monkeypatch.setattr(cache.settings, "redis_url", "redis://127.0.0.1:6379/15")
    monkeypatch.setattr(cache.settings, "weather_ttl", 600)

    store = Mock()
    monkeypatch.setattr(cache, "client", lambda url: store)

    # 1. Valid hit
    pipe = Mock()
    store.pipeline.return_value = nullcontext(pipe)
    pipe.get.return_value.ttl.return_value.execute.return_value = [b'{"status": "ok", "v": 1}', 500]
    val, st = cache.cached_json("dem:v1", (29.1, 77.7), 86400, lambda: {"status": "ok", "v": 2})
    assert st == "hit" and val["v"] == 1

    # 2. Malformed JSON deleted then stored cleanly on miss
    pipe.get.return_value.ttl.return_value.execute.return_value = [b"{bad", 500]
    val2, st2 = cache.cached_json("dem:v1", (29.1, 77.7), 86400, lambda: {"status": "ok", "v": 3})
    store.delete.assert_called_once()
    store.set.assert_called_once()
    assert st2 == "miss" and val2["v"] == 3

    # 3. Redis connection error falls back cleanly with bypass
    store.pipeline.side_effect = redis_mod.ConnectionError("down")
    val3, st3 = cache.cached_json("soil:v1", (29.1, 77.7), 86400, lambda: {"status": "ok", "v": 4})
    assert st3 == "bypass" and val3["v"] == 4
