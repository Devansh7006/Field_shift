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
