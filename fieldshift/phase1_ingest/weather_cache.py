"""Cache successful Open-Meteo forecasts across runs on the backend host."""
import json
import logging
import threading
import zlib
from datetime import datetime, timedelta, timezone
from functools import lru_cache

import redis

from config.settings import settings

# Bound lock memory while coalescing simultaneous requests in this process.
_locks = [threading.Lock() for _ in range(128)]
_log = logging.getLogger(__name__)


def enabled():
    return bool(settings.redis_url) and settings.weather_ttl > 0


@lru_cache(maxsize=1)
def client(url):
    return redis.Redis.from_url(url, socket_connect_timeout=1.0, socket_timeout=1.0)


def forecast(params, fetch, normalize):
    if not enabled():
        return normalize(fetch()), "disabled"

    day = datetime.now(timezone(timedelta(hours=5, minutes=30))).date()
    key = (f"fieldshift:openmeteo:v1:{settings.weather_ttl}:{day}:{params['latitude']}:{params['longitude']}:"
           f"{params['past_days']}:{params['forecast_days']}")
    ttl = settings.weather_ttl
    with _locks[zlib.crc32(key.encode("utf-8")) % len(_locks)]:
        try:
            store = client(settings.redis_url)
            with store.pipeline() as pipe:
                data, remaining = pipe.get(key).ttl(key).execute()
        except (redis.RedisError, ValueError, OSError):
            _log.warning("Redis unavailable, fetching Open-Meteo directly")
            return normalize(fetch()), "bypass"

        if data and 0 <= remaining <= ttl:
            try:
                cached = normalize(json.loads(data))
                if cached["status"] == "ok":
                    return cached, "hit"
            except (ValueError, TypeError, AttributeError, KeyError, IndexError, OverflowError):
                _log.warning("Ignoring malformed cached forecast")
                try:
                    store.delete(key)
                except (redis.RedisError, OSError):
                    pass

        daily = fetch()
        result = normalize(daily)
        if result["status"] == "ok":
            try:
                store.set(key, json.dumps(daily, allow_nan=False), ex=ttl)
            except (redis.RedisError, ValueError, OSError):
                _log.warning("Could not cache Open-Meteo response")
                return result, "bypass"
        return result, "miss"
