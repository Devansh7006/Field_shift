"""Live weather, 14-day forecast & storm parameter bridge with bounded retries."""

from __future__ import annotations

import time
from typing import Any
import requests

from phase1_ingest import weather_cache
from phase1_ingest.biophysical_features import compute_gdd, compute_vpd_kpa

OPEN_METEO_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"


def fetch_live_weather_bridge(
    lat: float,
    lon: float,
    past_days: int = 3,
    forecast_days: int = 14,
    timeout: int = 12,
) -> dict[str, Any]:
    """Fetch near-real-time observations + 14-day forecast with severe storm/gust markers."""
    t0 = time.perf_counter()
    params = {
        "latitude": round(lat, 4),
        "longitude": round(lon, 4),
        "daily": ",".join(
            [
                "weather_code",
                "temperature_2m_max",
                "temperature_2m_min",
                "precipitation_sum",
                "relative_humidity_2m_mean",
                "wind_speed_10m_max",
                "wind_gusts_10m_max",
                "et0_fao_evapotranspiration",
                "shortwave_radiation_sum",
            ]
        ),
        "past_days": past_days,
        "forecast_days": forecast_days,
        "timezone": "Asia/Kolkata",
    }

    result, cache = weather_cache.forecast(params, lambda: _fetch_daily(params, timeout), _normalize)
    result["cache"] = cache
    if cache != "disabled":
        result["cache_ttl_seconds"] = weather_cache.settings.weather_ttl
    result["latency_ms"] = round((time.perf_counter() - t0) * 1000, 1)
    return result


def _fetch_daily(params, timeout):
    last_exc: Exception | None = None
    daily: dict[str, Any] = {}
    for attempt in range(2):
        try:
            resp = requests.get(OPEN_METEO_FORECAST_URL, params=params, timeout=timeout)
            resp.raise_for_status()
            daily = resp.json().get("daily", {})
            last_exc = None
            break
        except Exception as exc:
            last_exc = exc
            if attempt == 0:
                time.sleep(0.8)
    if last_exc is not None:
        raise last_exc

    return daily


def _normalize(daily):
    dates = daily.get("time", [])
    wcodes = daily.get("weather_code", [0] * len(dates))
    gusts = daily.get("wind_gusts_10m_max", [0.0] * len(dates))
    records: list[dict[str, Any]] = []

    for idx, dt_str in enumerate(dates):
        t_max = daily["temperature_2m_max"][idx]
        t_min = daily["temperature_2m_min"][idx]
        if t_max is None or t_min is None:
            continue
        rh = float(daily["relative_humidity_2m_mean"][idx] or 60.0)
        t_mean = round((float(t_max) + float(t_min)) / 2.0, 2)
        ws_kmh = float(daily["wind_speed_10m_max"][idx] or 0.0)
        gust_kmh = float(gusts[idx] or 0.0) if idx < len(gusts) else 0.0
        wcode = int(wcodes[idx] or 0) if idx < len(wcodes) else 0

        records.append(
            {
                "date": dt_str,
                "temp_max_C": round(float(t_max), 2),
                "temp_min_C": round(float(t_min), 2),
                "temp_mean_C": t_mean,
                "rainfall_mm": round(float(daily["precipitation_sum"][idx] or 0.0), 2),
                "relative_humidity_pct": round(rh, 1),
                "wind_speed_ms": round(ws_kmh / 3.6, 2),
                "wind_gusts_kmh": round(gust_kmh, 1),
                "weather_code": wcode,
                "et0_fao_mm": round(float(daily["et0_fao_evapotranspiration"][idx] or 0.0), 2),
                "solar_irradiance_MJ": round(float(daily["shortwave_radiation_sum"][idx] or 0.0), 2),
                "vpd_kpa": compute_vpd_kpa(t_mean, rh),
                "gdd_base5": compute_gdd(float(t_max), float(t_min), base_c=5.0),
                "heat_stress_ge_35C": float(t_max) >= 35.0,
                "frost_risk_le_4C": float(t_min) <= 4.0,
            }
        )

    return {
        "source": "Open-Meteo NRT + 14-Day Forecast",
        "status": "ok" if records else "error",
        "record_count": len(records),
        "frost_alert_days": sum(1 for r in records if r["frost_risk_le_4C"]),
        "heat_alert_days": sum(1 for r in records if r["heat_stress_ge_35C"]),
        "storm_gust_days": sum(1 for r in records if r["wind_gusts_kmh"] >= 45.0 or r["weather_code"] in (95, 96, 99)),
        "forecast_rain_total_mm": round(sum(r["rainfall_mm"] for r in records), 2),
        "records": records,
    }
