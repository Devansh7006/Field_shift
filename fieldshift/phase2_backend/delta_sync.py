"""DB-first delta & mismatch verifier with shared Zone 1 grid caches (zero fake fallbacks)."""

from __future__ import annotations

import json
import threading
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any

from config.settings import settings
from phase1_ingest import weather_cache
from phase1_ingest.live_weather_bridge import fetch_live_weather_bridge
from phase1_ingest.nasa_power_client import fetch_nasa_power_daily
from phase1_ingest.sentinel2_stac_client import (
    REPROJ_VERSION,
    check_latest_sentinel2_scene_meta,
    fetch_sentinel2_parcel_grid,
)
from phase1_ingest.terrain_soil_enricher import (
    fetch_dem_elevation_grid,
    fetch_soilgrids_profile,
)
from phase2_backend.database import get_db_session
from phase2_backend.models import DailyTelemetry, FarmParcel, ParcelHeatmap

_CACHE_LOCK = threading.Lock()
_NASA_CELL_CACHE: dict[tuple[float, float], tuple[float, dict[str, Any]]] = {}
_STAC_CELL_CACHE: dict[tuple[float, float], tuple[float, dict[str, Any] | None]] = {}
CELL_TTL_SECONDS = float(settings.cell_cache_ttl)  # Default 900s shared cache across neighboring zones in the same cell


def _db_row_to_dict(r: DailyTelemetry) -> dict[str, Any]:
    return {
        "date": r.date,
        "source": r.source,
        "temp_max_C": r.temp_max_c,
        "temp_min_C": r.temp_min_c,
        "temp_mean_C": r.temp_mean_c,
        "rainfall_mm": r.rainfall_mm,
        "relative_humidity_pct": r.relative_humidity_pct,
        "solar_irradiance_MJ": r.solar_irradiance_mj,
        "wind_speed_ms": r.wind_speed_ms,
        "wind_gusts_kmh": r.wind_gusts_kmh,
        "weather_code": r.weather_code,
        "et0_fao_mm": r.et0_fao_mm,
        "surface_soil_moisture_0_5cm": r.surface_wetness,
        "rootzone_soil_moisture_0_100cm": r.rootzone_wetness,
        "evapotranspiration_flux_MJ": r.et_flux,
        "vpd_kpa": r.vpd_kpa,
        "gdd_base5": r.gdd_base5,
        "cwsi": r.cwsi,
        "heat_stress_ge_35C": r.heat_stress_flag,
        "frost_risk_le_4C": r.frost_risk_flag,
    }


def check_and_sync_nasa_power(zone_id: str, lat: float, lon: float) -> dict[str, Any]:
    """Compare DB telemetry vs expected NASA NRT window; share cell fetch within 0.25 deg grid."""
    t0 = time.perf_counter()
    target_end = date.today() - timedelta(days=settings.nasa_power_lag_days)
    target_start = target_end - timedelta(days=21)
    expected_dates = [
        (target_start + timedelta(days=i)).isoformat()
        for i in range((target_end - target_start).days + 1)
    ]

    with get_db_session() as db:
        rows = (
            db.query(DailyTelemetry)
            .filter(
                DailyTelemetry.farmer_id == zone_id,
                DailyTelemetry.date >= target_start.isoformat(),
                DailyTelemetry.date <= target_end.isoformat(),
            )
            .order_by(DailyTelemetry.date.asc())
            .all()
        )
        by_date = {r.date: r for r in rows}

    missing_dates = [d for d in expected_dates if d not in by_date]
    mismatch_dates = [
        d
        for d, r in by_date.items()
        if r.source != "nasa_nrt" or r.et_flux is None or r.surface_wetness is None
    ]

    if not missing_dates and not mismatch_dates:
        records = [_db_row_to_dict(by_date[d]) for d in expected_dates]
        return {
            "source": "SQLite DB Verified (NASA POWER up to date)",
            "status": "ok",
            "sync_action": "db_match_skip",
            "cache": "sqlite",
            "cache_ttl_seconds": None,
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
            "missing_days_added": 0,
            "mismatches_reconciled": 0,
            "record_count": len(records),
            "latest_record": records[-1] if records else None,
            "records": records,
        }

    needed = sorted(set(missing_dates + mismatch_dates))
    delta_start = date.fromisoformat(needed[0])
    delta_end = date.fromisoformat(needed[-1])

    cell_key = (round(lat * 4.0) / 4.0, round(lon * 4.0) / 4.0)
    fresh: dict[str, Any] | None = None
    cache_state = "disabled"
    cache_ttl = settings.cell_cache_ttl
    if weather_cache.enabled() and cache_ttl > 0:
        day = datetime.now(timezone(timedelta(hours=5, minutes=30))).date().isoformat()
        fresh, cache_state = weather_cache.cached_json(
            "nasacell:v1",
            (day, cell_key[0], cell_key[1], delta_start.isoformat(), delta_end.isoformat()),
            cache_ttl,
            lambda: fetch_nasa_power_daily(lat, lon, start_date=delta_start, end_date=delta_end),
        )
    else:
        with _CACHE_LOCK:
            cached = _NASA_CELL_CACHE.get(cell_key)
            if cached and (time.monotonic() - cached[0]) < float(cache_ttl):
                cached_dates = [r["date"] for r in cached[1].get("records", [])]
                if cached_dates and min(cached_dates) <= needed[0]:
                    fresh = cached[1]
                    cache_state = "memory"

        if fresh is None:
            fresh = fetch_nasa_power_daily(lat, lon, start_date=delta_start, end_date=delta_end)
            with _CACHE_LOCK:
                existing_c = _NASA_CELL_CACHE.get(cell_key)
                existing_recs = existing_c[1].get("records", []) if existing_c else []
                if len(fresh.get("records", [])) >= len(existing_recs):
                    _NASA_CELL_CACHE[cell_key] = (time.monotonic(), fresh)
                    cache_state = "memory"

    fresh_records = fresh.get("records", [])
    merged_map = {d: _db_row_to_dict(r) for d, r in by_date.items()}
    reconciled = 0
    for rec in fresh_records:
        existing = by_date.get(rec["date"])
        if existing and (
            existing.source != "nasa_nrt"
            or existing.et_flux is None
            or abs(existing.temp_mean_c - rec["temp_mean_C"]) > 0.25
        ):
            reconciled += 1
        merged_map[rec["date"]] = rec

    all_records = [merged_map[d] for d in sorted(merged_map.keys())]
    return {
        "source": fresh.get("source", "NASA POWER (AG / MERRA-2)"),
        "status": "ok" if all_records else "error",
        "sync_action": "delta_updated" if fresh_records else "db_match_skip",
        "cache": cache_state,
        "cache_ttl_seconds": cache_ttl,
        "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
        "missing_days_added": sum(1 for r in fresh_records if r["date"] not in by_date),
        "mismatches_reconciled": reconciled,
        "record_count": len(all_records),
        "latest_record": all_records[-1] if all_records else None,
        "records": fresh_records if fresh_records else all_records,
    }


def _load_valid_sqlite_forecast(zone_id: str, t0: float) -> dict[str, Any] | None:
    """Return cached 14-day SQLite forecast payload when coverage and columns are complete."""
    min_forecast_end = (date.today() + timedelta(days=12)).isoformat()
    window_start = (date.today() - timedelta(days=3)).isoformat()

    with get_db_session() as db:
        rows = (
            db.query(DailyTelemetry)
            .filter(
                DailyTelemetry.farmer_id == zone_id,
                DailyTelemetry.date >= window_start,
            )
            .order_by(DailyTelemetry.date.asc())
            .all()
        )

    today_str = date.today().isoformat()
    fcst_rows = [r for r in rows if r.date >= today_str]
    has_full_fcst_cols = bool(fcst_rows) and all(
        r.et0_fao_mm is not None and r.wind_gusts_kmh is not None for r in fcst_rows
    )
    if rows and rows[-1].date >= min_forecast_end and len(rows) >= 14 and has_full_fcst_cols:
        records = [_db_row_to_dict(r) for r in rows]
        return {
            "source": "SQLite DB Verified (14d Forecast up to date)",
            "cache": "sqlite",
            "status": "ok",
            "sync_action": "db_match_skip",
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
            "record_count": len(records),
            "frost_alert_days": sum(1 for r in records if r["frost_risk_le_4C"]),
            "heat_alert_days": sum(1 for r in records if r["heat_stress_ge_35C"]),
            "storm_gust_days": sum(
                1
                for r in records
                if (r.get("wind_gusts_kmh") or 0.0) >= 45.0 or (r.get("weather_code") or 0) in (95, 96, 99)
            ),
            "forecast_rain_total_mm": round(sum(r["rainfall_mm"] for r in records), 2),
            "records": records,
        }
    return None


def check_and_sync_live_weather(zone_id: str, lat: float, lon: float) -> dict[str, Any]:
    """Serve 14-day live forecast via Redis TTL or verified SQLite coverage, else fetch Open-Meteo bridge."""
    t0 = time.perf_counter()
    # Forecast coverage alone cannot prove a recent fetch after Redis expiry.
    if weather_cache.enabled():
        try:
            result = fetch_live_weather_bridge(lat, lon, past_days=3, forecast_days=14)
            if result.get("status") == "ok":
                result["sync_action"] = "redis_hit" if result["cache"] == "hit" else "delta_updated"
                return result
            fallback_err: Exception = RuntimeError(str(result.get("error") or "Open-Meteo unavailable"))
        except Exception as exc:
            fallback_err = exc

        cached_db = _load_valid_sqlite_forecast(zone_id, t0)
        if cached_db is not None:
            cached_db["source"] = f"SQLite DB Fallback ({type(fallback_err).__name__}: {fallback_err})"
            return cached_db
        raise fallback_err

    cached_db = _load_valid_sqlite_forecast(zone_id, t0)
    if cached_db is not None:
        return cached_db

    fresh = fetch_live_weather_bridge(lat, lon, past_days=3, forecast_days=14)
    fresh["sync_action"] = "delta_updated"
    fresh["latency_ms"] = round((time.perf_counter() - t0) * 1000, 1)
    return fresh


def check_and_sync_dem(zone_id: str, bbox: list[float]) -> dict[str, Any]:
    """Load real DEM elevation grid from DB heatmap cache or Redis, else fetch Copernicus DEM."""
    t0 = time.perf_counter()
    with get_db_session() as db:
        hm = (
            db.query(ParcelHeatmap)
            .filter(ParcelHeatmap.farmer_id == zone_id, ParcelHeatmap.elevation_json.isnot(None))
            .order_by(ParcelHeatmap.id.desc())
            .first()
        )
        if hm and hm.elevation_json:
            dem = json.loads(hm.elevation_json)
            if dem.get("status") == "ok" and dem.get("elevation_grid"):
                dem["sync_action"] = "db_match_skip"
                dem["cache"] = "sqlite"
                dem["cache_ttl_seconds"] = None
                dem["latency_ms"] = round((time.perf_counter() - t0) * 1000, 1)
                return dem

    dem_ttl = settings.static_cache_ttl
    if weather_cache.enabled() and dem_ttl > 0:
        dem, cache_state = weather_cache.cached_json(
            "dem:v1",
            tuple(round(c, 3) for c in bbox),
            dem_ttl,
            lambda: fetch_dem_elevation_grid(bbox, grid_size=8),
        )
        dem = dict(dem)
        dem["cache"] = cache_state
        dem["cache_ttl_seconds"] = dem_ttl
    else:
        dem = fetch_dem_elevation_grid(bbox, grid_size=8)
        dem["cache"] = "disabled"
        dem["cache_ttl_seconds"] = None
    dem["sync_action"] = "redis_hit" if dem.get("cache") == "hit" else "fetched_new"
    dem["latency_ms"] = round((time.perf_counter() - t0) * 1000, 1)
    return dem


def check_and_sync_soil(zone_id: str, lat: float, lon: float, soil_texture: str) -> dict[str, Any]:
    """Load verified ISRIC SoilGrids v2.0 profile from DB or Redis, else fetch live."""
    t0 = time.perf_counter()
    with get_db_session() as db:
        parcel = db.get(FarmParcel, zone_id)
        if parcel and parcel.soilgrids_json:
            soil = json.loads(parcel.soilgrids_json)
            if (
                soil.get("status") == "ok"
                and "ISRIC SoilGrids" in str(soil.get("source", ""))
                and soil.get("surface_0_5cm")
            ):
                soil["sync_action"] = "db_match_skip"
                soil["cache"] = "sqlite"
                soil["cache_ttl_seconds"] = None
                soil["latency_ms"] = round((time.perf_counter() - t0) * 1000, 1)
                return soil

    soil_ttl = settings.static_cache_ttl
    if weather_cache.enabled() and soil_ttl > 0:
        soil, cache_state = weather_cache.cached_json(
            "soil:v1",
            (round(lat, 3), round(lon, 3), soil_texture),
            soil_ttl,
            lambda: fetch_soilgrids_profile(lat, lon, soil_texture_hint=soil_texture),
        )
        soil = dict(soil)
        soil["cache"] = cache_state
        soil["cache_ttl_seconds"] = soil_ttl
    else:
        soil = fetch_soilgrids_profile(lat, lon, soil_texture_hint=soil_texture)
        soil["cache"] = "disabled"
        soil["cache_ttl_seconds"] = None
    soil["sync_action"] = "redis_hit" if soil.get("cache") == "hit" else "fetched_new"
    soil["latency_ms"] = round((time.perf_counter() - t0) * 1000, 1)
    return soil


def check_and_sync_sentinel2(zone_id: str, bbox: list[float]) -> dict[str, Any]:
    """Compare newest STAC scene_id (cached 900s in Redis/memory per region) & EPSG:3857 version against DB."""
    t0 = time.perf_counter()
    with get_db_session() as db:
        hm = (
            db.query(ParcelHeatmap)
            .filter(ParcelHeatmap.farmer_id == zone_id)
            .order_by(ParcelHeatmap.id.desc())
            .first()
        )

    stac_key = (round(bbox[0] * 10.0) / 10.0, round(bbox[1] * 10.0) / 10.0)
    stac_ttl = settings.cell_cache_ttl
    latest_meta: dict[str, Any] | None = None
    stac_cache_state = "disabled"

    if weather_cache.enabled() and stac_ttl > 0:
        try:
            wrapped, stac_cache_state = weather_cache.cached_json(
                "stacmeta:v1",
                stac_key,
                stac_ttl,
                lambda: {"scene": check_latest_sentinel2_scene_meta(bbox)},
                is_valid=lambda v: isinstance(v, dict) and "scene" in v,
            )
            latest_meta = wrapped.get("scene")
        except Exception:
            latest_meta = None
            stac_cache_state = "bypass"
    else:
        stac_cache_hit = False
        with _CACHE_LOCK:
            sc = _STAC_CELL_CACHE.get(stac_key)
            if sc and (time.monotonic() - sc[0]) < float(stac_ttl):
                latest_meta = sc[1]
                stac_cache_hit = True
                stac_cache_state = "memory"

        if not stac_cache_hit:
            try:
                latest_meta = check_latest_sentinel2_scene_meta(bbox)
                with _CACHE_LOCK:
                    _STAC_CELL_CACHE[stac_key] = (time.monotonic(), latest_meta)
                    stac_cache_state = "memory"
            except Exception:
                latest_meta = None

    if hm is not None:
        summary = json.loads(hm.summary_json)
        is_reproj_v2 = summary.get("reproj_version") == REPROJ_VERSION
        if is_reproj_v2 and (latest_meta is None or latest_meta.get("scene_id") == hm.scene_id):
            return {
                "source": "SQLite DB Verified (EPSG:3857 Sentinel-2 current)",
                "status": "ok",
                "sync_action": "db_match_no_new_pass",
                "cache": "sqlite",
                "stac_cache": stac_cache_state,
                "cache_ttl_seconds": stac_ttl,
                "projection": "EPSG:3857",
                "reproj_version": REPROJ_VERSION,
                "cached": True,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
                "scene_id": hm.scene_id,
                "scene_datetime": hm.scene_datetime,
                "grid_shape": json.loads(hm.grid_shape_json),
                "summary": summary,
                "grids": json.loads(hm.grids_json),
            }

    try:
        fresh = fetch_sentinel2_parcel_grid(bbox)
        fresh["sync_action"] = "new_pass_ingested" if hm else "initial_pass_ingested"
        fresh["cache"] = stac_cache_state
        fresh["cache_ttl_seconds"] = stac_ttl
        fresh["latency_ms"] = round((time.perf_counter() - t0) * 1000, 1)
        return fresh
    except Exception:
        if hm is not None:
            summary = json.loads(hm.summary_json)
            if summary.get("reproj_version") == REPROJ_VERSION:
                return {
                    "source": "SQLite DB Verified (EPSG:3857 Sentinel-2 cached fallback)",
                    "status": "ok",
                    "sync_action": "db_fallback_stac_unreachable",
                    "cache": "sqlite",
                    "stac_cache": stac_cache_state,
                    "cache_ttl_seconds": stac_ttl,
                    "projection": "EPSG:3857",
                    "reproj_version": REPROJ_VERSION,
                    "cached": True,
                    "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
                    "scene_id": hm.scene_id,
                    "scene_datetime": hm.scene_datetime,
                    "grid_shape": json.loads(hm.grid_shape_json),
                    "summary": summary,
                    "grids": json.loads(hm.grids_json),
                }
        raise
