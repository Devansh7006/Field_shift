"""Main Agent Supervisor: Pipeline Anomaly Auditor & Cross-Verified High-Severity Disaster Radar."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import math
import threading
import time
from typing import Any

import requests

GDACS_URL = "https://www.gdacs.org/gdacsapi/api/events/geteventlist/SEARCH"
EONET_URL = "https://eonet.gsfc.nasa.gov/api/v3/events"

_FEED_LOCK = threading.Lock()
_FEED_CACHE: dict[str, Any] = {
    "ts": 0.0,
    "gdacs_features": [],
    "eonet_events": [],
    "errors": [],
    "feeds_checked": [],
}
FEED_TTL_SECONDS = 900.0  # 15-minute cache for global cyclone/disaster feeds


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2.0) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2.0) ** 2
    return round(2.0 * r * math.asin(min(1.0, math.sqrt(a))), 1)


def _extract_lon_lat(geom: dict[str, Any] | None) -> tuple[float, float] | None:
    if not geom:
        return None
    coords = geom.get("coordinates")
    gtype = geom.get("type")
    if not coords:
        return None
    if gtype == "Point" and len(coords) >= 2:
        return float(coords[0]), float(coords[1])
    if gtype in ("Polygon", "MultiLineString") and coords and coords[0]:
        pts = coords[0]
        lons = [float(p[0]) for p in pts if len(p) >= 2]
        lats = [float(p[1]) for p in pts if len(p) >= 2]
        if lons and lats:
            return sum(lons) / len(lons), sum(lats) / len(lats)
    return None


def _parse_iso_utc(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        clean = str(raw).strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(clean)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def _get_json_bounded(url: str, params: dict[str, Any], timeout: int = 7) -> dict[str, Any]:
    last_exc: Exception | None = None
    for attempt in range(2):
        try:
            resp = requests.get(url, params=params, timeout=timeout)
            resp.raise_for_status()
            if resp.status_code == 204 or not resp.text.strip():
                return {}
            return resp.json()
        except Exception as exc:
            last_exc = exc
            if attempt == 0:
                time.sleep(0.4)
    assert last_exc is not None
    raise last_exc


def _get_global_disaster_feeds() -> dict[str, Any]:
    """Fetch GDACS & NASA EONET concurrently with a 15-min thread-safe TTL cache."""
    now_mono = time.monotonic()
    with _FEED_LOCK:
        if now_mono - _FEED_CACHE["ts"] < FEED_TTL_SECONDS and _FEED_CACHE["feeds_checked"]:
            return {
                "gdacs_features": _FEED_CACHE["gdacs_features"],
                "eonet_events": _FEED_CACHE["eonet_events"],
                "errors": list(_FEED_CACHE["errors"]),
                "feeds_checked": list(_FEED_CACHE["feeds_checked"]),
                "cached": True,
            }

    errors: list[str] = []
    checked: list[str] = []
    gdacs_feats: list[dict[str, Any]] = []
    eonet_evs: list[dict[str, Any]] = []

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_gdacs = pool.submit(
            _get_json_bounded, GDACS_URL, {"eventlist": "TC,FL,DR,WF,EQ", "iscurrent": "true"}, 7
        )
        f_eonet = pool.submit(
            _get_json_bounded, EONET_URL, {"status": "open", "days": 7, "limit": 50}, 7
        )
        try:
            gdacs_feats = f_gdacs.result().get("features", [])
            checked.append("GDACS Active Alerts")
        except Exception as exc:
            errors.append(f"GDACS unavailable after retry: {exc}")
        try:
            eonet_evs = f_eonet.result().get("events", [])
            checked.append("NASA EONET (<=7d)")
        except Exception as exc:
            errors.append(f"NASA EONET unavailable after retry: {exc}")

    with _FEED_LOCK:
        _FEED_CACHE["ts"] = time.monotonic()
        _FEED_CACHE["gdacs_features"] = gdacs_feats
        _FEED_CACHE["eonet_events"] = eonet_evs
        _FEED_CACHE["errors"] = errors
        _FEED_CACHE["feeds_checked"] = checked

    return {
        "gdacs_features": gdacs_feats,
        "eonet_events": eonet_evs,
        "errors": errors,
        "feeds_checked": checked,
        "cached": False,
    }


class MainSupervisorAgent:
    """Supervises pipeline errors/anomalies and alerts ONLY on verified HIGH-severity active disasters."""

    def __init__(self) -> None:
        self.expected_steps: tuple[str, ...] = (
            "trigger",
            "nasa_power",
            "live_weather",
            "dem_terrain",
            "soilgrids",
            "sentinel2",
            "db_persist",
            "agent2_predict",
            "agent3_rotate",
            "agent4_ollama",
        )

    def create_step_ledger(self, parcel: dict[str, Any]) -> dict[str, Any]:
        """Create a thread-safe per-run ledger tracking every step's report to Main Agent."""
        return {
            "lock": threading.Lock(),
            "zone_id": parcel.get("farmer_id"),
            "reports": [],
            "reported_ids": set(),
            "step_anomalies": [],
        }

    @staticmethod
    def _inspect_step_payload(
        node_id: str,
        status: str,
        output: dict[str, Any] | None,
    ) -> list[str]:
        """Validate an individual node/agent payload as soon as it reports completion."""
        findings: list[str] = []
        payload = output or {}

        if status == "error":
            findings.append(f"Step '{node_id}' reported error: {payload.get('error', 'execution failed')}.")
            return findings

        if node_id == "nasa_power":
            recs = payload.get("records") or []
            if not recs:
                findings.append("NASA POWER returned 0 valid records.")
            elif len(recs) >= 2:
                temps = [float(r["temp_mean_C"]) for r in recs if r.get("temp_mean_C") is not None]
                for prev_t, cur_t in zip(temps, temps[1:]):
                    if abs(cur_t - prev_t) > 12.0:
                        findings.append(
                            f"Abrupt >12°C daily mean temperature jump ({prev_t}°C -> {cur_t}°C)."
                        )
                        break

        elif node_id == "live_weather":
            if not (payload.get("records") or []):
                findings.append("Open-Meteo returned 0 14-day forecast records.")

        elif node_id == "dem_terrain":
            if not payload.get("elevation_grid"):
                findings.append("Copernicus DEM returned empty elevation grid.")

        elif node_id == "sentinel2":
            valid_pct = float(payload.get("parcel_valid_pixel_pct") or 100.0)
            mean_ndvi = (payload.get("summary") or {}).get("mean_ndvi")
            if status == "ok" or status == "success":
                if valid_pct < 50.0:
                    findings.append(f"Low cloud-free Sentinel-2 coverage ({valid_pct}% valid pixels).")
                if mean_ndvi is not None and not (-0.2 <= float(mean_ndvi) <= 0.95):
                    findings.append(f"Out-of-bounds Sentinel-2 mean NDVI ({mean_ndvi}).")

        elif node_id == "soilgrids":
            surf = payload.get("surface_0_5cm") or {}
            if surf:
                ph = surf.get("ph")
                if ph is not None and not (4.5 <= float(ph) <= 9.5):
                    findings.append(f"Unusual topsoil pH detected ({ph}) — verify reclamation.")
                soc = surf.get("soil_organic_carbon_g_kg")
                if soc is not None and float(soc) < 6.0:
                    findings.append(f"Critically depleted Soil Organic Carbon ({soc} g/kg).")

        elif node_id == "db_persist":
            if int(payload.get("total_parcel_telemetry_rows") or 0) <= 0:
                findings.append("DB persist step recorded 0 total telemetry rows.")

        elif node_id == "agent2_predict":
            conf = (payload.get("stress_diagnosis") or {}).get("confidence_pct", 100.0)
            if float(conf) < 55.0:
                findings.append(f"RF classifier confidence low ({conf}%) — verify field locally.")

        elif node_id == "agent3_rotate":
            if len(payload.get("ranked_4_rotations") or []) < 4:
                findings.append("Rotation Engine returned fewer than 4 strategies.")

        elif node_id == "agent4_ollama":
            adv = payload.get("advisory") or {}
            if status == "degraded":
                findings.append(
                    f"AI Agent 3 ran deterministic fallback ({payload.get('error', 'LLM unavailable')})."
                )
            elif not adv.get("area_summary"):
                findings.append("AI Agent 3 response omitted 'area_summary'.")

        return findings

    def record_step_report(
        self,
        ledger: dict[str, Any],
        node_id: str,
        status: str,
        latency_ms: float | None,
        summary: str,
        output: dict[str, Any] | None,
    ) -> dict[str, Any]:
        """Accept a step report from an agent/fetcher/DB node and audit it immediately."""
        step_anomalies = self._inspect_step_payload(node_id, status, output)
        reported_utc = datetime.now(timezone.utc).isoformat()

        with ledger["lock"]:
            entry = {
                "step_index": len(ledger["reports"]) + 1,
                "node_id": node_id,
                "status": status,
                "latency_ms": latency_ms,
                "summary": summary,
                "anomalies": step_anomalies,
                "reported_utc": reported_utc,
            }
            ledger["reports"].append(entry)
            ledger["reported_ids"].add(node_id)
            for item in step_anomalies:
                if item not in ledger["step_anomalies"]:
                    ledger["step_anomalies"].append(item)

            done_count = len(ledger["reported_ids"] & set(self.expected_steps))
            total_expected = len(self.expected_steps)
            anomaly_count = len(ledger["step_anomalies"])
            reports_snapshot = [dict(r) for r in ledger["reports"]]

        live_summary = (
            f"Reported {done_count}/{total_expected} steps | "
            f"Last: {node_id} ({status}) | Anomalies: {anomaly_count}"
        )
        return {
            "entry": entry,
            "live_summary": live_summary,
            "live_snapshot": {
                "agent": "Main Agent — Live Step Supervisor",
                "status": "ok",
                "reported_steps_count": done_count,
                "expected_steps_count": total_expected,
                "latest_report": entry,
                "step_reports": reports_snapshot,
                "anomalies": list(ledger["step_anomalies"]),
            },
        }

    def scan_nearby_disasters(
        self,
        lat: float,
        lon: float,
        area_name: str,
        city_name: str,
        live_res: dict[str, Any] | None,
    ) -> dict[str, Any]:
        """Cross-verify GDACS, NASA EONET, and 14-day local severe weather; report HIGH severity only."""
        t0 = time.perf_counter()
        now_utc = datetime.now(timezone.utc)
        recency_cutoff = now_utc - timedelta(hours=72)

        feeds = _get_global_disaster_feeds()
        feeds_checked = feeds["feeds_checked"]
        feed_errors = feeds["errors"]

        # Local meteorological cross-check from 14-day live Open-Meteo forecast
        live_records = (live_res or {}).get("records") or []
        max_fcst_gust = max((float(r.get("wind_gusts_kmh") or 0.0) for r in live_records), default=0.0)
        max_fcst_rain = max((float(r.get("rainfall_mm") or 0.0) for r in live_records), default=0.0)
        severe_local_met = (max_fcst_gust >= 45.0) or (max_fcst_rain >= 30.0)

        active_alerts: list[dict[str, Any]] = []

        # 1. GDACS: MUST be iscurrent=="true", recent (<=72h), and HIGH severity (Red globally or Orange<=400km)
        for feat in feeds["gdacs_features"]:
            props = feat.get("properties") or {}
            if str(props.get("iscurrent", "")).lower() != "true":
                continue

            ev_dt = _parse_iso_utc(props.get("todate")) or _parse_iso_utc(props.get("datemodified"))
            if ev_dt is None or ev_dt < recency_cutoff:
                continue

            sev = str(props.get("alertlevel") or props.get("episodealertlevel") or "").strip().lower()
            if sev not in ("red", "orange"):
                continue

            pt = _extract_lon_lat(feat.get("geometry"))
            if not pt:
                continue
            ev_lon, ev_lat = pt
            dist = _haversine_km(lat, lon, ev_lat, ev_lon)
            etype = str(props.get("eventtype") or "").upper()

            if etype == "TC":
                if dist > 1200.0:
                    continue
                if sev != "red" and dist > 600.0:
                    continue
                # Cross-verify distant >600km cyclone with local storm wind/rain signal
                if dist > 600.0 and live_records and not severe_local_met:
                    continue
            else:
                if dist > 400.0 or sev != "red":
                    continue

            active_alerts.append(
                {
                    "provider": "GDACS (Verified Active)",
                    "event_type": etype,
                    "title": props.get("name") or props.get("htmldescription") or "GDACS Severe Alert",
                    "severity": sev.upper(),
                    "distance_km": dist,
                    "todate": props.get("todate"),
                    "advice": (
                        "Clear field drainage channels and secure loose crop covers ahead of storm impact."
                        if etype in ("TC", "FL")
                        else "High-severity regional emergency detected — follow local district disaster guidance."
                    ),
                }
            )

        # 2. NASA EONET: strictly active <=72h, meteorology/floods/fires only (no sea ice), high severity
        for ev in feeds["eonet_events"]:
            geoms = ev.get("geometry") or []
            if not geoms:
                continue
            latest_g = geoms[-1]
            ev_dt = _parse_iso_utc(latest_g.get("date"))
            if ev_dt is None or ev_dt < recency_cutoff:
                continue
            cats = [c.get("title", "") for c in ev.get("categories", [])]
            cat_str = ", ".join(cats)
            if not any(k in cat_str.lower() for k in ("storm", "flood", "wildfire")):
                continue
            pt = _extract_lon_lat(latest_g)
            if not pt:
                continue
            dist = _haversine_km(lat, lon, pt[1], pt[0])

            mag = latest_g.get("magnitudeValue")
            is_severe_storm = "storm" in cat_str.lower() and (mag is None or float(mag) >= 64.0)
            if is_severe_storm and dist <= 900.0:
                if dist > 500.0 and live_records and not severe_local_met:
                    continue
            elif ("flood" in cat_str.lower() or "wildfire" in cat_str.lower()) and dist <= 300.0:
                pass
            else:
                continue

            active_alerts.append(
                {
                    "provider": "NASA EONET (Verified <=72h)",
                    "event_type": cat_str,
                    "title": ev.get("title", "EONET Severe Event"),
                    "severity": "HIGH",
                    "distance_km": dist,
                    "date": latest_g.get("date"),
                    "advice": "Assess potential severe storm winds, flooding, or smoke impact.",
                }
            )

        # 3. Local 14-Day Open-Meteo HIGH-Severity Weather Thresholds ONLY (no minor weather noise)
        local_severe: list[dict[str, Any]] = []
        for rec in live_records:
            reasons = []
            if float(rec.get("wind_gusts_kmh") or 0.0) >= 65.0:
                reasons.append(f"Damaging storm gusts ({rec['wind_gusts_kmh']} km/h)")
            if float(rec.get("rainfall_mm") or 0.0) >= 50.0:
                reasons.append(f"Heavy flood rain ({rec['rainfall_mm']} mm)")
            if int(rec.get("weather_code") or 0) in (96, 99):
                reasons.append("Severe Hail / Thunderstorm warning")
            if float(rec.get("temp_max_C") or 0.0) >= 42.0:
                reasons.append(f"Severe Heatwave ({rec['temp_max_C']}°C)")
            if float(rec.get("temp_min_C") or 99.0) <= 2.0:
                reasons.append(f"Severe Frost ({rec['temp_min_C']}°C)")
            if reasons:
                local_severe.append({"date": rec["date"], "hazards": reasons})

        active_alerts.sort(key=lambda a: a.get("distance_km", 99999))
        has_high = bool(active_alerts or local_severe)
        alert_level = "HIGH" if has_high else "NONE"
        summary_msg = (
            f"HIGH SEVERITY ALERT: {len(active_alerts)} verified active regional hazard(s) and "
            f"{len(local_severe)} extreme local weather day(s) affecting {area_name}, {city_name}."
            if has_high
            else f"No active high-severity cyclones, floods, or extreme hazards near {area_name}, {city_name}."
        )

        return {
            "status": "degraded" if feed_errors and not feeds_checked else "ok",
            "cached": feeds["cached"],
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
            "alert_level": alert_level,
            "show_hazard_banner": has_high,
            "summary": summary_msg,
            "active_disaster_alerts": active_alerts,
            "local_14d_severe_weather": local_severe,
            "feeds_checked": feeds_checked,
            "feed_errors": feed_errors,
        }

    def audit_pipeline(
        self,
        parcel: dict[str, Any],
        node_outputs: dict[str, dict[str, Any] | None],
        node_statuses: dict[str, str],
        hazard_report: dict[str, Any],
        prediction_res: dict[str, Any] | None,
        rotation_res: dict[str, Any] | None,
        db_res: dict[str, Any] | None = None,
        ai_res: dict[str, Any] | None = None,
        step_ledger: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Inspect every stage (including live per-step reports), sensor anomalies, and verified high hazards."""
        t0 = time.perf_counter()
        anomalies: list[str] = []
        error_nodes = [nid for nid, st in node_statuses.items() if st == "error"]

        def _add_unique(items: list[str]) -> None:
            for item in items:
                if item not in anomalies:
                    anomalies.append(item)

        step_reports: list[dict[str, Any]] = []
        reported_ids: set[str] = set()
        if step_ledger is not None:
            with step_ledger["lock"]:
                step_reports = [dict(r) for r in step_ledger["reports"]]
                reported_ids = set(step_ledger["reported_ids"])
                _add_unique(list(step_ledger["step_anomalies"]))

        if error_nodes:
            _add_unique([f"Fetcher/Agent error(s) after bounded retries: {', '.join(error_nodes)}"])

        nasa = node_outputs.get("nasa_power") or {}
        if "nasa_power" not in error_nodes:
            _add_unique(self._inspect_step_payload("nasa_power", node_statuses.get("nasa_power", "ok"), nasa))

        s2 = node_outputs.get("sentinel2") or {}
        if s2:
            _add_unique(self._inspect_step_payload("sentinel2", s2.get("status", "ok"), s2))

        soil = node_outputs.get("soilgrids") or {}
        if soil:
            _add_unique(self._inspect_step_payload("soilgrids", soil.get("status", "ok"), soil))

        dem = node_outputs.get("dem_terrain") or {}
        if dem:
            _add_unique(self._inspect_step_payload("dem_terrain", dem.get("status", "ok"), dem))

        if db_res:
            _add_unique(self._inspect_step_payload("db_persist", db_res.get("status", "ok"), db_res))

        if prediction_res:
            _add_unique(self._inspect_step_payload("agent2_predict", prediction_res.get("status", "ok"), prediction_res))

        if rotation_res:
            _add_unique(self._inspect_step_payload("agent3_rotate", rotation_res.get("status", "ok"), rotation_res))

        if ai_res:
            _add_unique(self._inspect_step_payload("agent4_ollama", ai_res.get("status", "ok"), ai_res))

        if hazard_report.get("show_hazard_banner") and hazard_report.get("active_disaster_alerts"):
            top_ev = hazard_report["active_disaster_alerts"][0]
            _add_unique([
                f"HIGH SEVERITY HAZARD ({top_ev['provider']}): {top_ev['title']} at {top_ev['distance_km']} km — {top_ev['advice']}"
            ])
        if hazard_report.get("feed_errors"):
            _add_unique(list(hazard_report["feed_errors"]))

        if step_ledger is not None:
            missing_reports = [sid for sid in self.expected_steps if sid not in reported_ids]
            if missing_reports:
                _add_unique([f"Unreported pipeline step(s): {', '.join(missing_reports)}"])

        if error_nodes:
            overall = "ERROR_PARTIAL"
        elif anomalies:
            overall = "CAUTION_ANOMALIES"
        else:
            overall = "VERIFIED"

        reported_expected_count = len(reported_ids & set(self.expected_steps))
        return {
            "agent": "Main Agent — Supervisor & Verified Hazard Radar",
            "status": "error" if error_nodes else ("degraded" if hazard_report.get("feed_errors") else "ok"),
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
            "overall_integrity": overall,
            "error_nodes": error_nodes,
            "anomaly_count": len(anomalies),
            "anomalies": anomalies,
            "nearby_hazards": hazard_report,
            "rotation_priority_selected": (rotation_res or {}).get("priority_used"),
            "expected_steps_count": len(self.expected_steps),
            "reported_steps_count": reported_expected_count,
            "all_steps_reported": reported_expected_count == len(self.expected_steps),
            "step_reports": step_reports,
        }
