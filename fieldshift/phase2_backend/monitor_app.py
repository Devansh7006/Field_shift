"""Production FastAPI server for full Zone 1 (11 Cities, 245 Agricultural Areas)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from sqlalchemy import func

from phase1_ingest import weather_cache
from config.settings import PROJECT_ROOT, settings
from phase1_ingest.aerial_tile_fetcher import fetch_stitched_aerial_photo
from phase1_ingest.agent1_fetcher import get_farmer_by_id, load_farmers_registry
from phase1_ingest.sentinel2_stac_client import fetch_sentinel2_parcel_grid, get_cached_sentinel_rgb_path
from phase2_backend.audit_log import failure
from phase2_backend.database import get_db_session, init_db
from phase2_backend.models import DailyTelemetry, FarmParcel, ParcelHeatmap, WorkflowRun
from phase2_backend.orchestrator import (
    MultiAgentOrchestrator,
    ScheduledSyncAgent,
    seed_all_zone1_parcels,
)
from phase2_backend.rotation_engine import Agent3RotationAdvisor
from phase2_backend.security import (
    PriorityLiteral,
    SESSION_COOKIE_NAME,
    SessionCreateRequest,
    authenticate_request,
    build_principal,
    clear_session_cookie,
    client_ip_for,
    enforce_https_and_headers_middleware,
    rate_limiter,
    require_admin_principal,
    set_session_cookie,
    verify_same_origin,
    verify_session_token,
)

MONITOR_HTML = PROJECT_ROOT / "phase3_frontend" / "monitor.html"


class _WorkflowState:
    """Thread-safe live DAG execution tracker for the n8n-style backend workflow UI."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.status: str = "idle"
        self.active_farmer_id: str | None = None
        self.active_priority: str | None = None
        self.run_started_utc: str | None = None
        self.total_duration_ms: float | None = None
        self.nodes: dict[str, dict[str, Any]] = self._fresh_nodes()
        self.prediction: dict[str, Any] | None = None
        self.rotations: dict[str, Any] | None = None
        self.ai_advice: dict[str, Any] | None = None
        self.logs: list[str] = []

    @staticmethod
    def _fresh_nodes() -> dict[str, dict[str, Any]]:
        return {
            nd["id"]: {
                "id": nd["id"],
                "label": nd["label"],
                "subtitle": nd["subtitle"],
                "lane": nd["lane"],
                "status": "idle",
                "latency_ms": None,
                "summary": "Waiting for trigger",
                "output": None,
            }
            for nd in MultiAgentOrchestrator.NODE_DEFS
        }

    def begin_run(self, zone_id: str, priority: str, trigger_type: str) -> None:
        with self.lock:
            self.status = "running"
            self.active_farmer_id = zone_id
            self.active_priority = priority
            self.run_started_utc = datetime.now(timezone.utc).isoformat()
            self.total_duration_ms = None
            self.nodes = self._fresh_nodes()
            self.prediction = None
            self.rotations = None
            self.ai_advice = None
            self.logs = [
                f"[{self._now()}] Triggered {trigger_type.upper()} workflow for {zone_id} (priority={priority})"
            ]

    def update_node(self, node_id: str, status: str, detail: dict[str, Any]) -> None:
        with self.lock:
            nd = self.nodes.get(node_id)
            if not nd:
                return
            nd["status"] = status
            nd["latency_ms"] = detail.get("latency_ms")
            nd["summary"] = detail.get("summary", "")
            nd["output"] = detail.get("output")
            self.logs.append(f"[{self._now()}] {nd['label']} -> {status.upper()}: {nd['summary']}")

    def finish_run(self, result: dict[str, Any]) -> None:
        with self.lock:
            self.status = "completed"
            self.total_duration_ms = result.get("total_duration_ms")
            self.prediction = result.get("prediction")
            self.rotations = result.get("rotations")
            self.ai_advice = result.get("ai_advice")
            self.logs.append(
                f"[{self._now()}] Completed Run #{result.get('run_id')} ({result.get('area')}, {result.get('city')}) in {self.total_duration_ms} ms"
            )

    def fail_run(self, err: str) -> None:
        with self.lock:
            self.status = "error"
            self.logs.append(f"[{self._now()}] Workflow failed: {err}")

    def hydrate_from_db_run(self, saved: dict[str, Any]) -> None:
        with self.lock:
            self.status = "completed"
            self.active_farmer_id = saved.get("farmer_id")
            self.active_priority = saved.get("priority")
            self.run_started_utc = saved.get("started_utc")
            self.total_duration_ms = saved.get("total_duration_ms")
            self.prediction = saved.get("prediction")
            self.rotations = saved.get("rotations")
            self.ai_advice = saved.get("ai_advice")
            self.nodes = self._fresh_nodes()
            for nid, nd_data in (saved.get("nodes") or {}).items():
                if nid in self.nodes:
                    self.nodes[nid].update(nd_data)
            self.logs = [
                f"[DB] Loaded persisted Run #{saved.get('run_id')} ({saved.get('started_utc')}) from fieldshift.db"
            ]

    def summary(self, scheduler: ScheduledSyncAgent) -> dict[str, Any]:
        with self.lock:
            compact_nodes = {
                nid: {
                    "id": nd["id"],
                    "label": nd["label"],
                    "subtitle": nd["subtitle"],
                    "lane": nd["lane"],
                    "status": nd["status"],
                    "latency_ms": nd["latency_ms"],
                    "summary": nd["summary"],
                    "has_output": nd["output"] is not None,
                }
                for nid, nd in self.nodes.items()
            }
            return {
                "status": self.status,
                "active_farmer_id": self.active_farmer_id,
                "active_priority": self.active_priority,
                "run_started_utc": self.run_started_utc,
                "total_duration_ms": self.total_duration_ms,
                "ollama_model": settings.ollama_model,
                "llm_provider": "gemini" if settings.gemini_api_key else "ollama",
                "active_model": settings.gemini_model if settings.gemini_api_key else settings.ollama_model,
                "scheduler": {
                    "enabled": scheduler.enabled,
                    "interval_minutes": scheduler.interval_minutes,
                    "last_auto_sync_utc": scheduler.last_auto_sync_utc,
                    "last_synced_zone_id": scheduler.last_synced_zone_id,
                },
                "weather_cache": {
                    "enabled": weather_cache.enabled(),
                    "ttl_seconds": settings.weather_ttl if weather_cache.enabled() else None,
                    "result": (self.nodes["live_weather"]["output"] or {}).get("cache"),
                    "run_ttl_seconds": (self.nodes["live_weather"]["output"] or {}).get("cache_ttl_seconds"),
                },
                "fetcher_caches": {
                    nid: {
                        "result": (self.nodes[nid]["output"] or {}).get("cache"),
                        "ttl_seconds": (self.nodes[nid]["output"] or {}).get("cache_ttl_seconds"),
                        "sync_action": (self.nodes[nid]["output"] or {}).get("sync_action"),
                        "has_output": self.nodes[nid]["output"] is not None,
                    }
                    for nid in ("nasa_power", "live_weather", "dem_terrain", "soilgrids", "sentinel2")
                },
                "kafka_mode": (self.nodes["kafka"]["output"] or {}).get("mode"),
                "nodes": compact_nodes,
                "logs": self.logs[-35:],
            }

    def get_node(self, node_id: str) -> dict[str, Any] | None:
        with self.lock:
            nd = self.nodes.get(node_id)
            return dict(nd) if nd else None

    @staticmethod
    def _now() -> str:
        return datetime.now().strftime("%H:%M:%S")


_state = _WorkflowState()
_orchestrator = MultiAgentOrchestrator()
_rotator = Agent3RotationAdvisor()


def _trigger_background_run(zone_id: str, priority: str | None, trigger_type: str) -> bool:
    with _state.lock:
        if _state.status == "running":
            return False
    _state.begin_run(zone_id, priority or "auto", trigger_type)

    def _worker() -> None:
        try:
            res = _orchestrator.run_workflow(
                farmer_id=zone_id,
                priority=priority,
                trigger_type=trigger_type,
                on_node_update=_state.update_node,
            )
            _state.finish_run(res)
        except Exception as exc:
            if os.getenv("FIELDSHIFT_KAFKA") == "1":
                failure("Workflow execution", exc)
            _state.fail_run(str(exc))

    threading.Thread(target=_worker, daemon=True).start()
    return True


_scheduler = ScheduledSyncAgent(
    on_trigger_cb=lambda zid: _trigger_background_run(zid, None, "scheduled")
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    seed_all_zone1_parcels()
    worker = consumer = None
    stop = threading.Event()
    if os.getenv("FIELDSHIFT_KAFKA") == "1":
        from phase2_backend.database import engine
        from phase2_backend.kafka_worker import audit_loop, initialize, watch

        if engine.dialect.name != "sqlite" or engine.url.database in (None, ":memory:"):
            raise RuntimeError("Local Kafka publisher requires file-backed SQLite")
        path = Path(engine.url.database).resolve()
        checkpoint = path.with_name(path.name + ".kafka-offset")
        initialize(path, checkpoint)
        worker = threading.Thread(target=watch, args=(path, checkpoint, stop), daemon=True)
        consumer = threading.Thread(target=audit_loop, args=(stop,), daemon=True)
        consumer.start()
        worker.start()
    try:
        _scheduler.start()
        yield
    finally:
        _scheduler.stop()
        stop.set()
        if worker:
            worker.join(timeout=16)
            consumer.join(timeout=10)


def _compute_monitor_html_csp() -> str:
    """Build strict script-hash CSP for monitor.html without unsafe-inline scripts."""
    script_hashes: list[str] = []
    if MONITOR_HTML.exists():
        html_text = MONITOR_HTML.read_text(encoding="utf-8")
        for match in re.finditer(r"<script>([\s\S]*?)</script>", html_text):
            digest = hashlib.sha256(match.group(1).encode("utf-8")).digest()
            b64 = base64.b64encode(digest).decode("ascii")
            script_hashes.append(f"'sha256-{b64}'")
    script_src = f"'self' {' '.join(script_hashes)}".strip()
    return (
        "default-src 'self'; "
        f"script-src {script_src}; "
        "style-src 'self' 'unsafe-inline'; "
        "img-src 'self' data: blob:; "
        "connect-src 'self'; "
        "font-src 'self'; "
        "object-src 'none'; "
        "base-uri 'self'; "
        "frame-ancestors 'none'"
    )


app = FastAPI(
    title="Field Shift — Zone 1 Production Backend",
    version="1.0.0",
    lifespan=lifespan,
)

app.middleware("http")(enforce_https_and_headers_middleware(_compute_monitor_html_csp()))

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.allowed_origins,
    allow_credentials=True,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["Content-Type", "X-CSRF-Token", "X-API-Key"],
)


@app.get("/api/auth/session")
def get_auth_session(request: Request) -> JSONResponse:
    """Return non-sensitive session metadata derived from the HttpOnly session cookie."""
    principal = verify_session_token(request.cookies.get(SESSION_COOKIE_NAME))
    if principal is None:
        return JSONResponse(
            {
                "authenticated": False,
                "role": None,
                "zone_id": None,
                "display_name": None,
                "priority": None,
                "csrf_token": None,
            }
        )
    return JSONResponse(
        {
            "authenticated": True,
            "role": principal.role,
            "zone_id": principal.zone_id,
            "display_name": principal.display_name,
            "priority": principal.priority,
            "csrf_token": principal.csrf_token,
        }
    )


@app.post("/api/auth/session")
def create_auth_session(body: SessionCreateRequest, request: Request) -> JSONResponse:
    """Create a signed HttpOnly, SameSite=Lax session cookie for farmer or admin access."""
    verify_same_origin(request)
    rate_limiter.check(client_ip_for(request), "auth", limit=20, window_seconds=60)

    if body.role == "admin":
        if not settings.admin_api_key or not body.admin_key or not hmac.compare_digest(
            body.admin_key.strip(), settings.admin_api_key
        ):
            raise HTTPException(status_code=401, detail="Invalid administrator credentials")
        principal = build_principal(
            role="admin",
            zone_id="*",
            display_name="Operator",
            priority=None,
        )
    else:
        clean_name = (body.name or "").strip()
        if not clean_name:
            raise HTTPException(status_code=400, detail="Farmer display name is required")
        zone_id = (body.zone_id or "").strip()
        try:
            get_farmer_by_id(zone_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        principal = build_principal(
            role="farmer",
            zone_id=zone_id,
            display_name=clean_name,
            priority=body.priority,
        )

    resp = JSONResponse(
        {
            "authenticated": True,
            "role": principal.role,
            "zone_id": principal.zone_id,
            "display_name": principal.display_name,
            "priority": principal.priority,
            "csrf_token": principal.csrf_token,
        }
    )
    set_session_cookie(resp, request, principal)
    return resp


@app.post("/api/auth/logout")
def clear_auth_session(request: Request) -> JSONResponse:
    """Clear the HttpOnly session cookie (requires CSRF token when signed in)."""
    verify_same_origin(request)
    principal = verify_session_token(request.cookies.get(SESSION_COOKIE_NAME))
    if principal is not None:
        csrf_hdr = request.headers.get("x-csrf-token", "")
        if not csrf_hdr or not hmac.compare_digest(csrf_hdr, principal.csrf_token):
            raise HTTPException(status_code=403, detail="Missing or invalid CSRF token")
    resp = JSONResponse({"authenticated": False})
    clear_session_cookie(resp, request)
    return resp


@app.get("/")
def serve_monitor_ui() -> FileResponse:
    """Serve the live n8n-style full backend workflow canvas."""
    if not MONITOR_HTML.exists():
        raise HTTPException(status_code=404, detail="monitor.html not found")
    return FileResponse(MONITOR_HTML)


@app.get("/api/health")
def health_check() -> JSONResponse:
    """Production readiness & dependency probe for the Zone 1 backend."""
    init_db()
    seed_all_zone1_parcels()
    gemini_configured = bool(settings.gemini_api_key)
    ollama_ok = False
    if not gemini_configured:
        try:
            r = requests.get(f"{settings.ollama_base_url.rstrip('/')}/api/tags", timeout=2)
            ollama_ok = r.status_code == 200
        except Exception:
            ollama_ok = False

    with get_db_session() as db:
        parcels_cnt = db.query(FarmParcel).count()
        cities_cnt = db.query(FarmParcel.district).distinct().count()
        telemetry_cnt = db.query(DailyTelemetry).count()
        runs_cnt = db.query(WorkflowRun).count()
        heatmaps_cnt = db.query(ParcelHeatmap).count()

    return JSONResponse(
        {
            "status": "healthy",
            "region": "Zone 1 — Western Uttar Pradesh",
            "database": {
                "engine": "sqlite" if settings.database_url.startswith("sqlite") else "sql",
                "configured": True,
                "parcels_registered": parcels_cnt,
                "cities_covered": cities_cnt,
                "daily_telemetry_rows": telemetry_cnt,
                "parcel_heatmaps_cached": heatmaps_cnt,
                "workflow_runs_logged": runs_cnt,
            },
            "ollama": {"reachable": ollama_ok, "model": settings.ollama_model},
            "llm": {
                "provider": "gemini" if gemini_configured else "ollama",
                "configured": gemini_configured or ollama_ok,
                "model": settings.gemini_model if gemini_configured else settings.ollama_model,
            },
            "scheduler": {
                "enabled": _scheduler.enabled,
                "interval_minutes": _scheduler.interval_minutes,
            },
        }
    )


@app.get("/api/zone1/cities")
def zone1_cities_overview() -> JSONResponse:
    """District-level summary across all 11 Zone 1 cities."""
    init_db()
    seed_all_zone1_parcels()
    with get_db_session() as db:
        parcels = db.query(FarmParcel).all()
        telemetry_counts = dict(
            db.query(DailyTelemetry.farmer_id, func.count(DailyTelemetry.id))
            .group_by(DailyTelemetry.farmer_id)
            .all()
        )
        run_zones = {r[0] for r in db.query(WorkflowRun.farmer_id).distinct().all()}

        cities: dict[str, dict[str, Any]] = {}
        for p in parcels:
            c = cities.setdefault(
                p.district,
                {
                    "city": p.district,
                    "areas_count": 0,
                    "synced_areas": 0,
                    "total_telemetry_rows": 0,
                },
            )
            c["areas_count"] += 1
            if p.farmer_id in run_zones:
                c["synced_areas"] += 1
            c["total_telemetry_rows"] += telemetry_counts.get(p.farmer_id, 0)

    ordered = sorted(cities.values(), key=lambda x: (-x["areas_count"], x["city"]))
    return JSONResponse({"cities_count": len(ordered), "cities": ordered})


@app.get("/api/zones")
@app.get("/api/farmers")
def list_zones(
    city: str | None = Query(default=None, max_length=64),
    q: str | None = Query(default=None, max_length=80),
) -> JSONResponse:
    """List Zone 1 agricultural areas (Area + City only, zero personal names)."""
    init_db()
    registry = load_farmers_registry()
    with get_db_session() as db:
        tele_map = dict(
            db.query(DailyTelemetry.farmer_id, func.count(DailyTelemetry.id))
            .group_by(DailyTelemetry.farmer_id)
            .all()
        )
        run_map = dict(
            db.query(WorkflowRun.farmer_id, func.count(WorkflowRun.id))
            .group_by(WorkflowRun.farmer_id)
            .all()
        )
        hm_set = {r[0] for r in db.query(ParcelHeatmap.farmer_id).distinct().all()}

    items = []
    for z in registry:
        area = z.get("area") or z.get("farmer_name")
        c_name = z.get("city") or z.get("district")
        if city and c_name.lower() != city.strip().lower():
            continue
        if q and q.strip().lower() not in f"{area} {c_name}".lower():
            continue

        fid = z["farmer_id"]
        rc = run_map.get(fid, 0)
        items.append(
            {
                "zone_id": fid,
                "farmer_id": fid,  # Backwards-compat API key
                "area": area,
                "city": c_name,
                "label": f"{area}, {c_name}",
                "tehsil": z.get("tehsil", c_name),
                "block": z.get("block", ""),
                "centroid": z["centroid"],
                "bbox": z["bbox"],
                "soil_texture": z["soil_texture"],
                "current_rotation": z["current_rotation"],
                "db_telemetry_rows": tele_map.get(fid, 0),
                "db_workflow_runs": rc,
                "has_persisted_run": rc > 0 and fid in hm_set,
            }
        )
    return JSONResponse({"total_areas": len(items), "zones": items, "farmers": items})


@app.get("/api/zones/{zone_id}/telemetry")
def get_zone_telemetry(zone_id: str, days: int = Query(default=30, ge=1, le=1850)) -> JSONResponse:
    """Return persisted daily NASA + forecast bridge telemetry for one Zone 1 area."""
    try:
        z = get_farmer_by_id(zone_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    with get_db_session() as db:
        rows = (
            db.query(DailyTelemetry)
            .filter(DailyTelemetry.farmer_id == zone_id)
            .order_by(DailyTelemetry.date.desc())
            .limit(days)
            .all()
        )
        rows.reverse()

    return JSONResponse(
        {
            "zone_id": zone_id,
            "area": z.get("area") or z.get("farmer_name"),
            "city": z.get("city") or z.get("district"),
            "count": len(rows),
            "records": [
                {
                    "date": r.date,
                    "source": r.source,
                    "temp_max_C": r.temp_max_c,
                    "temp_min_C": r.temp_min_c,
                    "temp_mean_C": r.temp_mean_c,
                    "rainfall_mm": r.rainfall_mm,
                    "relative_humidity_pct": r.relative_humidity_pct,
                    "solar_irradiance_MJ": r.solar_irradiance_mj,
                    "wind_gusts_kmh": r.wind_gusts_kmh,
                    "weather_code": r.weather_code,
                    "et0_fao_mm": r.et0_fao_mm,
                    "rootzone_wetness": r.rootzone_wetness,
                    "vpd_kpa": r.vpd_kpa,
                    "gdd_base5": r.gdd_base5,
                    "cwsi": r.cwsi,
                    "heat_stress_flag": r.heat_stress_flag,
                    "frost_risk_flag": r.frost_risk_flag,
                }
                for r in rows
            ],
        }
    )


@app.get("/api/zones/{zone_id}/heatmap")
def get_zone_heatmap(zone_id: str) -> JSONResponse:
    """Return latest Sentinel-2 10m NDVI/NDWI/BSI + DEM elevation grids from SQLite."""
    try:
        z = get_farmer_by_id(zone_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    with get_db_session() as db:
        hm = (
            db.query(ParcelHeatmap)
            .filter(ParcelHeatmap.farmer_id == zone_id)
            .order_by(ParcelHeatmap.id.desc())
            .first()
        )
    if hm is None:
        raise HTTPException(status_code=404, detail="No heatmap synced for this zone yet; run workflow first")

    return JSONResponse(
        {
            "zone_id": zone_id,
            "area": z.get("area") or z.get("farmer_name"),
            "city": z.get("city") or z.get("district"),
            "bbox": z["bbox"],
            "scene_id": hm.scene_id,
            "scene_datetime": hm.scene_datetime,
            "grid_shape": json.loads(hm.grid_shape_json),
            "summary": json.loads(hm.summary_json),
            "grids": json.loads(hm.grids_json),
            "elevation": json.loads(hm.elevation_json) if hm.elevation_json else None,
        }
    )


@app.get("/api/zones/{zone_id}/rotations")
def get_zone_rotations(
    zone_id: str,
    priority: PriorityLiteral | None = Query(default=None),
) -> JSONResponse:
    """Compute or retrieve crop rotation trade-off rankings for any Zone 1 area."""
    try:
        z = get_farmer_by_id(zone_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    with get_db_session() as db:
        parcel_db = db.get(FarmParcel, zone_id)
        latest_run = (
            db.query(WorkflowRun)
            .filter(WorkflowRun.farmer_id == zone_id)
            .order_by(WorkflowRun.id.desc())
            .first()
        )

    soil_res = json.loads(parcel_db.soilgrids_json) if parcel_db and parcel_db.soilgrids_json else None
    pred_res = json.loads(latest_run.prediction_json) if latest_run and latest_run.prediction_json else None
    ranked = _rotator.recommend(z, soil_res, pred_res, priority=priority)
    return JSONResponse(
        {
            "zone_id": zone_id,
            "area": z.get("area") or z.get("farmer_name"),
            "city": z.get("city") or z.get("district"),
            **ranked,
        }
    )


@app.post("/api/zone1/batch-sync")
def trigger_city_batch_sync(
    request: Request,
    city: str = Query(default="Meerut", min_length=1, max_length=64, pattern=r"^[A-Za-z0-9\s._-]+$"),
    limit: int = Query(default=3, ge=1, le=10),
    priority: PriorityLiteral | None = Query(default=None),
) -> JSONResponse:
    """Queue a sequential background refresh across up to `limit` un-synced areas in a city."""
    require_admin_principal(request)
    rate_limiter.check(client_ip_for(request), "batch_sync", limit=6, window_seconds=60)
    candidates = [
        z for z in load_farmers_registry()
        if (z.get("city") or z.get("district", "")).lower() == city.strip().lower()
    ]
    if not candidates:
        raise HTTPException(status_code=404, detail=f"No Zone 1 areas found for city '{city}'")

    selected = [c["farmer_id"] for c in candidates[:limit]]

    def _batch_worker() -> None:
        for zid in selected:
            _state.begin_run(zid, priority, f"batch_{city.lower()}")
            try:
                res = _orchestrator.run_workflow(
                    farmer_id=zid,
                    priority=priority,
                    trigger_type="batch",
                    on_node_update=_state.update_node,
                )
                _state.finish_run(res)
            except Exception as exc:
                if os.getenv("FIELDSHIFT_KAFKA") == "1":
                    failure("Workflow execution", exc)
                _state.fail_run(str(exc))

    with _state.lock:
        if _state.status == "running":
            raise HTTPException(status_code=409, detail="Workflow execution already in progress")

    threading.Thread(target=_batch_worker, daemon=True).start()
    return JSONResponse({"accepted": True, "city": city, "queued_zones": selected})


@app.get("/api/workflow/status")
@app.get("/api/agent1/status")
def workflow_status(load_cached_for: str | None = Query(default=None)) -> JSONResponse:
    """Return live execution state across all backend nodes."""
    with _state.lock:
        should_check = (
            _state.status != "running"
            and bool(load_cached_for)
            and load_cached_for != _state.active_farmer_id
        )
    if should_check and load_cached_for:
        saved = _orchestrator.load_latest_run_for_farmer(load_cached_for)
        if saved:
            _state.hydrate_from_db_run(saved)
    return JSONResponse(_state.summary(_scheduler))


@app.post("/api/workflow/run")
@app.post("/api/agent1/run")
def trigger_workflow_run(
    request: Request,
    farmer_id: str = Query(..., min_length=1, max_length=64),
    priority: PriorityLiteral | None = Query(default=None),
) -> JSONResponse:
    """Trigger the full parallel multi-agent backend DAG asynchronously."""
    principal = authenticate_request(request, require_csrf=True)
    rate_limiter.check(client_ip_for(request), "workflow_run", limit=12, window_seconds=60)

    if principal.role == "farmer" and principal.zone_id != farmer_id:
        raise HTTPException(
            status_code=403,
            detail="Not authorized to trigger pipeline runs outside your registered farm zone",
        )

    try:
        get_farmer_by_id(farmer_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    started = _trigger_background_run(farmer_id, priority, "manual")
    if not started:
        raise HTTPException(status_code=409, detail="Workflow execution already in progress")
    return JSONResponse({"accepted": True, "zone_id": farmer_id, "priority": priority})


@app.get("/api/workflow/node/{node_id}")
@app.get("/api/agent1/node/{node_id}")
def inspect_node(node_id: str) -> JSONResponse:
    """Return complete payload for any node in the backend DAG."""
    nd = _state.get_node(node_id)
    if nd is None:
        raise HTTPException(status_code=404, detail=f"Unknown node '{node_id}'")
    return JSONResponse(nd)


@app.get("/api/workflow/runs")
def list_recent_runs(limit: int = Query(default=15, ge=1, le=100)) -> JSONResponse:
    """List recent persisted multi-agent runs from SQLite workflow_runs table."""
    init_db()
    with get_db_session() as db:
        runs = db.query(WorkflowRun).order_by(WorkflowRun.id.desc()).limit(limit).all()
        return JSONResponse(
            {
                "runs": [
                    {
                        "id": r.id,
                        "zone_id": r.farmer_id,
                        "trigger_type": r.trigger_type,
                        "priority": r.priority,
                        "status": r.status,
                        "started_utc": r.started_utc,
                        "duration_ms": r.duration_ms,
                    }
                    for r in runs
                ]
            }
        )


@app.post("/api/scheduler/toggle")
def toggle_scheduler(request: Request) -> JSONResponse:
    """Enable or pause the automatic round-robin background sync loop (admin only)."""
    require_admin_principal(request)
    _scheduler.enabled = not _scheduler.enabled
    return JSONResponse({"enabled": _scheduler.enabled, "interval_minutes": _scheduler.interval_minutes})


@app.get("/api/farmers/{farmer_id}/aerial.jpg")
@app.get("/api/zones/{farmer_id}/aerial.jpg")
def serve_parcel_aerial_photo(farmer_id: str) -> FileResponse:
    """Serve high-resolution Esri World Imagery photo stitched and cropped strictly to parcel bbox."""
    try:
        parcel = get_farmer_by_id(farmer_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    try:
        img_path = fetch_stitched_aerial_photo(farmer_id=farmer_id, bbox=list(parcel["bbox"]))
    except Exception as exc:
        raise HTTPException(status_code=502, detail="Aerial imagery upstream unavailable") from exc
    return FileResponse(img_path, media_type="image/jpeg")


@app.get("/api/zones/{farmer_id}/sentinel_rgb.jpg")
def serve_sentinel_overpass_rgb(farmer_id: str) -> FileResponse:
    """Serve same-date Sentinel-2 True Color (visual) image warped into exact EPSG:3857 parcel bbox."""
    try:
        parcel = get_farmer_by_id(farmer_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    bbox = list(parcel["bbox"])
    with get_db_session() as db:
        hm = (
            db.query(ParcelHeatmap)
            .filter(ParcelHeatmap.farmer_id == farmer_id)
            .order_by(ParcelHeatmap.id.desc())
            .first()
        )
    rgb_path = get_cached_sentinel_rgb_path(hm.scene_id, bbox) if hm else None
    if rgb_path is None:
        s2 = fetch_sentinel2_parcel_grid(bbox)
        if s2.get("scene_id"):
            rgb_path = get_cached_sentinel_rgb_path(s2["scene_id"], bbox)
    if rgb_path is None or not rgb_path.exists():
        raise HTTPException(status_code=404, detail="Sentinel-2 True Color overpass image unavailable")
    return FileResponse(rgb_path, media_type="image/jpeg")
