"""Restructured Multi-Agent Orchestrator: Agent 1 <-> DB -> Agent 2 -> Agent 3, supervised by Main Agent."""

from __future__ import annotations

import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from config.settings import settings
from phase1_ingest.agent1_fetcher import get_farmer_by_id, load_farmers_registry
from phase1_ingest.sentinel2_stac_client import REPROJ_VERSION
from phase2_backend.database import get_db_session, init_db
from phase2_backend.delta_sync import (
    check_and_sync_dem,
    check_and_sync_live_weather,
    check_and_sync_nasa_power,
    check_and_sync_sentinel2,
    check_and_sync_soil,
)
from phase2_backend.main_agent import MainSupervisorAgent, _get_global_disaster_feeds
from phase2_backend.models import DailyTelemetry, FarmParcel, ParcelHeatmap, WorkflowRun
from phase2_backend.ollama_advisor import OllamaAgronomistAgent
from phase2_backend.prediction_agent import Agent2StressPredictor
from phase2_backend.rotation_engine import Agent3RotationAdvisor


def seed_all_zone1_parcels() -> int:
    """Idempotently sync all 245 Zone 1 agricultural areas into farm_parcels SQLite table."""
    init_db()
    zones = load_farmers_registry()
    with get_db_session() as db:
        existing = {p.farmer_id: p for p in db.query(FarmParcel).all()}
        for z in zones:
            fid = z["farmer_id"]
            area = z.get("area") or z.get("farmer_name")
            city = z.get("city") or z.get("district")
            p = existing.get(fid)
            if p is None:
                db.add(
                    FarmParcel(
                        farmer_id=fid,
                        farmer_name=area,
                        district=city,
                        tehsil=z.get("tehsil", city),
                        block=z.get("block", area.split()[0]),
                        cluster_id=z["cluster_id"],
                        parcel_name=f"{area}, {city}",
                        lat=float(z["centroid"]["lat"]),
                        lon=float(z["centroid"]["lon"]),
                        bbox_json=json.dumps(z["bbox"]),
                        area_hectares=float(z.get("area_hectares", 3.0)),
                        soil_texture=z["soil_texture"],
                        current_rotation=z["current_rotation"],
                        priority_default=z.get("priority_default", "save_water"),
                    )
                )
            else:
                p.farmer_name = area
                p.district = city
                p.parcel_name = f"{area}, {city}"
        db.commit()
    return len(zones)


class MultiAgentOrchestrator:
    """Executes Start -> Agent 1 (5 Essential Fetchers) <-> DB -> Agent 2 -> Agent 3 -> Output with Main Agent."""

    NODE_DEFS = [
        {"id": "trigger", "label": "Start", "subtitle": "Zone 1 Area Trigger", "lane": "trigger"},
        {"id": "nasa_power", "label": "NASA POWER", "subtitle": "Climate & Soil Wetness", "lane": "ingest"},
        {"id": "live_weather", "label": "Open-Meteo", "subtitle": "14d Forecast & Storms", "lane": "ingest"},
        {"id": "dem_terrain", "label": "Copernicus DEM", "subtitle": "30m Relief & Slope", "lane": "ingest"},
        {"id": "soilgrids", "label": "ISRIC SoilGrids", "subtitle": "250m Real Soil", "lane": "ingest"},
        {"id": "sentinel2", "label": "Sentinel-2 10m", "subtitle": "EPSG:3857 NDVI/BSI/NDWI", "lane": "ingest"},
        {"id": "db_persist", "label": "DB", "subtitle": "Compare & Delta Sync", "lane": "backend"},
        {"id": "agent2_predict", "label": "AI Agent 2", "subtitle": "Data Refining & ML Algo", "lane": "intel"},
        {"id": "agent3_rotate", "label": "Rotation Engine", "subtitle": "11-District Scorecard", "lane": "intel"},
        {"id": "agent4_ollama", "label": "AI Agent 3", "subtitle": "Rotation, Climate & Disasters", "lane": "ai"},
        {"id": "kafka", "label": "Kafka", "subtitle": "Auditing & Logging", "lane": "audit"},
        {"id": "main_agent", "label": "Main Agent", "subtitle": "Errors, Anomalies & Cyclones", "lane": "supervisor"},
    ]

    def __init__(self) -> None:
        init_db()
        self.predictor = Agent2StressPredictor()
        self.rotator = Agent3RotationAdvisor()
        self.advisor = OllamaAgronomistAgent()
        self.supervisor = MainSupervisorAgent()

    def run_workflow(
        self,
        farmer_id: str,
        priority: str | None = None,
        trigger_type: str = "manual",
        on_node_update: Callable[[str, str, dict[str, Any]], None] | None = None,
    ) -> dict[str, Any]:
        """Run the restructured DAG end-to-end with zero fake fallbacks and Main Agent supervision."""
        init_db()
        started_utc = datetime.now(timezone.utc).isoformat()
        t_total = time.perf_counter()

        parcel = get_farmer_by_id(farmer_id)
        area_name = parcel.get("area") or parcel.get("farmer_name")
        city_name = parcel.get("city") or parcel.get("district")
        lat = float(parcel["centroid"]["lat"])
        lon = float(parcel["centroid"]["lon"])
        bbox = list(parcel["bbox"])

        node_lock = threading.Lock()
        node_results: dict[str, dict[str, Any]] = {}
        node_statuses: dict[str, str] = {}
        step_ledger = self.supervisor.create_step_ledger(parcel)

        def emit(node_id: str, status: str, detail: dict[str, Any]) -> None:
            with node_lock:
                node_statuses[node_id] = status
                node_results[node_id] = {"status": status, **detail}
                snapshot = dict(node_results[node_id])
            if on_node_update:
                on_node_update(node_id, status, snapshot)

        def report_to_main(
            node_id: str,
            status: str,
            latency_ms: float | None,
            summary: str,
            output: dict[str, Any] | None,
        ) -> None:
            rep = self.supervisor.record_step_report(
                ledger=step_ledger,
                node_id=node_id,
                status=status,
                latency_ms=latency_ms,
                summary=summary,
                output=output,
            )
            emit(
                "main_agent",
                "running",
                {
                    "summary": rep["live_summary"],
                    "output": rep["live_snapshot"],
                },
            )

        # 1. Start Trigger (reports immediately to Main Agent)
        trigger_summary = f"{trigger_type.upper()} | {area_name}, {city_name}"
        trigger_output = {
            "zone_id": farmer_id,
            "area": area_name,
            "city": city_name,
            "bbox": bbox,
            "soil_texture": parcel.get("soil_texture"),
            "current_rotation": parcel.get("current_rotation"),
            "trigger_type": trigger_type,
        }
        emit(
            "trigger",
            "success",
            {
                "latency_ms": 1.0,
                "summary": trigger_summary,
                "output": trigger_output,
            },
        )
        report_to_main("trigger", "success", 1.0, trigger_summary, trigger_output)

        tasks = {
            "nasa_power": (
                lambda: check_and_sync_nasa_power(farmer_id, lat, lon),
                lambda r: (
                    "DB Verified (0 new)"
                    if r.get("sync_action") == "db_match_skip"
                    else f"+{r.get('missing_days_added', 0)} new / {r.get('mismatches_reconciled', 0)} reconciled"
                ),
            ),
            "live_weather": (
                lambda: check_and_sync_live_weather(farmer_id, lat, lon),
                lambda r: (f"Redis hit ({r.get('record_count', 0)}d)" if r.get("cache") == "hit" else (
                    f"DB Verified ({r.get('record_count', 0)}d)"
                    if r.get("sync_action") == "db_match_skip"
                    else f"+14d Forecast (Storms: {r.get('storm_gust_days', 0)})"
                )),
            ),
            "dem_terrain": (
                lambda: check_and_sync_dem(farmer_id, bbox),
                lambda r: (
                    f"DB Verified ({r.get('min_elevation_m')}-{r.get('max_elevation_m')}m)"
                    if r.get("sync_action") == "db_match_skip"
                    else f"+DEM {r.get('min_elevation_m')}-{r.get('max_elevation_m')}m"
                ),
            ),
            "soilgrids": (
                lambda: check_and_sync_soil(farmer_id, lat, lon, parcel.get("soil_texture", "Alluvial Loam")),
                lambda r: (
                    f"DB Verified (pH {(r.get('surface_0_5cm') or {}).get('ph')})"
                    if r.get("sync_action") == "db_match_skip"
                    else f"+ISRIC Soil (SOC {(r.get('surface_0_5cm') or {}).get('soil_organic_carbon_g_kg')} g/kg)"
                ),
            ),
            "sentinel2": (
                lambda: self._attach_zone_id(check_and_sync_sentinel2(farmer_id, bbox), farmer_id),
                lambda r: (
                    f"DB EPSG:3857 | NDVI {(r.get('summary') or {}).get('mean_ndvi')}"
                    if r.get("sync_action") == "db_match_no_new_pass"
                    else f"+EPSG:3857 {(r.get('grid_shape') or [0,0])[0]}x{(r.get('grid_shape') or [0,0])[1]} | NDVI {(r.get('summary') or {}).get('mean_ndvi')}"
                ),
            ),
        }

        agent1_outputs: dict[str, dict[str, Any] | None] = {}
        with ThreadPoolExecutor(max_workers=6) as pool:
            hazard_fut = pool.submit(_get_global_disaster_feeds)
            future_map = {
                pool.submit(self._exec, nid, emit, fn, summ, report_to_main): nid
                for nid, (fn, summ) in tasks.items()
            }
            for fut in as_completed(future_map):
                nid = future_map[fut]
                agent1_outputs[nid] = fut.result()
            hazard_fut.result()

        nasa_res = agent1_outputs.get("nasa_power")
        live_res = agent1_outputs.get("live_weather")
        dem_res = agent1_outputs.get("dem_terrain")
        soil_res = agent1_outputs.get("soilgrids")
        s2_res = agent1_outputs.get("sentinel2")

        # 2. DB Compare & Delta Persist
        db_res = self._exec(
            "db_persist",
            emit,
            lambda: self._persist_to_db(parcel, nasa_res, live_res, dem_res, soil_res, s2_res),
            lambda r: f"Delta +{r['telemetry_upserted']} rows | DB: {r['total_parcel_telemetry_rows']}d",
            report_to_main,
        )

        # 3. Main Agent Hazard Radar (uses pre-warmed GDACS/EONET cache + 14d weather cross-check)
        hazard_report = self.supervisor.scan_nearby_disasters(lat, lon, area_name, city_name, live_res)

        # 4. AI Agent 2: Data Processing / Refining + RF/DT Stress Prediction
        pred_res = self._exec(
            "agent2_predict",
            emit,
            lambda: self.predictor.analyze(parcel, nasa_res, live_res, dem_res, s2_res),
            lambda r: f"{(r.get('stress_diagnosis') or {}).get('predicted_driver')} ({(r.get('stress_diagnosis') or {}).get('confidence_pct')}%)",
            report_to_main,
        )

        # 5. Rotation Engine Tool
        rot_res = self._exec(
            "agent3_rotate",
            emit,
            lambda: self.rotator.recommend(parcel, soil_res, pred_res, priority=priority),
            lambda r: f"{(r.get('farmer_verdict') or {}).get('suitability_status')} | Priority: {r.get('priority_used')}",
            report_to_main,
        )
        effective_priority = (rot_res or {}).get("priority_used", priority or "save_water")

        # 6. AI Agent 3: Rotation + Climate Shift + Nearby Disasters + Farmer Advisory
        ai_res = self._exec(
            "agent4_ollama",
            emit,
            lambda: self.advisor.synthesize(
                parcel, s2_res, soil_res, pred_res or {}, rot_res or {}, hazard_report
            ),
            lambda r: f"{r.get('model')} | Hazards: {hazard_report.get('alert_level', 'CLEAR')}",
            report_to_main,
        )

        # 7. Main Agent Final Integrity Audit across all step reports (Agent 1, DB, Agent 2, Agent 3)
        main_audit = self._exec(
            "main_agent",
            emit,
            lambda: self.supervisor.audit_pipeline(
                parcel=parcel,
                node_outputs=agent1_outputs,
                node_statuses=node_statuses,
                hazard_report=hazard_report,
                prediction_res=pred_res,
                rotation_res=rot_res,
                db_res=db_res,
                ai_res=ai_res,
                step_ledger=step_ledger,
            ),
            lambda r: f"{r['overall_integrity']} | Steps: {r.get('reported_steps_count', 0)}/{r.get('expected_steps_count', 10)} | Hazards: {(r.get('nearby_hazards') or {}).get('alert_level')}",
        )

        total_ms = round((time.perf_counter() - t_total) * 1000, 1)
        run_status = "completed" if not (main_audit or {}).get("error_nodes") else "completed_with_errors"
        # Persist as 'auditing' first so background Kafka watcher cannot publish before the kafka node finishes.
        run_id = self._log_workflow_run(
            farmer_id=farmer_id,
            trigger_type=trigger_type,
            priority=effective_priority,
            status="auditing",
            started_utc=started_utc,
            duration_ms=total_ms,
            prediction=pred_res,
            rotations=rot_res,
            ai_advice=ai_res,
            main_audit=main_audit,
            node_states=node_results,
        )

        # 8. Kafka: Auditing & Logging (after AI Agent 3, before Output)
        kafka_res = self._exec(
            "kafka",
            emit,
            lambda: self._run_kafka_audit(run_id, farmer_id, main_audit, final_status=run_status),
            lambda r: (
                f"Audited Run #{run_id} -> {r.get('topic')}"
                if r.get("mode") == "kafka_live"
                else (
                    f"Kafka {r.get('mode', 'standby')}"
                    if r.get("status") != "degraded"
                    else f"Kafka degraded ({r.get('error', 'offline')})"
                )
            ),
        )
        self._update_logged_nodes(run_id, node_results, final_status=run_status)

        return {
            "run_id": run_id,
            "zone_id": farmer_id,
            "area": area_name,
            "city": city_name,
            "priority": effective_priority,
            "trigger_type": trigger_type,
            "started_utc": started_utc,
            "total_duration_ms": total_ms,
            "db_stats": db_res,
            "prediction": pred_res,
            "rotations": rot_res,
            "ai_advice": ai_res,
            "main_audit": main_audit,
            "kafka": kafka_res,
            "nodes": node_results,
        }

    @staticmethod
    def _attach_zone_id(res: dict[str, Any], zone_id: str) -> dict[str, Any]:
        res["zone_id"] = zone_id
        return res

    def _exec(
        self,
        node_id: str,
        emit: Callable[[str, str, dict[str, Any]], None],
        fn: Callable[[], dict[str, Any]],
        summarizer: Callable[[dict[str, Any]], str],
        on_report: Callable[[str, str, float | None, str, dict[str, Any] | None], None] | None = None,
    ) -> dict[str, Any] | None:
        emit(node_id, "running", {"summary": "Executing..."})
        try:
            res = fn()
            raw_status = res.get("status", "ok")
            if raw_status == "error":
                status = "error"
            elif raw_status == "ok":
                status = "success"
            else:
                status = "degraded"
            summary_txt = summarizer(res)
            latency_ms = res.get("latency_ms")
            emit(
                node_id,
                status,
                {
                    "latency_ms": latency_ms,
                    "summary": summary_txt,
                    "output": res,
                },
            )
            if on_report:
                on_report(node_id, status, latency_ms, summary_txt, res)
            return res
        except Exception as exc:
            err_payload = {"status": "error", "error": type(exc).__name__}
            emit(
                node_id,
                "error",
                {
                    "latency_ms": 0.0,
                    "summary": "Node execution failed",
                    "output": err_payload,
                },
            )
            if on_report:
                on_report(node_id, "error", 0.0, "Node execution failed", err_payload)
            return None

    def _persist_to_db(
        self,
        parcel_meta: dict[str, Any],
        nasa_res: dict[str, Any] | None,
        live_res: dict[str, Any] | None,
        dem_res: dict[str, Any] | None,
        soil_res: dict[str, Any] | None,
        s2_res: dict[str, Any] | None,
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        farmer_id = parcel_meta["farmer_id"]
        area_name = parcel_meta.get("area") or parcel_meta.get("farmer_name")
        city_name = parcel_meta.get("city") or parcel_meta.get("district")
        upserted = 0
        heatmap_saved = False

        with get_db_session() as db:
            parcel = db.get(FarmParcel, farmer_id)
            verified_soil_ok = (
                soil_res
                and soil_res.get("status") == "ok"
                and "ISRIC SoilGrids" in str(soil_res.get("source", ""))
            )
            if parcel is None:
                parcel = FarmParcel(
                    farmer_id=farmer_id,
                    farmer_name=area_name,
                    district=city_name,
                    tehsil=parcel_meta.get("tehsil", city_name),
                    block=parcel_meta.get("block", area_name.split()[0]),
                    cluster_id=parcel_meta["cluster_id"],
                    parcel_name=f"{area_name}, {city_name}",
                    lat=float(parcel_meta["centroid"]["lat"]),
                    lon=float(parcel_meta["centroid"]["lon"]),
                    bbox_json=json.dumps(parcel_meta["bbox"]),
                    area_hectares=float(parcel_meta.get("area_hectares", 3.0)),
                    soil_texture=parcel_meta["soil_texture"],
                    current_rotation=parcel_meta["current_rotation"],
                    priority_default=parcel_meta.get("priority_default", "save_water"),
                    soilgrids_json=json.dumps(soil_res) if verified_soil_ok else None,
                )
                db.add(parcel)
            else:
                parcel.farmer_name = area_name
                parcel.district = city_name
                parcel.parcel_name = f"{area_name}, {city_name}"
                if verified_soil_ok:
                    parcel.soilgrids_json = json.dumps(soil_res)
                parcel.updated_at = datetime.now(timezone.utc)

            merged_days: dict[str, tuple[str, dict[str, Any]]] = {}
            if live_res and live_res.get("sync_action") != "db_match_skip":
                for rec in live_res.get("records", []):
                    merged_days[rec["date"]] = ("live_forecast", rec)
            if nasa_res and nasa_res.get("sync_action") != "db_match_skip":
                for rec in nasa_res.get("records", []):
                    merged_days[rec["date"]] = ("nasa_nrt", rec)

            existing = {
                row.date: row
                for row in db.query(DailyTelemetry).filter(DailyTelemetry.farmer_id == farmer_id).all()
            }

            for dt_str, (src_tag, rec) in merged_days.items():
                row = existing.get(dt_str)
                if row is None:
                    row = DailyTelemetry(farmer_id=farmer_id, date=dt_str)
                    db.add(row)
                elif row.source == "nasa_nrt" and src_tag == "live_forecast":
                    continue
                row.source = src_tag
                row.temp_max_c = float(rec["temp_max_C"])
                row.temp_min_c = float(rec["temp_min_C"])
                row.temp_mean_c = float(rec["temp_mean_C"])
                row.rainfall_mm = float(rec.get("rainfall_mm") or 0.0)
                row.relative_humidity_pct = rec.get("relative_humidity_pct")
                row.solar_irradiance_mj = rec.get("solar_irradiance_MJ")
                row.wind_speed_ms = rec.get("wind_speed_ms")
                row.wind_gusts_kmh = rec.get("wind_gusts_kmh")
                row.weather_code = rec.get("weather_code")
                row.et0_fao_mm = rec.get("et0_fao_mm")
                row.surface_wetness = rec.get("surface_soil_moisture_0_5cm")
                row.rootzone_wetness = rec.get("rootzone_soil_moisture_0_100cm")
                row.et_flux = rec.get("evapotranspiration_flux_MJ")
                row.vpd_kpa = float(rec["vpd_kpa"])
                row.gdd_base5 = float(rec["gdd_base5"])
                row.cwsi = rec.get("cwsi")
                row.heat_stress_flag = bool(rec.get("heat_stress_ge_35C", False))
                row.frost_risk_flag = bool(rec.get("frost_risk_le_4C", False))
                upserted += 1

            if (
                s2_res
                and s2_res.get("status") == "ok"
                and s2_res.get("scene_id")
                and s2_res.get("sync_action") != "db_match_no_new_pass"
            ):
                scene_id = s2_res["scene_id"]
                hm = (
                    db.query(ParcelHeatmap)
                    .filter(ParcelHeatmap.farmer_id == farmer_id, ParcelHeatmap.scene_id == scene_id)
                    .first()
                )
                if hm is None:
                    hm = ParcelHeatmap(farmer_id=farmer_id, scene_id=scene_id)
                    db.add(hm)
                summary_with_ver = {**(s2_res.get("summary") or {}), "reproj_version": REPROJ_VERSION}
                hm.scene_datetime = s2_res.get("scene_datetime", "")
                hm.grid_shape_json = json.dumps(s2_res.get("grid_shape", []))
                hm.summary_json = json.dumps(summary_with_ver)
                hm.grids_json = json.dumps(s2_res.get("grids", {}))
                hm.elevation_json = json.dumps(dem_res) if dem_res else None
                heatmap_saved = True

            db.commit()
            total_rows = db.query(DailyTelemetry).filter(DailyTelemetry.farmer_id == farmer_id).count()
            total_runs = db.query(WorkflowRun).count()

        return {
            "status": "ok",
            "database_engine": "sqlite" if settings.database_url.startswith("sqlite") else "sql",
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
            "telemetry_upserted": upserted,
            "heatmap_saved": heatmap_saved,
            "total_parcel_telemetry_rows": total_rows,
            "prior_workflow_runs": total_runs,
        }

    def _prepare_run_for_kafka_publish(self, run_id: int, final_status: str, topic: str) -> None:
        """Finalize auditing run status and include the kafka node before publishing."""
        if run_id <= 0:
            return
        with get_db_session() as db:
            run = db.get(WorkflowRun, run_id)
            if run is not None and run.status == "auditing":
                states = json.loads(run.node_states_json or "{}")
                if "kafka" not in states:
                    states["kafka"] = {
                        "status": "success",
                        "message": f"Auditing Run #{run_id} -> {topic}",
                        "output": {
                            "agent": "Kafka — Auditing & Logging",
                            "role": "Auditing & Logging",
                            "status": "ok",
                            "mode": "kafka_live",
                            "topic": topic,
                            "run_id": run_id,
                        },
                    }
                    run.node_states_json = json.dumps(states)
                run.status = final_status
                db.commit()

    def _run_kafka_audit(
        self,
        run_id: int,
        farmer_id: str,
        main_audit: dict[str, Any] | None,
        final_status: str = "completed",
    ) -> dict[str, Any]:
        """Step 8: Stream audited workflow summary to Kafka when FIELDSHIFT_KAFKA=1."""
        t0 = time.perf_counter()
        topic = "fieldshift.workflow.completed.v1"
        if os.getenv("FIELDSHIFT_KAFKA") != "1":
            return {
                "agent": "Kafka — Auditing & Logging",
                "role": "Auditing & Logging",
                "status": "ok",
                "mode": "audit_standby",
                "topic": topic,
                "run_id": run_id,
                "zone_id": farmer_id,
                "integrity": (main_audit or {}).get("overall_integrity"),
                "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
                "note": "Audit standby (start with FIELDSHIFT_KAFKA=1 and broker on 127.0.0.1:9092 to stream events).",
            }

        try:
            from phase2_backend.audit_log import failure
            from phase2_backend.database import engine
            from phase2_backend.kafka_lab import ensure_topic
            from phase2_backend.kafka_worker import forward

            if engine.dialect.name != "sqlite" or engine.url.database in (None, ":memory:"):
                raise RuntimeError("Local Kafka publisher requires file-backed SQLite")

            db_path = Path(engine.url.database).resolve()
            checkpoint = db_path.with_name(db_path.name + ".kafka-offset")
            ensure_topic()
            self._prepare_run_for_kafka_publish(run_id, final_status, topic)
            published_count = forward(db_path, checkpoint)
            return {
                "agent": "Kafka — Auditing & Logging",
                "role": "Auditing & Logging",
                "status": "ok",
                "mode": "kafka_live",
                "topic": topic,
                "run_id": run_id,
                "zone_id": farmer_id,
                "published_runs": published_count,
                "audit_logs": ["logs/workflow.log", "logs/errors.log", "logs/kafka.log"],
                "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
            }
        except Exception as exc:
            try:
                from phase2_backend.audit_log import failure

                failure("Kafka pipeline node", exc)
            except Exception:
                pass
            return {
                "agent": "Kafka — Auditing & Logging",
                "role": "Auditing & Logging",
                "status": "degraded",
                "mode": "kafka_unavailable",
                "topic": topic,
                "run_id": run_id,
                "zone_id": farmer_id,
                "error": type(exc).__name__,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
            }

    def _update_logged_nodes(
        self,
        run_id: int,
        node_states: dict[str, Any],
        final_status: str | None = None,
    ) -> None:
        if run_id <= 0 or "kafka" not in node_states:
            return
        compact_nodes = {}
        for nid, nd in node_states.items():
            out = nd.get("output")
            if nid == "sentinel2" and isinstance(out, dict):
                out = {k: v for k, v in out.items() if k != "grids"}
            compact_nodes[nid] = {**nd, "output": out}
        with get_db_session() as db:
            run = db.get(WorkflowRun, run_id)
            if run is not None:
                run.node_states_json = json.dumps(compact_nodes)
                if final_status is not None:
                    run.status = final_status
                db.commit()

    def _log_workflow_run(
        self,
        farmer_id: str,
        trigger_type: str,
        priority: str,
        status: str,
        started_utc: str,
        duration_ms: float,
        prediction: dict[str, Any] | None,
        rotations: dict[str, Any] | None,
        ai_advice: dict[str, Any] | None,
        main_audit: dict[str, Any] | None,
        node_states: dict[str, Any],
    ) -> int:
        compact_nodes = {}
        for nid, nd in node_states.items():
            out = nd.get("output")
            if nid == "sentinel2" and isinstance(out, dict):
                out = {k: v for k, v in out.items() if k != "grids"}
            compact_nodes[nid] = {**nd, "output": out}

        with get_db_session() as db:
            run = WorkflowRun(
                farmer_id=farmer_id,
                trigger_type=trigger_type,
                priority=priority,
                status=status,
                started_utc=started_utc,
                duration_ms=duration_ms,
                prediction_json=json.dumps(prediction) if prediction else None,
                rotations_json=json.dumps(rotations) if rotations else None,
                ai_advice_json=json.dumps(ai_advice) if ai_advice else None,
                main_audit_json=json.dumps(main_audit) if main_audit else None,
                node_states_json=json.dumps(compact_nodes),
            )
            db.add(run)
            db.commit()
            db.refresh(run)
            return int(run.id)

    def load_latest_run_for_farmer(self, farmer_id: str) -> dict[str, Any] | None:
        """Rehydrate the latest persisted multi-agent run + 10m grid from SQLite."""
        init_db()
        with get_db_session() as db:
            run = (
                db.query(WorkflowRun)
                .filter(WorkflowRun.farmer_id == farmer_id)
                .order_by(WorkflowRun.id.desc())
                .first()
            )
            if run is None:
                return None

            hm = (
                db.query(ParcelHeatmap)
                .filter(ParcelHeatmap.farmer_id == farmer_id)
                .order_by(ParcelHeatmap.id.desc())
                .first()
            )
            nodes = json.loads(run.node_states_json) if run.node_states_json else {}
            if hm and "sentinel2" in nodes and isinstance(nodes["sentinel2"].get("output"), dict):
                nodes["sentinel2"]["output"]["zone_id"] = farmer_id
                nodes["sentinel2"]["output"]["grids"] = json.loads(hm.grids_json)

            return {
                "run_id": run.id,
                "farmer_id": run.farmer_id,
                "trigger_type": run.trigger_type,
                "priority": run.priority,
                "status": run.status,
                "started_utc": run.started_utc,
                "total_duration_ms": run.duration_ms,
                "prediction": json.loads(run.prediction_json) if run.prediction_json else None,
                "rotations": json.loads(run.rotations_json) if run.rotations_json else None,
                "ai_advice": json.loads(run.ai_advice_json) if run.ai_advice_json else None,
                "main_audit": json.loads(run.main_audit_json) if run.main_audit_json else None,
                "nodes": nodes,
            }


class ScheduledSyncAgent:
    """Round-robin background scheduler cycling through all 245 Zone 1 parcels."""

    def __init__(self, on_trigger_cb: Callable[[str], None]) -> None:
        self.on_trigger_cb = on_trigger_cb
        self.enabled: bool = True
        self.interval_minutes: int = settings.sync_interval_minutes
        self.last_auto_sync_utc: str | None = None
        self.last_synced_zone_id: str | None = None
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()

    @staticmethod
    def _pick_next_stale_zone_id() -> str | None:
        with get_db_session() as db:
            parcels = db.query(FarmParcel).order_by(FarmParcel.updated_at.asc()).all()
            if not parcels:
                return None
            for p in parcels:
                if db.query(DailyTelemetry).filter(DailyTelemetry.farmer_id == p.farmer_id).count() == 0:
                    return p.farmer_id
            return parcels[0].farmer_id

    def _loop(self) -> None:
        while not self._stop_event.wait(timeout=max(60, self.interval_minutes * 60)):
            if not self.enabled:
                continue
            target_id = self._pick_next_stale_zone_id()
            if target_id:
                self.last_auto_sync_utc = datetime.now(timezone.utc).isoformat()
                self.last_synced_zone_id = target_id
                self.on_trigger_cb(target_id)
