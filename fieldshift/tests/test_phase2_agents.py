"""Comprehensive unit & integration tests for restructured Zone 1 multi-agent pipeline."""

from fastapi.testclient import TestClient

from phase1_ingest.agent1_fetcher import get_farmer_by_id
from phase2_backend.main_agent import MainSupervisorAgent
from phase2_backend.monitor_app import app
from phase2_backend.prediction_agent import Agent2StressPredictor, PredictionAgent
from phase2_backend.rotation_engine import Agent3RotationAdvisor, RotationEngine

client = TestClient(app)


def test_user_prediction_agent_and_rotation_engine_artifacts():
    p2 = PredictionAgent()
    out2 = p2.predict(
        {
            "district": "Meerut",
            "month": 5,
            "soil_texture_class": "Alluvial Loam",
            "dominant_crop_system": "Sugarcane / Wheat",
            "nasa_temp_max_C": 40.5,
            "nasa_temp_min_C": 25.8,
            "nasa_rootzone_soil_moisture_0_100cm": 0.35,
            "vapor_pressure_deficit_vpd_kpa": 3.4,
            "sentinel2_ndvi": 0.38,
            "sentinel2_bsi": 0.12,
        }
    )
    assert out2["stress_diagnosis"]["predicted_driver"] == "Extreme Heat & Soil Moisture Deficit"
    assert out2["stress_diagnosis"]["confidence_pct"] >= 85.0
    assert out2["alerts_and_flags"]["extreme_heatwave_ge_40C"] is True
    assert len(out2["farmer_explanation_why"]) >= 1

    r3 = RotationEngine()
    out3 = r3.recommend(out2, priority="save_water")
    assert out3["farmer_verdict"]["suitability_status"] == "NOT IDEAL"
    assert len(out3["ranked_4_rotations"]) == 4
    assert out3["ranked_4_rotations"][0]["role"] == "Current Baseline"


def test_agent2_refining_solar_lag_and_quadrants():
    from datetime import date, timedelta

    farmer = get_farmer_by_id("FRM_MRT_DAURALA_01")
    nasa = {
        "records": [{"date": "2026-11-28", "solar_irradiance_MJ": 12.1}],
        "latest_record": {
            "date": "2026-11-29",
            "temp_max_C": 27.0,
            "temp_min_C": 12.5,
            "temp_mean_C": 19.7,
            "solar_irradiance_MJ": None,  # Simulated NASA CERES lag
            "cwsi": 0.68,
            "vpd_kpa": 1.9,
            "rootzone_soil_moisture_0_100cm": 0.37,
        },
    }
    today = date.today()
    live = {
        "heat_alert_days": 1,
        "frost_alert_days": 0,
        "records": [
            {"date": "2026-11-29", "solar_irradiance_MJ": 11.4, "rainfall_mm": 0.0, "et0_fao_mm": 4.2, "vpd_kpa": 1.8, "temp_max_C": 27.0, "temp_min_C": 12.5}
        ]
        + [
            {"date": (today + timedelta(days=i)).isoformat(), "solar_irradiance_MJ": 11.5, "rainfall_mm": 0.0, "et0_fao_mm": 4.5, "vpd_kpa": 1.8, "temp_max_C": 26.0, "temp_min_C": 11.0}
            for i in range(7)
        ],
    }
    dem = {"relief_drop_m": 9.0}
    s2 = {
        "summary": {"mean_ndvi": 0.50, "mean_bsi": 0.02},
        "grids": {
            "ndvi": [
                [0.70, 0.72, 0.30, 0.32],
                [0.68, 0.71, 0.28, 0.31],
                [0.55, 0.54, 0.52, 0.53],
                [0.56, 0.55, 0.50, 0.51],
            ],
            "bsi": [[0.0] * 4 for _ in range(4)],
            "ndwi": [[0.05] * 4 for _ in range(4)],
        },
    }

    res = Agent2StressPredictor().analyze(farmer, nasa, live, dem, s2)
    assert res["status"] == "ok"
    assert res["data_refining"]["solar_bridged_days"] == 1
    assert "High" in res["irrigation_urgency"]
    assert res["parcel_quadrant_diagnostics"]["weakest_zone"] == "North-East"
    assert res["parcel_quadrant_diagnostics"]["strongest_zone"] == "North-West"


def test_agent3_adaptive_priority_selection():
    farmer = get_farmer_by_id("FRM_MRT_DAURALA_01")
    soil_dry = {"surface_0_5cm": {"soil_organic_carbon_g_kg": 14.0, "sand_pct": 55.0}}
    pred_dry = {
        "district": "Meerut",
        "current_crop": "Sugarcane / Wheat",
        "stress_diagnosis": {"predicted_driver": "Root-Zone Soil Drought"},
        "alerts_and_flags": {"rootzone_drought": True},
        "forecast_14d_stress": {"estimated_cwsi": 0.62, "heat_days_ge_35C": 0},
    }
    rot = Agent3RotationAdvisor()
    auto_res = rot.recommend(farmer, soil_dry, pred_dry)
    assert auto_res["priority_used"] == "save_water"
    assert len(auto_res["ranked_4_rotations"]) == 4

    soil_low_soc = {"surface_0_5cm": {"soil_organic_carbon_g_kg": 8.0, "sand_pct": 35.0}}
    pred_ok = {
        "district": "Meerut",
        "current_crop": "Sugarcane / Wheat",
        "stress_diagnosis": {"predicted_driver": "Normal Seasonal Growth"},
        "alerts_and_flags": {},
        "forecast_14d_stress": {"estimated_cwsi": 0.35, "heat_days_ge_35C": 0},
    }
    n2_res = rot.recommend(farmer, soil_low_soc, pred_ok)
    assert n2_res["priority_used"] == "soil_n2"


def test_main_agent_supervisor_and_storm_detection(monkeypatch):
    sup = MainSupervisorAgent()
    parcel = get_farmer_by_id("FRM_MRT_DAURALA_01")
    audit = sup.audit_pipeline(
        parcel=parcel,
        node_outputs={"soilgrids": {"surface_0_5cm": {"ph": 7.3, "soil_organic_carbon_g_kg": 15.0}}},
        node_statuses={"soilgrids": "error", "nasa_power": "success"},
        hazard_report={
            "alert_level": "HIGH",
            "show_hazard_banner": True,
            "active_disaster_alerts": [{"provider": "GDACS", "title": "Bay Cyclone", "distance_km": 450.0, "advice": "Drain excess water."}],
            "feed_errors": [],
        },
        prediction_res={"stress_diagnosis": {"confidence_pct": 92.0}},
        rotation_res={"priority_used": "save_water"},
    )
    assert audit["overall_integrity"] == "ERROR_PARTIAL"
    assert "soilgrids" in audit["error_nodes"]
    assert any("HIGH SEVERITY HAZARD" in a for a in audit["anomalies"])

    # Verify expired GDACS cyclones (iscurrent="false", e.g. ARNAB-26) are ignored
    import phase2_backend.main_agent as ma
    monkeypatch.setattr(
        ma,
        "_get_global_disaster_feeds",
        lambda: {
            "cached": True,
            "errors": [],
            "feeds_checked": ["GDACS Active Alerts"],
            "eonet_events": [],
            "gdacs_features": [
                {
                    "geometry": {"type": "Point", "coordinates": [81.8, 16.4]},
                    "properties": {
                        "name": "Tropical Cyclone ARNAB-26",
                        "eventtype": "TC",
                        "iscurrent": "false",
                        "todate": "2026-10-28T06:00:00",
                        "alertlevel": "Red",
                    },
                }
            ],
        },
    )
    clean_haz = sup.scan_nearby_disasters(29.118, 77.721, "Daurala", "Meerut", {"records": [{"date": "2026-12-03", "wind_gusts_kmh": 12.0, "rainfall_mm": 0.0}]})
    assert clean_haz["alert_level"] == "NONE"
    assert clean_haz["show_hazard_banner"] is False
    assert clean_haz["active_disaster_alerts"] == []


def test_workflow_and_zone1_endpoints():
    st = client.get("/api/workflow/status")
    assert st.status_code == 200
    nodes = st.json()["nodes"]
    assert "main_agent" in nodes
    assert "agent2_predict" in nodes
    assert "agent4_ollama" in nodes

    health = client.get("/api/health")
    assert health.status_code == 200
    hb = health.json()
    assert hb["database"]["parcels_registered"] == 245
    assert hb["database"]["cities_covered"] == 11

    cities = client.get("/api/zone1/cities")
    assert cities.status_code == 200
    assert cities.json()["cities_count"] == 11

    filtered = client.get("/api/zones?city=Muzaffarnagar")
    assert filtered.status_code == 200
    assert filtered.json()["total_areas"] == 20

    rot = client.get("/api/zones/MZN_01/rotations")
    assert rot.status_code == 200
    assert rot.json()["city"] == "Muzaffarnagar"
    assert len(rot.json()["ranked_4_rotations"]) == 4

    hm = client.get("/api/zones/FRM_MRT_DAURALA_01/heatmap")
    assert hm.status_code == 200
    assert "grids" in hm.json()

    tele = client.get("/api/zones/FRM_MRT_DAURALA_01/telemetry?days=30")
    assert tele.status_code == 200
    assert tele.json()["count"] >= 1


def test_delta_sync_real_only_paths():
    from phase2_backend.delta_sync import (
        check_and_sync_dem,
        check_and_sync_live_weather,
        check_and_sync_nasa_power,
        check_and_sync_soil,
    )

    nasa = check_and_sync_nasa_power("FRM_MRT_DAURALA_01", 29.118, 77.721)
    assert nasa["status"] == "ok"
    assert nasa["sync_action"] in ("db_match_skip", "delta_updated")
    assert nasa["record_count"] >= 15

    live = check_and_sync_live_weather("FRM_MRT_DAURALA_01", 29.118, 77.721)
    assert live["status"] == "ok"
    assert live["sync_action"] in ("db_match_skip", "delta_updated")

    soil = check_and_sync_soil("FRM_MRT_DAURALA_01", 29.118, 77.721, "Alluvial Loam")
    assert soil["status"] == "ok"
    assert "ISRIC SoilGrids" in soil["source"]

    dem = check_and_sync_dem("FRM_MRT_DAURALA_01", [77.7175, 29.1150, 77.7245, 29.1210])
    assert dem["status"] == "ok"
    assert dem["sync_action"] in ("db_match_skip", "fetched_new")


def test_production_invariants_245_zones_and_cloud_mask():
    import json
    from phase2_backend.prediction_agent import _canonical_crop, _canonical_soil, PredictionAgent

    pa = PredictionAgent()
    assert _canonical_crop("Mustard / Wheat", pa.known_crops) == "Wheat / Mustard"
    assert _canonical_crop("Barley / Mustard / Potato", pa.known_crops) == "Potato / Barley / Mustard"

    reg = json.loads(open("config/zone1_farmers_registry.json", encoding="utf-8").read())["farmers"]
    assert len(reg) == 245
    for z in reg:
        s = _canonical_soil(z["soil_texture"], pa.feature_cols)
        c = _canonical_crop(z["current_rotation"], pa.known_crops)
        assert s != "Alluvial Loam" or z["soil_texture"] == "Alluvial Loam"
        assert c in pa.known_crops

    quads = Agent2StressPredictor._compute_quadrant_diagnostics(
        [[0.7, None, 0.3, 0.3], [0.7, 0.7, None, 0.3], [0.5, 0.5, 0.5, 0.5], [0.5, 0.5, 0.5, 0.5]],
        [[0.0, None, 0.1, 0.1], [0.0, 0.0, None, 0.1], [0.05] * 4, [0.05] * 4],
        [[0.1, None, -0.1, -0.1], [0.1, 0.1, None, -0.1], [0.0] * 4, [0.0] * 4],
    )
    assert quads["available"] is True
    assert quads["weakest_zone"] == "North-East"
    assert quads["quadrants"]["North-West"]["mean_ndvi"] > 0.65


def test_persisted_forecast_retains_et0_and_gusts():
    from phase2_backend.delta_sync import check_and_sync_live_weather

    live = check_and_sync_live_weather("FRM_MRT_DAURALA_01", 29.118, 77.721)
    assert live["status"] == "ok"
    assert any(r.get("et0_fao_mm") is not None for r in live["records"])
    assert any(r.get("wind_gusts_kmh") is not None for r in live["records"])


def test_every_step_reports_to_main_agent(monkeypatch):
    import phase2_backend.main_agent as ma
    import phase2_backend.orchestrator as orch_mod
    from phase2_backend.orchestrator import MultiAgentOrchestrator

    orch = MultiAgentOrchestrator()

    monkeypatch.setattr(
        ma,
        "_get_global_disaster_feeds",
        lambda: {
            "cached": True,
            "errors": [],
            "feeds_checked": ["GDACS Active Alerts"],
            "eonet_events": [],
            "gdacs_features": [],
        },
    )
    monkeypatch.setattr(
        orch_mod,
        "check_and_sync_nasa_power",
        lambda fid, lat, lon: {
            "status": "ok",
            "sync_action": "db_match_skip",
            "latency_ms": 1.0,
            "records": [
                {"date": "2026-12-01", "temp_max_C": 22.0, "temp_min_C": 10.0, "temp_mean_C": 16.0, "rainfall_mm": 0.0, "rootzone_wetness": 0.45, "solar_irradiance_MJ": 14.0, "vpd_kpa": 0.8, "gdd_base5": 11.0},
                {"date": "2026-12-02", "temp_max_C": 23.0, "temp_min_C": 11.0, "temp_mean_C": 17.0, "rainfall_mm": 0.0, "rootzone_wetness": 0.46, "solar_irradiance_MJ": 14.2, "vpd_kpa": 0.8, "gdd_base5": 12.0},
            ] * 8,
            "record_count": 16,
        },
    )
    monkeypatch.setattr(
        orch_mod,
        "check_and_sync_live_weather",
        lambda fid, lat, lon: {
            "status": "ok",
            "sync_action": "db_match_skip",
            "latency_ms": 1.0,
            "record_count": 14,
            "storm_gust_days": 0,
            "records": [
                {"date": "2026-12-03", "temp_max_C": 22.0, "temp_min_C": 10.0, "temp_mean_C": 16.0, "rainfall_mm": 0.0, "et0_fao_mm": 2.0, "wind_gusts_kmh": 15.0, "solar_irradiance_MJ": 14.0}
            ],
        },
    )
    monkeypatch.setattr(
        orch_mod,
        "check_and_sync_dem",
        lambda fid, bbox: {
            "status": "ok",
            "sync_action": "db_match_skip",
            "latency_ms": 1.0,
            "min_elevation_m": 220.0,
            "max_elevation_m": 230.0,
            "relief_drop_m": 10.0,
            "mean_slope_deg": 0.8,
            "elevation_grid": [[225.0, 226.0], [224.0, 225.0]],
        },
    )
    monkeypatch.setattr(
        orch_mod,
        "check_and_sync_soil",
        lambda fid, lat, lon, tex: {
            "status": "ok",
            "source": "ISRIC SoilGrids (Cached)",
            "sync_action": "db_match_skip",
            "latency_ms": 1.0,
            "surface_0_5cm": {"ph": 7.2, "soil_organic_carbon_g_kg": 14.0, "sand_pct": 35.0},
        },
    )
    monkeypatch.setattr(
        orch_mod,
        "check_and_sync_sentinel2",
        lambda fid, bbox: {
            "status": "ok",
            "sync_action": "db_match_no_new_pass",
            "latency_ms": 1.0,
            "grid_shape": [4, 4],
            "parcel_valid_pixel_pct": 95.0,
            "summary": {"mean_ndvi": 0.55, "mean_bsi": 0.02, "mean_ndwi": 0.05},
            "grids": {
                "ndvi": [[0.55] * 4] * 4,
                "bsi": [[0.02] * 4] * 4,
                "ndwi": [[0.05] * 4] * 4,
            },
        },
    )
    monkeypatch.setattr(orch, "_persist_to_db", lambda *args, **kwargs: {"status": "ok", "telemetry_upserted": 0, "total_parcel_telemetry_rows": 30})
    monkeypatch.setattr(orch, "_log_workflow_run", lambda **kwargs: 999)
    monkeypatch.setattr(
        orch.advisor,
        "synthesize",
        lambda *args, **kwargs: {
            "status": "ok",
            "model": "test-llm",
            "latency_ms": 1.0,
            "advisory": {"area_summary": "Field conditions steady."},
        },
    )

    events: list[tuple[str, str, dict]] = []
    res = orch.run_workflow(
        "FRM_MRT_DAURALA_01",
        priority="save_water",
        trigger_type="test",
        on_node_update=lambda nid, st, snap: events.append((nid, st, snap)),
    )

    main_audit = res["main_audit"]
    assert main_audit["all_steps_reported"] is True
    assert main_audit["reported_steps_count"] == 10
    assert main_audit["expected_steps_count"] == 10
    reported_ids = [r["node_id"] for r in main_audit["step_reports"]]
    assert set(reported_ids) == set(orch.supervisor.expected_steps)

    # Confirm Main Agent received live progressive step updates before the final audit
    main_running_counts = [
        snap["output"]["reported_steps_count"]
        for nid, st, snap in events
        if nid == "main_agent" and st == "running" and isinstance(snap.get("output"), dict)
    ]
    assert main_running_counts == list(range(1, 11))
