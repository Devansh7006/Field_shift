# Technical Architecture Specification (3-Phase Pipeline)

## 1. Resolution Strategy: Why Two Data Tiers Are Required

| Layer | Data Source | Native Resolution | Refresh Latency | Role in System |
| :--- | :--- | :--- | :--- | :--- |
| **Intra-Farm Spatial Heatmap** | ESA Copernicus Sentinel-2 L2A (STAC COG) | **10 m – 20 m** | ~5 days | True within-parcel pixels (`NDVI`, `NDWI`, `BSI` bare-soil tillage) |
| **Micro-Topography** | SRTM / Copernicus GLO-30 DEM | **30 m** | Static | 3D terrain elevation mesh, slope, waterlogging depressions |
| **Soil Physics Baseline** | ISRIC SoilGrids v2.0 | **250 m** | Static | Clay/Sand %, Soil Organic Carbon (SOC), pH |
| **Daily Climate & Moisture** | NASA POWER (MERRA-2 / CERES) | **0.5° × 0.625°** | 2–3 days (meteo), 5–7 days (solar) | 5-year historical baseline, GDD, frost/heat shocks, `GWETROOT` |
| **Live Latency Bridge** | Open-Meteo / Station Forecast | Point / ~9 km | Real-time (T-2d..T+7d) | Fills NASA POWER's trailing 2–3 day lag |

---

## 2. Database Entity Schema (`phase2_backend/models.py`)

```text
farmers (1) ───────< (N) farm_parcels
                           ├──< daily_telemetry       (parcel_id, date PK | weather, soil wetness, VPD, CWSI, frost)
                           ├──< parcel_heatmaps       (parcel_id, scene_date, layer_type | 2D JSON/float matrix)
                           └──< rotation_assessments  (parcel_id, evaluated_at, priority_profile, ranked_json)

sync_agent_logs (run_id, started_at, completed_at, source, records_inserted, status, error_detail)
```

---

## 3. Scheduled and manual workflows

`ScheduledSyncAgent` in `phase2_backend/orchestrator.py` selects a parcel for a scheduled run. Both manual and scheduled workflows use the [backend pipeline](README.md#architecture-overview).

The Open-Meteo bridge requests three days of history and a 14-day forecast. With [Redis enabled](WEATHER_CACHE.md), the first request after expiry fetches new data even when SQLite still covers those dates. The workflow saves node metadata for later inspection. The [Kafka audit step](KAFKA.md) follows persistence.

`GET /api/workflow/status` returns current cache policy in `weather_cache.enabled` and `ttl_seconds`. The selected run supplies `result`, `run_ttl_seconds` and `kafka_mode`. Missing values represent unavailable information. These fields do not probe Redis or Kafka availability.
