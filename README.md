# FieldShift — Adapting Farms with NASA Data

> **2026 NASA International Space Apps Challenge:** [Adapting Farms with NASA Data](https://www.spaceappschallenge.org/2026/challenges/adapting-farms-with-nasa-data/)  
> **Live Deployment:** [https://nasa-five-flax.vercel.app](https://nasa-five-flax.vercel.app)

---

## Application Screenshots & Overview

### 1. Home Page (`Hero.tsx` + `LeftSidebarNav.tsx`)
![FieldShift Home Page](docs/screenshots/home.jpg)
- **Fit-to-Screen Botanical Glass Bento**: Designed to fit completely inside desktop (`1440x900`) and laptop (`1280x720`) viewports with zero vertical scrolling.
- **Left Vertical Navigation Bar**: Houses only the 6 core controls — **FieldShift Logo**, **Home**, **Dashboard**, **EN** / **हिं** instant language toggles, and **User Profile** (with live backend connection indicator).
- **Center 4-Stage Rotation Loop**: Animated seasonal crop-rotation showcase cycling through **01 Paddy Rice**, **02 Pulses Break**, **03 Maize Shift**, and **04 Wheat Harvest** alongside transparent crop cutouts.
- **Farmer Benefits & Quick Access**: Explains root-zone water saving, early weak-corner detection, and direct access to the **Dashboard** and **Farmer Access Portal** for Zone 1.

---

### 2. Spatial GIS Dashboard (`FarmerDashboard.tsx`)
![FieldShift Spatial GIS Dashboard](docs/screenshots/dashboard.jpg)
- **10m Georeferenced Parcel Map (`EPSG:3857`)**: Overlays Sentinel-2 L2A `NDVI` (Crop Health), `BSI` (Bare Soil), `NDWI` (Wetness), `DEM` (30m Copernicus Elevation/Slope), and Sentinel-2 True Color `RGB` pixel-for-pixel onto sub-meter Esri World Imagery tiles.
- **4-Quadrant Precision Diagnostics**: Splits every farm polygon into interactive **NW / NE / SW / SE** sectors highlighting the weakest quadrant (e.g., `NW Sector · NDVI 0.34 · Weakest`) with hover pixel inspection.
- **Floating Field Inspection Card**: Shows live grid dimensions (`78x76`), last update date, **Crop Stress Index** (`0–100`), **Soil Moisture**, **Water Need (`ET₀`)**, **Temperature**, **Soil pH**, irrigation urgency banner, layer cycle toggle, and **Run Check** pipeline trigger.
- **Right Telemetry Panel & Drawers**:
  - **Headline Advisory & 7-Day Action Checklist**: Dynamic farmer checklist and plain-language summary tailored to the active Zone 1 area.
  - **Farm Overview & Weather Cards**: ISRIC SoilGrids pH, organic carbon (`SOC`), soil texture, slope/elevation range, min/max temperature, humidity, wind gusts, and 14-day cumulative rainfall.
  - **Crop Rotations & Live Telemetry Tiles**: 22-segment comparison bars for ranked Zone 1 rotations (showing water savings `-% H₂O` vs baseline fit), **Soil Moisture**, **NDVI Greenness**, and **Evaporation Rate**.
  - **AI Insights, Stress & Water Windows**: Quick-switch thumbnails (`NDVI Health`, `NDWI Water`, `Sentinel RGB`), quadrant-focused agronomic recommendation, stress gauge, and 14-day `ET₀` demand sparkline.
  - **Slide-Over Drawers**: Switch any of the **11 districts and 245 areas** (`Search`), adjust seasonal priorities (`Crop Rotations`), view ML explanation bullets (`Weather & Stress`), or inspect multi-agent node status and Ops controls (`System`).

---

### 3. Multilingual Farmer Login (`FarmerLoginPage.tsx` + `LanguageMenu.tsx`)
![FieldShift Farmer Login Page](docs/screenshots/login.jpg)
- **Split Botanical Design**: Organic light-sage left illustration panel joined via a smooth SVG S-curve divider to a dark-olive form panel.
- **Complete English & Hindi (`हिन्दी`) Experience**: Instant global switching via the left navbar (**EN** / **हिं**) or the header **LanguageMenu** converts UI labels, crop names, soil textures, stress drivers, Zone 1 cities, and all 245 agricultural areas into clean Devanagari (`Noto Sans Devanagari`) alongside English (`Plus Jakarta Sans` / `Inter`). Also includes Punjabi (`ਪੰਜਾਬੀ`) and Marathi (`मराठी`) UI support in login onboarding.
- **Guided Farm Setup**: Captures farmer name, District/City, Village/Farm Area, Approximate Farm Size, Main Water Source, Current Crop System, and Main Goal (`Save Water`, `Strong Soil`, `Break Pests`, `Best Income`), backed by signed `HttpOnly` cookie sessions.

---

## Team Members

| Name | University Roll Number |
| :--- | :--- |
| **Aarav Srivastava** | `12515000010` |
| **Devansh Goyal** | `2415000507` |
| **Kirti Vardhan Gupta** | `2415000825` |
| **Harshit Trivedi** | `2415000669` |

---

## System Architecture

```mermaid
flowchart TD
    Main["Main Agent (Supervisor)<br/>Step Reports + GDACS/EONET Hazards"]
    Start(["Start Trigger"]) --> A1["Agent 1 · Parallel Delta-Sync & Caching"]
    Start -. Report .-> Main
    A1 -. Report .-> Main

    subgraph Ingest["Agent 1 Fetchers · Redis + Spatial Cell + SQLite Cache"]
        direction TB
        F1["NASA POWER · 900s Cell / Redis + SQLite Delta"]
        F2["Open-Meteo 14d · 600s Redis TTL / SQLite Fallback"]
        F3["Copernicus DEM · Static SQLite / 86400s Redis"]
        F4["ISRIC SoilGrids · Static SQLite / 86400s Redis"]
        F5["Sentinel-2 10m · 900s STAC Cell / Redis + SQLite Raster"]
    end

    A1 --> F1 & F2 & F3 & F4 & F5
    F1 & F2 & F3 & F4 & F5 --> DB[("Zone 1 SQLite DB<br/>245 Parcels")]
    DB -. Report .-> Main
    DB --> A2["Agent 2 · RF & DT Crop Stress Model"]
    A2 -. Report .-> Main
    A2 --> A3["Agent 3 · Rotation & AI Advice"]
    Main -->|Verified Hazards| A3
    A3 -. Report .-> Main
    A3 --> Kafka["Kafka · Auditing & Logging"]
    Kafka --> Output(["Output · Farmer Brief & Telemetry"])
    Kafka -. "FIELDSHIFT_KAFKA=1" .-> Topic["fieldshift.workflow.completed.v1"]
    Topic --> Consumer["Audit Consumer"] --> Logs["logs/workflow.log · errors.log · kafka.log"]
```

Click any of the 5 **Agent 1 fetcher nodes** (`NASA POWER`, `Open-Meteo`, `Copernicus DEM`, `ISRIC SoilGrids`, `Sentinel-2 10m`) in the backend monitor to inspect its data source, cache layer (`Redis hit`, `Redis miss`, `Redis bypass`, `Memory`, `SQLite`), and configured TTL. The TTL is a fixed policy value (reads do not extend expiry). **Kafka** displays its active mode (`Live`, `Standby`, or `Unavailable`) alongside execution latency.

### Multi-Agent Backend Pipeline (`fieldshift/`)
1. **AI Agent 1 (`phase1_ingest/` & `phase2_backend/delta_sync.py`)** — Concurrently synchronizes NASA POWER daily agroclimatology/MERRA-2 soil moisture (`900s` 0.25° cell/Redis cache + SQLite delta), Open-Meteo 14-day forecasts & storm gusts (`600s` Redis TTL + SQLite fallback), Copernicus 30m DEM elevation grids & ISRIC SoilGrids 250m profiles (static SQLite + `86400s` Redis), Esri World Imagery aerial tiles (thread-safe locked disk cache), and Sentinel-2 L2A 10m COGs warped pixel-for-pixel into `EPSG:3857` with cloud masking (`SCL`, `900s` STAC Redis/memory check + SQLite raster).
2. **AI Agent 2 (`phase2_backend/prediction_agent.py`)** — Bridges CERES solar lag with Open-Meteo irradiance, evaluates SHA-256-verified **Random Forest** and **Decision Tree** stress models, computes 5-year climate anomalies, and performs **NW / NE / SW / SE** quadrant diagnostics.
3. **Main Supervisor Agent (`phase2_backend/main_agent.py`)** — Receives live step-by-step completion/error reports from every node, cross-verifies active (`<=72h`) high-severity hazards across **GDACS**, **NASA EONET v3**, and local 14-day storm data, and compiles the integrity verdict.
4. **AI Agent 3 (`phase2_backend/rotation_engine.py`, `ollama_advisor.py`)** — Ranks 4 Zone 1 crop rotations against empirical water/nitrogen/pest/cash-income tradeoffs and synthesizes farmer checklists via **Google Gemini** (`GEMINI_API_KEY`), local **Ollama** (`gemma3:4b`), or deterministic fallback.
5. **Kafka (`phase2_backend/kafka_lab.py`, `kafka_worker.py`, `audit_log.py`)** — Sits after **AI Agent 3** and before **Output** to handle **Auditing & Logging**. Publishes completed/failed workflow runs idempotently to `fieldshift.workflow.completed.v1` on local Apache Kafka (`127.0.0.1:9092`) with durable SQLite `.kafka-offset` checkpoints and streams consumed events into UTC-midnight rotating audit logs (`logs/workflow.log`, `logs/errors.log`, `logs/kafka.log`).

---

## Verified ML & Geospatial Metrics

- **Dataset Split**: **230,125** Zone 1 agricultural records across **11 districts and 245 areas** (`2021–2024` train `144,625` rows | `2025–2026` future test `85,500` rows).
- **Random Forest (`n=100, max_depth=10`)**: **`92.88%`** future test accuracy (`92.86%` weighted F1).
- **Decision Tree (`max_depth=7`)**: **`89.73%`** future test accuracy.
- **Spatial Alignment**: `1:1` `EPSG:3857` parcel canvas alignment with Esri World Imagery basemaps.

---

## Tech Stack

| Layer | Technologies |
| :--- | :--- |
| **Frontend** | React 18, TypeScript 5.6, Vite 6, Tailwind CSS v4, React Bits, Hugeicons, Lucide React |
| **Localization** | Bilingual English + full Devanagari Hindi (`farmerTranslations.ts`, `localizeDomainData.ts`, `Noto Sans Devanagari`) |
| **Backend API** | Python 3.11+, FastAPI, Uvicorn, Pydantic v2, SQLAlchemy 2, SQLite (`WAL`) |
| **ML & Geospatial** | `scikit-learn==1.9.0`, `joblib`, `pandas`, `numpy`, `scipy`, `rasterio`, `Pillow`, `pystac-client` |
| **External Data & LLM** | NASA POWER, Open-Meteo, Copernicus Sentinel-2 (Element84 STAC), Copernicus DEM, ISRIC SoilGrids, Esri Imagery, GDACS, NASA EONET v3, Google Gemini / Ollama |
| **Caching & TTL** | Redis + SQLite fallback/reuse across Agent 1 fetchers (`600s` Open-Meteo forecast, `900s` NASA POWER / Sentinel-2 STAC cells, `86400s` Redis / static SQLite for DEM & SoilGrids) · [Cache guide](fieldshift/WEATHER_CACHE.md) |
| **Auditing & Logging** | Apache Kafka (`3.9.1`, `confluent-kafka`), `TimedRotatingFileHandler` (`workflow.log`, `errors.log`, `kafka.log`) |
| **Hosting** | Vercel (Frontend + `/api/*` Proxy Rewrite), Railway (FastAPI Backend) |

---

## Repository Structure

```text
Field_shift/
├── docs/screenshots/                   # UI screenshots embedded in README
│   ├── home.jpg
│   ├── dashboard.jpg
│   └── login.jpg
├── index.html                          # Vite entry point, Plus Jakarta Sans / Inter / Noto Sans Devanagari
├── package.json                        # dev, typecheck, build & preview scripts
├── vite.config.ts                      # Vite dev server (/api proxy) & security headers
├── vercel.json                         # Production /api/* rewrite & HTTP security headers
├── README.md                           # Project documentation
├── src/
│   ├── App.tsx                         # Auth session hydration, routing & EN/HI language sync
│   ├── main.tsx                        # React mount wrapped in AppErrorBoundary
│   ├── api/fieldshiftApi.ts            # Typed API client with credentials & CSRF header
│   ├── i18n/
│   │   ├── farmerTranslations.ts       # Multilingual dictionaries (heroBento, dashboard, login)
│   │   └── localizeDomainData.ts       # Hindi localizers for 245 Zone 1 areas, crops, soils & ML states
│   └── components/
│       ├── LeftSidebarNav.tsx          # Left-docked 6-item navigation sidebar
│       ├── Hero.tsx                    # Fit-to-screen glass bento Home Page
│       ├── FarmerDashboard.tsx         # Interactive 10m spatial GIS cockpit & drawers
│       ├── FarmerLoginPage.tsx         # Split botanical farmer onboarding page
│       ├── LanguageMenu.tsx            # Compact header language dropdown
│       ├── AppErrorBoundary.tsx        # Bilingual runtime fallback boundary
│       ├── BrandLogo.tsx               # Botanical FieldShift brand mark
│       └── reactbits/                  # GlideSelect, Magnet, etc.
└── fieldshift/
    ├── artifacts/                      # RF/DT .pkl models, baselines, scorecard & checksums.sha256
    ├── config/                         # settings.py (TTLs/Redis/DB), Zone 1 registry (245 areas), crop KB
    ├── data/db/fieldshift.db           # Pre-seeded Zone 1 SQLite database
    ├── phase1_ingest/                  # NASA POWER, Open-Meteo, DEM, SoilGrids, Sentinel-2, weather_cache, Esri
    ├── phase2_backend/                 # monitor_app.py, orchestrator.py, delta_sync.py, kafka_lab/worker, agents
    ├── phase3_frontend/monitor.html    # Live DAG workflow canvas, cache/TTL badges & spatial inspector
    ├── tests/                          # pytest unit, integration, cache, Kafka, Gemini & security tests
    ├── .env.example                    # Environment variable template
    ├── compose.redis.yaml              # Local Redis container for shared TTL caching
    ├── compose.kafka.yaml              # Local Apache Kafka container for audit logging
    ├── ARCHITECTURE.md                 # System & workflow architecture details
    ├── KAFKA.md                        # Kafka producer/consumer audit & log rotation guide
    ├── WEATHER_CACHE.md                # Multi-fetcher caching & TTL reference
    ├── requirements.txt                # Constrained Python dependencies
    └── requirements-kafka.txt          # Optional confluent-kafka dependency
```

---

## Security Controls

- **Sessions, CSRF & Role/IDOR Guards (`fieldshift/phase2_backend/security.py`)**: HMAC-SHA256 `HttpOnly`, `SameSite=Lax` cookies; CSRF + `Origin`/`Referer` verification; zone-scoped farmer sessions (`403` IDOR block); `admin` / `X-API-Key` Ops gating (via inline form without browser `window.prompt`); per-IP sliding-window rate limits; zero farmer PII in `localStorage`/`sessionStorage`.
- **Headers, CORS & SSRF**: Origin allowlisting (`ALLOWED_ORIGINS`), strict CSP (`vercel.json` / `monitor.html`), `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy`, `Permissions-Policy`, `STAC_ALLOWED_ASSET_HOSTS` validation, and SHA-256 checksum checks (`artifacts/checksums.sha256`) prior to loading ML pickles.

---

## API Endpoints

| Endpoint | Method | Access | Purpose |
| :--- | :--- | :--- | :--- |
| `/` | `GET` | Public | Backend workflow DAG monitor (`monitor.html`) |
| `/api/health` | `GET` | Public | Service health, redacted DB stats, LLM & scheduler status |
| `/api/auth/session` | `GET` / `POST` | Public / Same-Origin | Inspect or establish signed `HttpOnly` farmer/admin session |
| `/api/auth/logout` | `POST` | Session + CSRF | Clear session cookie |
| `/api/zone1/cities` | `GET` | Public | Summary across all 11 Zone 1 cities |
| `/api/zones` | `GET` | Public | List/filter all 245 Zone 1 agricultural areas |
| `/api/zones/{zone_id}/telemetry` | `GET` | Public | Daily NASA POWER + 14-day Open-Meteo telemetry |
| `/api/zones/{zone_id}/heatmap` | `GET` | Public | `EPSG:3857` NDVI/BSI/NDWI matrices & 30m DEM grid |
| `/api/zones/{zone_id}/rotations` | `GET` | Public | Ranked 4-option crop rotations by seasonal priority |
| `/api/zones/{zone_id}/aerial.jpg` | `GET` | Public | Cropped Esri aerial tile image for parcel bounding box |
| `/api/zones/{zone_id}/sentinel_rgb.jpg` | `GET` | Public | Same-overpass Sentinel-2 True Color RGB image |
| `/api/workflow/status`, `/runs`, `/node/{id}` | `GET` | Public | Live DAG status, node outputs, and persisted run history |
| `/api/workflow/run` | `POST` | Farmer (own `zone_id`) / Admin | Trigger multi-agent pipeline asynchronously |
| `/api/zone1/batch-sync` | `POST` | Admin (`role=admin` / `X-API-Key`) | Queue batch sync for up to 10 areas in a city |
| `/api/scheduler/toggle` | `POST` | Admin (`role=admin` / `X-API-Key`) | Enable/pause round-robin background sync scheduler |

---

## Local Setup & Verification

### 1. Start the Backend (Terminal 1 — Python 3.11+)
```bash
cd fieldshift
python -m venv .venv
# Windows PowerShell:
.venv\Scripts\Activate.ps1
# macOS / Linux:
# source .venv/bin/activate

pip install -r requirements.txt
cp .env.example .env
python -m uvicorn phase2_backend.monitor_app:app --host 127.0.0.1 --port 8000
```
Configure `GEMINI_API_KEY` in `fieldshift/.env` for cloud Gemini advisories, run `ollama pull gemma3:4b && ollama serve` for local LLM advisories, or rely on the automatic deterministic fallback.

### 2. Start the Frontend (Terminal 2 — Node.js 18+)
```bash
npm install
npm run dev
```
Open **`http://127.0.0.1:5173`**. Vite proxies `/api/*` requests to `http://127.0.0.1:8000`.

### 3. Run Typecheck, Build & Automated Tests
```bash
# Frontend TypeScript check & production bundle
npm run typecheck
npm run build

# Backend unit, integration, Gemini, Kafka & security tests
cd fieldshift
python -m pytest -v
```

### 4. *(Optional)* Run with Local Kafka Auditing & Logging
With Docker Desktop running, install `confluent-kafka` and launch the broker (`apache/kafka:3.9.1` on `127.0.0.1:9092`) + FastAPI publisher/consumer:
```powershell
cd fieldshift
pip install -r requirements-kafka.txt
.\start-kafka.ps1
```
See [fieldshift/KAFKA.md](fieldshift/KAFKA.md) for topic management, replay, and rotating log details.

---

## Cloud Deployment (Railway + Vercel)

- **Backend (Railway):** Set Root Directory to `fieldshift`, Start Command to `uvicorn phase2_backend.monitor_app:app --host 0.0.0.0 --port ${PORT:-8000} --workers 1 --proxy-headers --forwarded-allow-ips="*"`, and configure production variables (`RAILPACK_DEPLOY_APT_PACKAGES=libexpat1`, `FIELDSHIFT_ENV=production`, `FIELDSHIFT_SESSION_SECRET`, `ADMIN_API_KEY`, `GEMINI_API_KEY`, `COOKIE_SECURE=true`, `ENFORCE_HTTPS=true`, `ALLOWED_ORIGINS=https://nasa-five-flax.vercel.app`).
- **Frontend (Vercel):** Deploy repository root with Vite defaults (`npm run build` -> `dist`). `vercel.json` proxies `/api/*` directly to the Railway backend and serves production HTTP security headers.

## Backend Caching & TTL Policy

All 5 Agent 1 fetchers are cached according to how frequently their source updates (live `GDACS / EONET` hazard feeds remain uncached):

| Fetcher | Cache Layers | Default TTL |
| :--- | :--- | :--- |
| **Open-Meteo** (`live_weather`) | Redis (`FIELDSHIFT_WEATHER_TTL_SECONDS`) + SQLite 14d fallback/reuse | **`600s`** (10 min) |
| **NASA POWER** (`nasa_power`) | SQLite delta rows + Redis / 0.25° cell cache (`FIELDSHIFT_CELL_TTL_SECONDS`) | **`900s`** (15 min) |
| **Sentinel-2 10m** (`sentinel2`) | SQLite raster + Redis / 0.1° STAC check (`FIELDSHIFT_CELL_TTL_SECONDS`) | **`900s`** (15 min) |
| **Copernicus DEM** (`dem_terrain`) | Permanent SQLite + Redis (`FIELDSHIFT_STATIC_TTL_SECONDS`) | **`86400s`** Redis / **Static** SQLite |
| **ISRIC SoilGrids** (`soilgrids`) | Permanent SQLite + Redis (`FIELDSHIFT_STATIC_TTL_SECONDS`) | **`86400s`** Redis / **Static** SQLite |

See [fieldshift/WEATHER_CACHE.md](fieldshift/WEATHER_CACHE.md) to enable Redis locally (`docker compose -p fieldshift-cache -f compose.redis.yaml up -d --wait`).
