"""Centralized configuration for the Field Shift multi-resolution pipeline."""

import os
import secrets
from pathlib import Path
from urllib.parse import urlsplit
from pydantic import BaseModel


PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _load_dotenv(env_path: Path) -> None:
    """Populate os.environ from a .env file without overriding set env vars."""
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


def _parse_csv_env(name: str, default: list[str]) -> list[str]:
    raw = os.getenv(name, "").strip()
    if not raw:
        return list(default)
    return [item.strip() for item in raw.split(",") if item.strip()]


def _parse_bool_env(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _validated_ollama_url(raw_url: str, is_prod: bool) -> str:
    parsed = urlsplit(raw_url.strip())
    host = (parsed.hostname or "").lower()
    is_loopback = host in {"127.0.0.1", "localhost", "::1"}
    if parsed.scheme == "https":
        return raw_url.strip()
    if parsed.scheme == "http" and is_loopback and not is_prod:
        return raw_url.strip()
    if parsed.scheme == "http" and is_loopback:
        return raw_url.strip()
    raise ValueError("OLLAMA_BASE_URL must use https:// for non-loopback hosts.")


_load_dotenv(PROJECT_ROOT / ".env")
_ENV_NAME = os.getenv("FIELDSHIFT_ENV", "development").strip().lower()
_IS_PROD = _ENV_NAME == "production"


class Settings(BaseModel):
    """Typed runtime configuration loaded from environment variables or defaults."""

    env: str = _ENV_NAME
    redis_url: str = os.getenv("FIELDSHIFT_REDIS_URL", "").strip().strip('"').strip("'")
    weather_ttl: int = int((os.getenv("FIELDSHIFT_WEATHER_TTL_SECONDS") or "").strip() or "600")
    cell_cache_ttl: int = int((os.getenv("FIELDSHIFT_CELL_TTL_SECONDS") or "").strip() or "900")
    static_cache_ttl: int = int((os.getenv("FIELDSHIFT_STATIC_TTL_SECONDS") or "").strip() or "86400")
    database_url: str = os.getenv(
        "DATABASE_URL",
        f"sqlite:///{(PROJECT_ROOT / 'data' / 'db' / 'fieldshift.db').as_posix()}",
    )
    nasa_power_base_url: str = "https://power.larc.nasa.gov/api/temporal/daily/point"
    nasa_power_lag_days: int = int(os.getenv("NASA_POWER_LAG_DAYS", "3"))
    sentinel_stac_url: str = os.getenv(
        "SENTINEL_STAC_URL", "https://earth-search.aws.element84.com/v1"
    )
    sentinel_max_cloud_pct: int = int(os.getenv("SENTINEL_MAX_CLOUD_PCT", "15"))
    sync_interval_minutes: int = int(os.getenv("SYNC_INTERVAL_MINUTES", "360"))

    ollama_base_url: str = _validated_ollama_url(
        os.getenv("OLLAMA_BASE_URL", "http://127.0.0.1:11434"), _IS_PROD
    )
    ollama_model: str = os.getenv("OLLAMA_MODEL", "gemma3:4b")
    ollama_timeout_s: int = int(os.getenv("OLLAMA_TIMEOUT_S", "75"))

    # Google Gemini API (recommended cloud LLM provider when GEMINI_API_KEY is set)
    gemini_api_key: str = os.getenv("GEMINI_API_KEY", "").strip().strip('"').strip("'")
    gemini_model: str = (
        os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite").strip().strip('"').strip("'")
        or "gemini-3.5-flash-lite"
    )
    gemini_timeout_s: int = int(os.getenv("GEMINI_TIMEOUT_S", "30"))

    # Security, CORS, Session & SSRF controls
    allowed_origins: list[str] = _parse_csv_env(
        "ALLOWED_ORIGINS",
        [
            "http://localhost:5173",
            "http://127.0.0.1:5173",
            "http://localhost:8000",
            "http://127.0.0.1:8000",
        ],
    )
    session_secret: str = os.getenv("FIELDSHIFT_SESSION_SECRET") or secrets.token_urlsafe(32)
    session_ttl_seconds: int = int(os.getenv("SESSION_TTL_SECONDS", "43200"))
    admin_api_key: str = os.getenv("ADMIN_API_KEY", "").strip()
    cookie_secure: bool = _parse_bool_env("COOKIE_SECURE", _IS_PROD)
    enforce_https: bool = _parse_bool_env("ENFORCE_HTTPS", _IS_PROD)
    stac_allowed_asset_hosts: list[str] = _parse_csv_env(
        "STAC_ALLOWED_ASSET_HOSTS",
        [
            "earth-search.aws.element84.com",
            "sentinel-cogs.s3.us-west-2.amazonaws.com",
            "sentinel-s2-l2a.s3.amazonaws.com",
            "e84-earth-search-sentinel-data.s3.us-west-2.amazonaws.com",
        ],
    )

    legacy_zone1_csv_dir: Path = Path(
        os.getenv("LEGACY_ZONE1_CSV_DIR", str(PROJECT_ROOT / "data" / "legacy"))
    )
    legacy_meerut_csv: Path = Path(
        os.getenv("LEGACY_MEERUT_CSV", str(PROJECT_ROOT / "data" / "legacy" / "meerut.csv"))
    )

    farmers_registry_path: Path = PROJECT_ROOT / "config" / "zone1_farmers_registry.json"
    crop_kb_path: Path = PROJECT_ROOT / "config" / "crop_rotation_kb.json"


settings = Settings()

