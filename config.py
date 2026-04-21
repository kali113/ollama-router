import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dotenv import load_dotenv


@dataclass(frozen=True)
class KeyConfig:
    key: str
    session_limit_hours: float
    weekly_usage_budget: float
    enabled: bool = True


@dataclass(frozen=True)
class RouterConfig:
    cloud_base_url: str
    router_host: str
    router_port: int
    proxy_api_key: str
    session_limit_hours: float
    weekly_usage_budget: float
    cooldown_minutes: int
    router_admin_key: str
    log_level: str
    connect_timeout_seconds: float
    read_timeout_seconds: float
    first_byte_timeout_seconds: float
    keys_file: Path
    state_file: Path
    key_configs: list[KeyConfig]


def _read_int(name: str, default: int) -> int:
    raw = os.getenv(name, str(default)).strip()
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"Invalid integer for {name}: {raw}") from exc


def _read_float(name: str, default: float) -> float:
    raw = os.getenv(name, str(default)).strip()
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"Invalid number for {name}: {raw}") from exc


def _read_keys_csv(raw_keys: str) -> list[str]:
    keys: list[str] = []
    for item in raw_keys.split(","):
        value = item.strip()
        if value:
            keys.append(value)
    return keys


def _coerce_enabled(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"1", "true", "yes", "on"}:
            return True
        if normalized in {"0", "false", "no", "off"}:
            return False
    raise ValueError(f"Invalid enabled value: {value!r}")


def _load_keys_file_entries(keys_file: Path) -> list[dict[str, Any]]:
    if not keys_file.exists():
        return []
    with keys_file.open("r", encoding="utf-8") as handle:
        payload = json.load(handle)
    if isinstance(payload, dict):
        raw_entries = payload.get("keys", [])
    elif isinstance(payload, list):
        raw_entries = payload
    else:
        raise ValueError("keys.json must be a JSON array or {\"keys\": [...]} object")
    if not isinstance(raw_entries, list):
        raise ValueError("keys.json 'keys' field must be an array")
    entries: list[dict[str, Any]] = []
    for idx, item in enumerate(raw_entries):
        if not isinstance(item, dict):
            raise ValueError(f"keys.json entry #{idx} must be an object")
        if not item.get("key"):
            raise ValueError(f"keys.json entry #{idx} is missing required 'key'")
        entries.append(item)
    return entries


def load_key_configs_from_sources(
    *,
    keys_csv: str,
    keys_file: Path,
    default_session_limit_hours: float,
    default_weekly_usage_budget: float,
) -> list[KeyConfig]:
    merged: dict[str, KeyConfig] = {}
    for key in _read_keys_csv(keys_csv):
        merged[key] = KeyConfig(
            key=key,
            session_limit_hours=default_session_limit_hours,
            weekly_usage_budget=default_weekly_usage_budget,
            enabled=True,
        )

    for entry in _load_keys_file_entries(keys_file):
        key = str(entry["key"]).strip()
        if not key:
            continue
        current = merged.get(key)
        session_limit_hours = (
            float(entry["session_limit_hours"])
            if "session_limit_hours" in entry
            else (current.session_limit_hours if current else default_session_limit_hours)
        )
        weekly_usage_budget = (
            float(entry["weekly_usage_budget"])
            if "weekly_usage_budget" in entry
            else (current.weekly_usage_budget if current else default_weekly_usage_budget)
        )
        enabled = (
            _coerce_enabled(entry["enabled"])
            if "enabled" in entry
            else (current.enabled if current else True)
        )
        merged[key] = KeyConfig(
            key=key,
            session_limit_hours=session_limit_hours,
            weekly_usage_budget=weekly_usage_budget,
            enabled=enabled,
        )

    key_configs = list(merged.values())
    if not key_configs:
        raise ValueError("No cloud keys configured. Set KEYS and/or provide keys.json.")
    return key_configs


def load_config(dotenv_path: str | Path = ".env") -> RouterConfig:
    load_dotenv(dotenv_path=dotenv_path, override=False)
    cloud_base_url = os.getenv("OLLAMA_CLOUD_BASE_URL", "https://ollama.com").strip().rstrip("/")
    router_host = os.getenv("ROUTER_HOST", "0.0.0.0").strip()
    router_port = _read_int("ROUTER_PORT", 11434)
    proxy_api_key = os.getenv("PROXY_API_KEY", "sk-free").strip()
    session_limit_hours = _read_float("SESSION_LIMIT_HOURS", 5.0)
    weekly_usage_budget = _read_float("WEEKLY_USAGE_BUDGET", 100.0)
    cooldown_minutes = _read_int("COOLDOWN_MINUTES", 15)
    router_admin_key = os.getenv("ROUTER_ADMIN_KEY", "").strip()
    log_level = os.getenv("LOG_LEVEL", "info").strip().lower()
    connect_timeout_seconds = _read_float("CONNECT_TIMEOUT_SECONDS", 10.0)
    read_timeout_seconds = _read_float("READ_TIMEOUT_SECONDS", 60.0)
    first_byte_timeout_seconds = _read_float("FIRST_BYTE_TIMEOUT_SECONDS", 30.0)

    keys_file = Path("keys.json")
    state_file = Path("state.json")
    key_configs = load_key_configs_from_sources(
        keys_csv=os.getenv("KEYS", ""),
        keys_file=keys_file,
        default_session_limit_hours=session_limit_hours,
        default_weekly_usage_budget=weekly_usage_budget,
    )

    return RouterConfig(
        cloud_base_url=cloud_base_url,
        router_host=router_host,
        router_port=router_port,
        proxy_api_key=proxy_api_key,
        session_limit_hours=session_limit_hours,
        weekly_usage_budget=weekly_usage_budget,
        cooldown_minutes=cooldown_minutes,
        router_admin_key=router_admin_key,
        log_level=log_level,
        connect_timeout_seconds=connect_timeout_seconds,
        read_timeout_seconds=read_timeout_seconds,
        first_byte_timeout_seconds=first_byte_timeout_seconds,
        keys_file=keys_file,
        state_file=state_file,
        key_configs=key_configs,
    )
