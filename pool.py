import asyncio
import hashlib
import json
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from config import KeyConfig

WEEK_SECONDS = 7 * 24 * 3600
RECOVERY_INTERVAL_SECONDS = 30


def _utc_iso(ts: float | None) -> str | None:
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


def _mask_key(key: str) -> str:
    if len(key) < 8:
        return "***"
    return f"{key[:3]}...{key[-4:]}"


def _key_id_for_secret(key: str) -> str:
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:10]
    return f"key_{digest}"


@dataclass
class KeyState:
    key: str
    key_id: str
    key_masked: str
    session_limit_hours: float
    weekly_usage_budget: float
    enabled: bool
    status: str
    session_started_at: float
    session_resets_at: float
    weekly_usage_units: float
    weekly_reset_at: float
    cooldown_until: float
    active_requests: int
    total_requests: int
    last_used_at: float | None
    last_error: str | None
    consecutive_failures: int

    def to_persisted_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "key_id": self.key_id,
            "session_limit_hours": self.session_limit_hours,
            "weekly_usage_budget": self.weekly_usage_budget,
            "enabled": self.enabled,
            "status": self.status,
            "session_started_at": self.session_started_at,
            "session_resets_at": self.session_resets_at,
            "weekly_usage_units": self.weekly_usage_units,
            "weekly_reset_at": self.weekly_reset_at,
            "cooldown_until": self.cooldown_until,
            "active_requests": self.active_requests,
            "total_requests": self.total_requests,
            "last_used_at": self.last_used_at,
            "last_error": self.last_error,
            "consecutive_failures": self.consecutive_failures,
        }

    def to_public_dict(self) -> dict[str, Any]:
        return {
            "key_id": self.key_id,
            "key_masked": self.key_masked,
            "status": self.status,
            "enabled": self.enabled,
            "session_limit_hours": self.session_limit_hours,
            "weekly_usage_budget": self.weekly_usage_budget,
            "session_started_at": _utc_iso(self.session_started_at),
            "session_resets_at": _utc_iso(self.session_resets_at),
            "weekly_usage_units": round(self.weekly_usage_units, 6),
            "weekly_reset_at": _utc_iso(self.weekly_reset_at),
            "cooldown_until": _utc_iso(self.cooldown_until) if self.cooldown_until > 0 else None,
            "active_requests": self.active_requests,
            "total_requests": self.total_requests,
            "last_used_at": _utc_iso(self.last_used_at),
            "last_error": self.last_error,
            "consecutive_failures": self.consecutive_failures,
        }


class KeyPool:
    def __init__(
        self,
        *,
        key_configs: list[KeyConfig],
        state_file: Path,
        cooldown_minutes: int,
        logger: Callable[..., None],
    ) -> None:
        self._state_file = state_file
        self._cooldown_seconds = max(1, cooldown_minutes * 60)
        self._logger = logger
        self._lock = asyncio.Lock()
        self._recovery_task: asyncio.Task[None] | None = None
        self._keys: dict[str, KeyState] = {}
        self._load_or_initialize(key_configs)

    def _new_state(self, cfg: KeyConfig, now: float) -> KeyState:
        session_seconds = max(1.0, cfg.session_limit_hours * 3600.0)
        key_id = _key_id_for_secret(cfg.key)
        return KeyState(
            key=cfg.key,
            key_id=key_id,
            key_masked=_mask_key(cfg.key),
            session_limit_hours=cfg.session_limit_hours,
            weekly_usage_budget=cfg.weekly_usage_budget,
            enabled=cfg.enabled,
            status="available" if cfg.enabled else "disabled",
            session_started_at=now,
            session_resets_at=now + session_seconds,
            weekly_usage_units=0.0,
            weekly_reset_at=now + WEEK_SECONDS,
            cooldown_until=0.0,
            active_requests=0,
            total_requests=0,
            last_used_at=None,
            last_error=None,
            consecutive_failures=0,
        )

    def _hydrate_state(self, persisted: dict[str, Any], cfg: KeyConfig, now: float) -> KeyState:
        session_seconds = max(1.0, cfg.session_limit_hours * 3600.0)
        state = KeyState(
            key=cfg.key,
            key_id=_key_id_for_secret(cfg.key),
            key_masked=_mask_key(cfg.key),
            session_limit_hours=cfg.session_limit_hours,
            weekly_usage_budget=cfg.weekly_usage_budget,
            enabled=cfg.enabled,
            status=str(persisted.get("status", "available")),
            session_started_at=float(persisted.get("session_started_at", now)),
            session_resets_at=float(persisted.get("session_resets_at", now + session_seconds)),
            weekly_usage_units=float(persisted.get("weekly_usage_units", 0.0)),
            weekly_reset_at=float(persisted.get("weekly_reset_at", now + WEEK_SECONDS)),
            cooldown_until=float(persisted.get("cooldown_until", 0.0)),
            active_requests=0,
            total_requests=int(persisted.get("total_requests", 0)),
            last_used_at=(
                float(persisted["last_used_at"])
                if persisted.get("last_used_at") is not None
                else None
            ),
            last_error=persisted.get("last_error"),
            consecutive_failures=int(persisted.get("consecutive_failures", 0)),
        )
        self._recover_state(state, now)
        return state

    def _load_or_initialize(self, key_configs: list[KeyConfig]) -> None:
        now = time.time()
        persisted_by_key: dict[str, dict[str, Any]] = {}
        if self._state_file.exists():
            with self._state_file.open("r", encoding="utf-8") as handle:
                payload = json.load(handle)
            for item in payload.get("keys", []):
                key = item.get("key")
                if key:
                    persisted_by_key[str(key)] = item

        for cfg in key_configs:
            persisted = persisted_by_key.get(cfg.key)
            if persisted:
                state = self._hydrate_state(persisted, cfg, now)
            else:
                state = self._new_state(cfg, now)
            self._keys[state.key_id] = state

    def _recover_state(self, state: KeyState, now: float) -> None:
        session_seconds = max(1.0, state.session_limit_hours * 3600.0)

        while state.weekly_reset_at <= now:
            state.weekly_reset_at += WEEK_SECONDS
            state.weekly_usage_units = 0.0
            if state.status == "exhausted":
                state.status = "available"
                state.last_error = None

        while state.session_resets_at <= now:
            state.session_started_at = state.session_resets_at
            state.session_resets_at += session_seconds
            if state.status == "session_expired":
                state.status = "available"
                state.last_error = None

        if state.cooldown_until > 0 and now >= state.cooldown_until and state.status in {"rate_limited", "cooldown"}:
            state.status = "available"
            state.last_error = None

        if not state.enabled:
            state.status = "disabled"
            return

        if state.status == "disabled":
            state.status = "available"

        if state.status == "available":
            if state.weekly_usage_units >= state.weekly_usage_budget:
                state.status = "exhausted"
            elif (now - state.session_started_at) >= session_seconds:
                state.status = "session_expired"

    def _counts(self, now: float) -> dict[str, int]:
        exhausted = 0
        rate_limited = 0
        session_expired = 0
        in_cooldown = 0
        disabled = 0
        for state in self._keys.values():
            if state.status == "exhausted":
                exhausted += 1
            if state.status == "rate_limited":
                rate_limited += 1
            if state.status == "session_expired":
                session_expired += 1
            if state.status == "disabled":
                disabled += 1
            if state.cooldown_until > now:
                in_cooldown += 1
        return {
            "total": len(self._keys),
            "exhausted": exhausted,
            "rate_limited": rate_limited,
            "session_expired": session_expired,
            "in_cooldown": in_cooldown,
            "disabled": disabled,
        }

    def _retry_after_seconds(self, now: float) -> int:
        candidates: list[float] = []
        has_busy = False
        for state in self._keys.values():
            if state.active_requests >= 1 and state.enabled:
                has_busy = True
            if state.cooldown_until > now:
                candidates.append(state.cooldown_until - now)
            if state.status == "session_expired":
                candidates.append(max(1.0, state.session_resets_at - now))
            if state.status == "exhausted":
                candidates.append(max(1.0, state.weekly_reset_at - now))
        if candidates:
            return max(1, int(min(candidates)))
        if has_busy:
            return 1
        return 300

    def _log_skip(self, *, state: KeyState, reason: str, now: float) -> None:
        self._logger(
            "info",
            "key_skip",
            key_id=state.key_id,
            reason=reason,
            status=state.status,
            cooldown_until=_utc_iso(state.cooldown_until) if state.cooldown_until > now else None,
        )

    async def start(self) -> None:
        if self._recovery_task is None:
            self._recovery_task = asyncio.create_task(self._recovery_loop())

    async def stop(self) -> None:
        if self._recovery_task:
            self._recovery_task.cancel()
            try:
                await self._recovery_task
            except asyncio.CancelledError:
                pass
            self._recovery_task = None
        await self.save_state()

    async def _recovery_loop(self) -> None:
        while True:
            await asyncio.sleep(RECOVERY_INTERVAL_SECONDS)
            async with self._lock:
                now = time.time()
                for state in self._keys.values():
                    previous = state.status
                    self._recover_state(state, now)
                    if previous != state.status:
                        self._logger(
                            "info",
                            "key_recovered",
                            key_id=state.key_id,
                            previous_status=previous,
                            status=state.status,
                        )

    async def save_state(self) -> None:
        async with self._lock:
            payload = {
                "version": 1,
                "saved_at": time.time(),
                "keys": [state.to_persisted_dict() for state in self._keys.values()],
            }
            tmp = self._state_file.with_suffix(".tmp")
            with tmp.open("w", encoding="utf-8") as handle:
                json.dump(payload, handle, indent=2, sort_keys=True)
            tmp.replace(self._state_file)

    async def acquire(self) -> tuple[KeyState | None, dict[str, Any] | None]:
        async with self._lock:
            now = time.time()
            for state in self._keys.values():
                self._recover_state(state, now)

            candidates: list[KeyState] = []
            for state in self._keys.values():
                if not state.enabled or state.status == "disabled":
                    state.status = "disabled"
                    self._log_skip(state=state, reason="disabled", now=now)
                    continue
                if state.status != "available":
                    self._log_skip(state=state, reason=state.status, now=now)
                    continue

                session_seconds = max(1.0, state.session_limit_hours * 3600.0)
                if (now - state.session_started_at) >= session_seconds:
                    state.status = "session_expired"
                    state.last_error = "session_limit_reached"
                    self._log_skip(state=state, reason="session_expired", now=now)
                    continue
                if state.weekly_usage_units >= state.weekly_usage_budget:
                    state.status = "exhausted"
                    state.last_error = "weekly_usage_exhausted"
                    self._log_skip(state=state, reason="exhausted", now=now)
                    continue
                if state.cooldown_until > now:
                    state.status = "cooldown"
                    self._log_skip(state=state, reason="cooldown", now=now)
                    continue
                if state.active_requests >= 1:
                    self._log_skip(state=state, reason="concurrency_cap", now=now)
                    continue
                candidates.append(state)

            if not candidates:
                details = self._counts(now)
                retry_after = self._retry_after_seconds(now)
                payload = {
                    "error": "no_available_keys",
                    "retry_after": retry_after,
                    "details": details,
                }
                self._logger("warning", "pool_exhausted", retry_after=retry_after, details=details)
                return None, payload

            selected = min(
                candidates,
                key=lambda item: (
                    item.weekly_usage_units,
                    item.total_requests,
                    item.active_requests,
                ),
            )
            selected.active_requests += 1
            selected.total_requests += 1
            selected.last_used_at = now
            return selected, None

    async def complete_success(self, key_id: str, *, usage_units: float) -> dict[str, Any]:
        async with self._lock:
            now = time.time()
            state = self._keys.get(key_id)
            if not state:
                return {}
            if state.active_requests > 0:
                state.active_requests -= 1
            state.weekly_usage_units += max(0.0, usage_units)
            state.consecutive_failures = 0
            state.last_error = None
            if state.enabled:
                state.status = "available"
            self._recover_state(state, now)
            return state.to_public_dict()

    async def complete_failure(
        self,
        key_id: str,
        *,
        category: str,
        error_message: str,
    ) -> dict[str, Any]:
        async with self._lock:
            now = time.time()
            state = self._keys.get(key_id)
            if not state:
                return {}
            if state.active_requests > 0:
                state.active_requests -= 1
            state.consecutive_failures += 1
            state.last_error = error_message

            if category == "rate_limited":
                state.status = "rate_limited"
                state.cooldown_until = now + self._cooldown_seconds
            elif category == "exhausted":
                state.status = "exhausted"
                state.weekly_usage_units = max(state.weekly_usage_units, state.weekly_usage_budget)
            elif category == "session_expired":
                state.status = "session_expired"
            elif category == "cooldown":
                state.status = "cooldown"
                state.cooldown_until = now + self._cooldown_seconds
            else:
                if state.enabled:
                    state.status = "available"

            self._recover_state(state, now)
            return state.to_public_dict()

    async def get_health(self) -> dict[str, Any]:
        async with self._lock:
            now = time.time()
            for state in self._keys.values():
                self._recover_state(state, now)
            counts = self._counts(now)
            counts["available"] = sum(1 for state in self._keys.values() if state.status == "available")
            return counts

    async def list_keys(self) -> list[dict[str, Any]]:
        async with self._lock:
            now = time.time()
            for state in self._keys.values():
                self._recover_state(state, now)
            return [self._keys[key_id].to_public_dict() for key_id in sorted(self._keys.keys())]

    async def reload(self, key_configs: list[KeyConfig]) -> dict[str, Any]:
        async with self._lock:
            now = time.time()
            current_by_key = {state.key: state for state in self._keys.values()}
            reloaded: dict[str, KeyState] = {}
            added = 0
            updated = 0
            removed = 0

            for cfg in key_configs:
                existing = current_by_key.get(cfg.key)
                if existing is None:
                    added += 1
                    state = self._new_state(cfg, now)
                else:
                    updated += 1
                    state = existing
                    state.session_limit_hours = cfg.session_limit_hours
                    state.weekly_usage_budget = cfg.weekly_usage_budget
                    state.enabled = cfg.enabled
                    if not state.enabled:
                        state.status = "disabled"
                    elif state.status == "disabled":
                        state.status = "available"
                    self._recover_state(state, now)
                reloaded[state.key_id] = state

            removed = len(self._keys) - len(reloaded)
            self._keys = reloaded
            return {"added": added, "updated": updated, "removed": removed, "total": len(self._keys)}

    async def reset_key(self, key_id: str) -> bool:
        async with self._lock:
            now = time.time()
            state = self._keys.get(key_id)
            if not state:
                return False
            session_seconds = max(1.0, state.session_limit_hours * 3600.0)
            state.status = "disabled" if not state.enabled else "available"
            state.session_started_at = now
            state.session_resets_at = now + session_seconds
            state.weekly_usage_units = 0.0
            state.weekly_reset_at = now + WEEK_SECONDS
            state.cooldown_until = 0.0
            state.active_requests = 0
            state.last_error = None
            state.consecutive_failures = 0
            return True

    async def disable_key(self, key_id: str) -> bool:
        async with self._lock:
            state = self._keys.get(key_id)
            if not state:
                return False
            state.enabled = False
            state.status = "disabled"
            state.active_requests = 0
            return True
