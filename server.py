import asyncio
import json
import os
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import httpx
from aiohttp import web

from config import RouterConfig, load_config, load_key_configs_from_sources
from pool import KeyPool

MAX_RETRIES = 3
MODEL_ALIAS_MAP = {
    "k-2.6": "kimi-k2.6:cloud",
    "m-2.7": "minimax-m2.7:cloud",
    "glm-5.1": "glm-5.1:cloud",
}
RETRYABLE_STATUS_CODES = {401, 403, 429, 500, 502, 503}
REQUEST_BLOCKED_HEADERS = {
    "authorization",
    "host",
    "transfer-encoding",
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "upgrade",
}
RESPONSE_BLOCKED_HEADERS = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
}
LOG_LEVELS = {"debug": 10, "info": 20, "warning": 30, "error": 40}


def _utc_now_iso() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


def _safe_float(value: Any) -> float | None:
    if isinstance(value, (int, float)):
        return float(value)
    return None


def _extract_usage_units_from_payload(payload: Any) -> float | None:
    eval_duration_ns: float | None = None
    total_tokens: float | None = None
    stack = [payload]
    while stack:
        current = stack.pop()
        if isinstance(current, dict):
            eval_duration = _safe_float(current.get("eval_duration"))
            if eval_duration and eval_duration > 0:
                eval_duration_ns = eval_duration
            usage = current.get("usage")
            if isinstance(usage, dict):
                tokens = _safe_float(usage.get("total_tokens"))
                if tokens and tokens > 0:
                    total_tokens = tokens
            for value in current.values():
                if isinstance(value, (dict, list)):
                    stack.append(value)
        elif isinstance(current, list):
            for item in current:
                if isinstance(item, (dict, list)):
                    stack.append(item)

    if eval_duration_ns and eval_duration_ns > 0:
        return eval_duration_ns / 1_000_000_000.0
    if total_tokens and total_tokens > 0:
        return total_tokens
    return None


class StreamingUsageEstimator:
    def __init__(self) -> None:
        self._buffer = ""
        self._eval_duration_ns = 0.0
        self._total_tokens = 0.0

    def _record_usage(self, payload: Any) -> None:
        units = _extract_usage_units_from_payload(payload)
        if units is None:
            return
        eval_duration = _safe_float(payload.get("eval_duration")) if isinstance(payload, dict) else None
        if eval_duration and eval_duration > 0:
            self._eval_duration_ns = max(self._eval_duration_ns, eval_duration)
            return
        usage = payload.get("usage") if isinstance(payload, dict) else None
        if isinstance(usage, dict):
            tokens = _safe_float(usage.get("total_tokens"))
            if tokens and tokens > 0:
                self._total_tokens = max(self._total_tokens, tokens)

    def _process_line(self, line: str) -> None:
        text = line.strip()
        if not text or text.startswith(":"):
            return
        if text.startswith("data:"):
            text = text[5:].strip()
            if text == "[DONE]":
                return
        try:
            payload = json.loads(text)
        except json.JSONDecodeError:
            return
        self._record_usage(payload)

    def add_chunk(self, chunk: bytes) -> None:
        self._buffer += chunk.decode("utf-8", errors="ignore")
        while "\n" in self._buffer:
            line, self._buffer = self._buffer.split("\n", 1)
            self._process_line(line)

    def finalize(self) -> float:
        tail = self._buffer.strip()
        if tail:
            self._process_line(tail)
        if self._eval_duration_ns > 0:
            return self._eval_duration_ns / 1_000_000_000.0
        if self._total_tokens > 0:
            return self._total_tokens
        return 1.0


@dataclass
class AppState:
    config: RouterConfig
    pool: KeyPool
    client: httpx.AsyncClient
    started_at: float
    min_log_level: int

    def log(self, level: str, event: str, **fields: Any) -> None:
        current = LOG_LEVELS.get(level, LOG_LEVELS["info"])
        if current < self.min_log_level:
            return
        entry = {"ts": _utc_now_iso(), "level": level, "event": event}
        entry.update(fields)
        print(json.dumps(entry, separators=(",", ":"), default=str), flush=True)


def _rewrite_models(payload: Any) -> tuple[Any, str | None, str | None]:
    model_proxy: str | None = None
    model_cloud: str | None = None

    def walk(node: Any) -> Any:
        nonlocal model_proxy, model_cloud
        if isinstance(node, dict):
            updated: dict[str, Any] = {}
            for key, value in node.items():
                if key == "model" and isinstance(value, str):
                    if model_proxy is None:
                        model_proxy = value
                    mapped = MODEL_ALIAS_MAP.get(value, value)
                    if model_cloud is None:
                        model_cloud = mapped
                    updated[key] = mapped
                else:
                    updated[key] = walk(value)
            return updated
        if isinstance(node, list):
            return [walk(item) for item in node]
        return node

    rewritten = walk(payload)
    return rewritten, model_proxy, model_cloud


def _response_headers(raw_headers: httpx.Headers, *, streaming: bool) -> dict[str, str]:
    headers: dict[str, str] = {}
    for key, value in raw_headers.items():
        if key.lower() in RESPONSE_BLOCKED_HEADERS:
            continue
        headers[key] = value
    if streaming:
        headers.pop("Content-Length", None)
    return headers


def _request_headers(request: web.Request) -> dict[str, str]:
    headers: dict[str, str] = {}
    for key, value in request.headers.items():
        if key.lower() in REQUEST_BLOCKED_HEADERS:
            continue
        headers[key] = value
    return headers


def _is_stream_response(content_type: str) -> bool:
    content_type = content_type.lower()
    return ("text/event-stream" in content_type) or ("application/x-ndjson" in content_type)


def _stream_intent(query: web.Request, parsed_json: Any) -> bool:
    stream_from_query = query.query.get("stream", "").strip().lower() in {"1", "true", "yes"}
    stream_from_json = bool(isinstance(parsed_json, dict) and parsed_json.get("stream") is True)
    return stream_from_query or stream_from_json


def _categorize_retryable_failure(status_code: int) -> str:
    if status_code == 429:
        return "rate_limited"
    if status_code in {401, 403}:
        return "exhausted"
    return "transient"


def _estimate_usage_from_body(body: bytes) -> float:
    if not body:
        return 1.0
    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return 1.0
    units = _extract_usage_units_from_payload(payload)
    return units if units is not None else 1.0


def _json_error(message: str, status: int) -> web.Response:
    return web.json_response({"error": message}, status=status)


@web.middleware
async def auth_middleware(request: web.Request, handler: Any) -> web.StreamResponse:
    app_state: AppState = request.app["state"]
    auth_header = request.headers.get("Authorization", "")

    if request.path.startswith("/router/"):
        if not app_state.config.router_admin_key:
            raise web.HTTPNotFound()
        expected = f"Bearer {app_state.config.router_admin_key}"
        if auth_header != expected:
            return _json_error("unauthorized", 401)
    else:
        expected = f"Bearer {app_state.config.proxy_api_key}"
        if auth_header != expected:
            return _json_error("unauthorized", 401)

    return await handler(request)


async def handle_health(request: web.Request) -> web.Response:
    app_state: AppState = request.app["state"]
    counts = await app_state.pool.get_health()
    return web.json_response(
        {
            "status": "ok",
            "uptime_seconds": int(time.time() - app_state.started_at),
            "pool": counts,
        }
    )


async def handle_keys(request: web.Request) -> web.Response:
    app_state: AppState = request.app["state"]
    return web.json_response({"keys": await app_state.pool.list_keys()})


async def handle_keys_reload(request: web.Request) -> web.Response:
    app_state: AppState = request.app["state"]
    cfg = app_state.config
    key_configs = load_key_configs_from_sources(
        keys_csv=os.getenv("KEYS", ""),
        keys_file=cfg.keys_file,
        default_session_limit_hours=cfg.session_limit_hours,
        default_weekly_usage_budget=cfg.weekly_usage_budget,
    )
    summary = await app_state.pool.reload(key_configs)
    return web.json_response({"reloaded": True, **summary})


async def handle_key_reset(request: web.Request) -> web.Response:
    app_state: AppState = request.app["state"]
    key_id = request.match_info["key_id"]
    ok = await app_state.pool.reset_key(key_id)
    if not ok:
        return _json_error("key_not_found", 404)
    return web.json_response({"ok": True, "key_id": key_id, "action": "reset"})


async def handle_key_disable(request: web.Request) -> web.Response:
    app_state: AppState = request.app["state"]
    key_id = request.match_info["key_id"]
    ok = await app_state.pool.disable_key(key_id)
    if not ok:
        return _json_error("key_not_found", 404)
    return web.json_response({"ok": True, "key_id": key_id, "action": "disabled"})


async def _stream_upstream_to_client(
    *,
    request: web.Request,
    app_state: AppState,
    upstream: httpx.Response,
    key_id: str,
    model_proxy: str | None,
    model_cloud: str | None,
    started: float,
) -> web.StreamResponse:
    headers = _response_headers(upstream.headers, streaming=True)
    response = web.StreamResponse(status=upstream.status_code, headers=headers)
    await response.prepare(request)

    estimator = StreamingUsageEstimator()
    stream_iterator = upstream.aiter_raw()
    first_chunk: bytes | None = None

    try:
        first_chunk = await asyncio.wait_for(
            stream_iterator.__anext__(),
            timeout=app_state.config.first_byte_timeout_seconds,
        )
    except StopAsyncIteration:
        first_chunk = None
    except (asyncio.TimeoutError, httpx.HTTPError) as exc:
        key_snapshot = await app_state.pool.complete_failure(
            key_id,
            category="transient",
            error_message=f"first_byte_failure: {exc}",
        )
        app_state.log(
            "warning",
            "proxy_failure",
            method=request.method,
            path=request.path,
            model_proxy=model_proxy,
            model_cloud=model_cloud,
            key_id=key_id,
            upstream_status=upstream.status_code,
            latency_ms=int((time.perf_counter() - started) * 1000),
            streaming=True,
            usage_units_added=0.0,
            key_weekly_units=key_snapshot.get("weekly_usage_units"),
            error=str(exc),
        )
        await response.write_eof()
        return response

    try:
        if first_chunk:
            estimator.add_chunk(first_chunk)
            await response.write(first_chunk)

        async for chunk in stream_iterator:
            estimator.add_chunk(chunk)
            await response.write(chunk)

        usage_units = estimator.finalize()
        key_snapshot = await app_state.pool.complete_success(key_id, usage_units=usage_units)
        app_state.log(
            "info",
            "proxy_success",
            method=request.method,
            path=request.path,
            model_proxy=model_proxy,
            model_cloud=model_cloud,
            key_id=key_id,
            upstream_status=upstream.status_code,
            latency_ms=int((time.perf_counter() - started) * 1000),
            streaming=True,
            usage_units_added=round(usage_units, 6),
            key_weekly_units=key_snapshot.get("weekly_usage_units"),
        )
    except Exception as exc:
        key_snapshot = await app_state.pool.complete_failure(
            key_id,
            category="transient",
            error_message=f"stream_error: {exc}",
        )
        app_state.log(
            "warning",
            "proxy_failure",
            method=request.method,
            path=request.path,
            model_proxy=model_proxy,
            model_cloud=model_cloud,
            key_id=key_id,
            upstream_status=upstream.status_code,
            latency_ms=int((time.perf_counter() - started) * 1000),
            streaming=True,
            usage_units_added=0.0,
            key_weekly_units=key_snapshot.get("weekly_usage_units"),
            error=str(exc),
        )
    finally:
        await response.write_eof()
    return response


async def handle_proxy(request: web.Request) -> web.StreamResponse:
    app_state: AppState = request.app["state"]
    cfg = app_state.config
    upstream_url = f"{cfg.cloud_base_url}{request.rel_url}"

    raw_body = await request.read()
    parsed_json: Any = None
    model_proxy: str | None = None
    model_cloud: str | None = None
    body_for_upstream = raw_body

    if raw_body and "application/json" in request.headers.get("Content-Type", "").lower():
        try:
            parsed_json = json.loads(raw_body.decode("utf-8"))
            rewritten_payload, model_proxy, model_cloud = _rewrite_models(parsed_json)
            body_for_upstream = json.dumps(rewritten_payload, separators=(",", ":")).encode("utf-8")
        except (UnicodeDecodeError, json.JSONDecodeError):
            parsed_json = None

    streaming_requested = _stream_intent(request, parsed_json)
    base_headers = _request_headers(request)
    last_retryable_status: int | None = None
    last_retryable_body: bytes = b""
    last_retryable_headers: dict[str, str] = {}

    for _attempt in range(1, MAX_RETRIES + 1):
        selected, unavailable = await app_state.pool.acquire()
        if selected is None:
            if last_retryable_status is not None:
                headers = dict(last_retryable_headers)
                headers["X-Router-Error"] = "retries_exhausted"
                return web.Response(status=last_retryable_status, body=last_retryable_body, headers=headers)
            retry_after = unavailable.get("retry_after", 1) if unavailable else 1
            headers = {"Retry-After": str(retry_after)}
            return web.json_response(unavailable or {"error": "no_available_keys"}, status=503, headers=headers)

        key_id = selected.key_id
        key_headers = dict(base_headers)
        key_headers["Authorization"] = f"Bearer {selected.key}"
        if body_for_upstream:
            key_headers["Content-Length"] = str(len(body_for_upstream))
        started = time.perf_counter()

        try:
            async with app_state.client.stream(
                method=request.method,
                url=upstream_url,
                headers=key_headers,
                content=body_for_upstream if body_for_upstream else None,
            ) as upstream:
                upstream_status = upstream.status_code
                upstream_content_type = upstream.headers.get("Content-Type", "")
                is_upstream_stream = _is_stream_response(upstream_content_type)
                should_stream = (streaming_requested or is_upstream_stream) and upstream_status < 400

                if upstream_status in RETRYABLE_STATUS_CODES:
                    body = await upstream.aread()
                    category = _categorize_retryable_failure(upstream_status)
                    key_snapshot = await app_state.pool.complete_failure(
                        key_id,
                        category=category,
                        error_message=f"upstream_status_{upstream_status}",
                    )
                    app_state.log(
                        "warning",
                        "proxy_failure",
                        method=request.method,
                        path=request.path,
                        model_proxy=model_proxy,
                        model_cloud=model_cloud,
                        key_id=key_id,
                        upstream_status=upstream_status,
                        latency_ms=int((time.perf_counter() - started) * 1000),
                        streaming=False,
                        usage_units_added=0.0,
                        key_weekly_units=key_snapshot.get("weekly_usage_units"),
                        error=f"retryable_status_{upstream_status}",
                    )
                    last_retryable_status = upstream_status
                    last_retryable_body = body
                    last_retryable_headers = _response_headers(upstream.headers, streaming=False)
                    continue

                if should_stream:
                    return await _stream_upstream_to_client(
                        request=request,
                        app_state=app_state,
                        upstream=upstream,
                        key_id=key_id,
                        model_proxy=model_proxy,
                        model_cloud=model_cloud,
                        started=started,
                    )

                body = await upstream.aread()
                response_headers = _response_headers(upstream.headers, streaming=False)
                if upstream_status >= 400:
                    key_snapshot = await app_state.pool.complete_success(key_id, usage_units=0.0)
                    app_state.log(
                        "warning",
                        "proxy_failure",
                        method=request.method,
                        path=request.path,
                        model_proxy=model_proxy,
                        model_cloud=model_cloud,
                        key_id=key_id,
                        upstream_status=upstream_status,
                        latency_ms=int((time.perf_counter() - started) * 1000),
                        streaming=False,
                        usage_units_added=0.0,
                        key_weekly_units=key_snapshot.get("weekly_usage_units"),
                        error="non_retryable_upstream_error",
                    )
                    return web.Response(status=upstream_status, body=body, headers=response_headers)

                usage_units = _estimate_usage_from_body(body)
                key_snapshot = await app_state.pool.complete_success(key_id, usage_units=usage_units)
                app_state.log(
                    "info",
                    "proxy_success",
                    method=request.method,
                    path=request.path,
                    model_proxy=model_proxy,
                    model_cloud=model_cloud,
                    key_id=key_id,
                    upstream_status=upstream_status,
                    latency_ms=int((time.perf_counter() - started) * 1000),
                    streaming=False,
                    usage_units_added=round(usage_units, 6),
                    key_weekly_units=key_snapshot.get("weekly_usage_units"),
                )
                return web.Response(status=upstream_status, body=body, headers=response_headers)
        except (httpx.TimeoutException, httpx.NetworkError, httpx.TransportError) as exc:
            key_snapshot = await app_state.pool.complete_failure(
                key_id,
                category="transient",
                error_message=f"network_error: {exc}",
            )
            app_state.log(
                "warning",
                "proxy_failure",
                method=request.method,
                path=request.path,
                model_proxy=model_proxy,
                model_cloud=model_cloud,
                key_id=key_id,
                upstream_status=503,
                latency_ms=int((time.perf_counter() - started) * 1000),
                streaming=False,
                usage_units_added=0.0,
                key_weekly_units=key_snapshot.get("weekly_usage_units"),
                error=str(exc),
            )
            last_retryable_status = 503
            last_retryable_body = b'{"error":"upstream_unreachable"}'
            last_retryable_headers = {"Content-Type": "application/json"}
            continue

    headers = dict(last_retryable_headers)
    headers["X-Router-Error"] = "retries_exhausted"
    return web.Response(
        status=last_retryable_status or 503,
        body=last_retryable_body or b'{"error":"retries_exhausted"}',
        headers=headers,
    )


def create_app(config: RouterConfig) -> web.Application:
    min_log_level = LOG_LEVELS.get(config.log_level, LOG_LEVELS["info"])
    app_state = AppState(
        config=config,
        pool=KeyPool(
            key_configs=config.key_configs,
            state_file=config.state_file,
            cooldown_minutes=config.cooldown_minutes,
            logger=lambda level, event, **fields: app_state.log(level, event, **fields),
        ),
        client=httpx.AsyncClient(
            timeout=httpx.Timeout(
                connect=config.connect_timeout_seconds,
                read=config.read_timeout_seconds,
                write=config.read_timeout_seconds,
                pool=config.connect_timeout_seconds,
            )
        ),
        started_at=time.time(),
        min_log_level=min_log_level,
    )

    app = web.Application(middlewares=[auth_middleware])
    app["state"] = app_state

    app.router.add_get("/router/health", handle_health)
    app.router.add_get("/router/keys", handle_keys)
    app.router.add_post("/router/keys/reload", handle_keys_reload)
    app.router.add_post("/router/keys/{key_id}/reset", handle_key_reset)
    app.router.add_post("/router/keys/{key_id}/disable", handle_key_disable)
    app.router.add_route("*", "/api/{tail:.*}", handle_proxy)
    app.router.add_route("*", "/v1/{tail:.*}", handle_proxy)

    async def on_startup(app_obj: web.Application) -> None:
        state: AppState = app_obj["state"]
        await state.pool.start()
        state.log(
            "warning",
            "usage_estimation_warning",
            message="usage accounting is estimated router-side",
        )

    async def on_shutdown(app_obj: web.Application) -> None:
        state: AppState = app_obj["state"]
        await state.pool.stop()
        await state.client.aclose()

    app.on_startup.append(on_startup)
    app.on_shutdown.append(on_shutdown)
    return app


def main() -> None:
    config = load_config()
    app = create_app(config)
    web.run_app(
        app,
        host=config.router_host,
        port=config.router_port,
        handle_signals=True,
    )


if __name__ == "__main__":
    main()
