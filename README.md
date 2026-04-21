# ollama-router

`ollama-router` is a Python reverse proxy for Ollama Cloud that load-balances requests across a pool of cloud API keys while exposing Ollama-compatible native (`/api/*`) and OpenAI-compatible (`/v1/*`) endpoints. It enforces a required client key (`sk-free`) for proxy traffic, maps local model aliases to cloud models, and tracks key session/weekly usage windows with cooldown + retry behavior.

## What it does

- Proxies:
  - `/api/*` -> `https://ollama.com/api/*`
  - `/v1/*` -> `https://ollama.com/v1/*`
- Requires `Authorization: Bearer sk-free` for non-admin routes.
- Injects selected cloud key (`Authorization: Bearer <cloud_key>`) to upstream.
- Rewrites model aliases in JSON payloads.
- Handles streaming pass-through for NDJSON (`/api/*`) and SSE (`/v1/*`).
- Implements key pool policy:
  - per-key concurrency cap 1
  - session window exhaustion (default 5h)
  - weekly budget exhaustion (default 7-day window)
  - cooldown recovery for rate limits
- Persists full key state to `state.json` on shutdown and restores on startup.

## Quickstart

```bash
cd ollama-router
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
cp keys.json.example keys.json
# edit .env KEYS and/or keys.json with real cloud keys

python server.py
```

Default bind: `0.0.0.0:11434`

## Docker usage

```bash
cd ollama-router
docker build -t ollama-router .
docker run --rm -p 11434:11434 --env-file .env -v "$PWD/state.json:/app/state.json" ollama-router
```

If you also use `keys.json`, mount it as:

```bash
docker run --rm -p 11434:11434 --env-file .env \
  -v "$PWD/state.json:/app/state.json" \
  -v "$PWD/keys.json:/app/keys.json" \
  ollama-router
```

## Config reference

### `.env`

| Variable | Default | Description |
|---|---|---|
| `OLLAMA_CLOUD_BASE_URL` | `https://ollama.com` | Upstream Ollama Cloud base URL |
| `ROUTER_HOST` | `0.0.0.0` | Bind host |
| `ROUTER_PORT` | `11434` | Bind port |
| `PROXY_API_KEY` | `sk-free` | Required bearer key for non-admin proxy routes |
| `KEYS` | _(empty)_ | Comma-separated cloud keys |
| `SESSION_LIMIT_HOURS` | `5` | Per-key session window before session-expired status |
| `WEEKLY_USAGE_BUDGET` | `100.0` | Router-estimated weekly budget per key |
| `COOLDOWN_MINUTES` | `15` | Cooldown after rate-limit failures |
| `ROUTER_ADMIN_KEY` | _(empty)_ | Admin bearer key; if empty `/router/*` returns 404 |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warning`, `error` |
| `CONNECT_TIMEOUT_SECONDS` | `10` | Upstream connect timeout |
| `READ_TIMEOUT_SECONDS` | `60` | Upstream read timeout |
| `FIRST_BYTE_TIMEOUT_SECONDS` | `30` | Timeout waiting for first stream chunk |

### `keys.json` (optional overrides)

`keys.json` can be an array or `{"keys":[...]}`. Entries merge with `KEYS` and may override:

- `key` (required)
- `session_limit_hours`
- `weekly_usage_budget`
- `enabled` (optional)

Example:

```json
[
  {
    "key": "sk-cloud-key-1",
    "session_limit_hours": 5,
    "weekly_usage_budget": 120.0,
    "enabled": true
  }
]
```

## Model mapping

| Proxy model alias | Cloud model |
|---|---|
| `k-2.6` | `kimi-k2.6:cloud` |
| `m-2.7` | `minimax-m2.7:cloud` |
| `glm-5.1` | `glm-5.1:cloud` |

## Examples

### OpenAI-compatible non-streaming (`/v1/chat/completions`)

```bash
curl -sS http://127.0.0.1:11434/v1/chat/completions \
  -H "Authorization: Bearer sk-free" \
  -H "Content-Type: application/json" \
  -d '{
    "model":"k-2.6",
    "messages":[{"role":"user","content":"Say hello"}]
  }'
```

### OpenAI-compatible streaming (`/v1/chat/completions`)

```bash
curl -N http://127.0.0.1:11434/v1/chat/completions \
  -H "Authorization: Bearer sk-free" \
  -H "Content-Type: application/json" \
  -d '{
    "model":"glm-5.1",
    "stream": true,
    "messages":[{"role":"user","content":"Count to five"}]
  }'
```

### Native Ollama API (`/api/chat`)

```bash
curl -sS http://127.0.0.1:11434/api/chat \
  -H "Authorization: Bearer sk-free" \
  -H "Content-Type: application/json" \
  -d '{
    "model":"m-2.7",
    "messages":[{"role":"user","content":"Return JSON: {\"ok\":true}"}],
    "stream": false
  }'
```

## Limitations

- Usage accounting is estimated by router logic:
  - native responses prefer `eval_duration` (ns -> seconds units)
  - OpenAI-compatible responses prefer `usage.total_tokens`
  - streaming usage is inferred from stream chunks when available
  - fallback adds `+1.0` unit
- Cloud limits are plan-bound and key/account dependent.
- This router does not create, mint, or refresh cloud keys.
