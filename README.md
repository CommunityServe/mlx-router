# mlx-router

A sticky, OpenAI/Anthropic-compatible router for [mlx-serve](https://github.com/STRML/mlx-serve) backends, with a live web dashboard and a built-in 128×64 pixel cluster display that can mirror to a pixoticker relay or any ESP32 driver accepting raw RGB888 frames.

- **Python 3.9+**, standard library only at runtime (no third-party runtime dependencies, no frontend build step, no CDN).
- **Sticky routing** by conversation key (`X-Session-Key` / message prefix hashing) with least-inflight selection and automatic GPU memory-refusal re-homing.
- **Live dashboard** at `/dashboard` (Overview, Backends, Requests with prompt tails & direct-to-server ring, Display gallery).
- **128×64 display engine** rendering `rows`, `cols`, `quad`, `spark`, and `focus` layouts in pure Python (`frame.rgb` / `frame.png`), fed by `/ingest` or the backend sampler, with optional HTTP frame mirroring.

## Installation

Editable install from source:

```bash
pip install -e .
```

Or run directly from the repository checkout with Python 3.9+ (including macOS Xcode `/usr/bin/python3`):

```bash
python3 -m mlx_router -c examples/router.json
```

## Quickstart

1. Copy and edit [`examples/router.json`](examples/router.json):

```bash
cp examples/router.json router.json
```

2. Validate the configuration without starting the server:

```bash
python3 -m mlx_router -c router.json --check
```

3. Start the router:

```bash
MLX_ROUTER_API_KEY="your-router-secret" python3 -m mlx_router -c router.json
```

4. Open `http://127.0.0.1:11234/dashboard` (or `http://127.0.0.1:11234/`, which redirects to `/dashboard`).

## CLI flags

```text
python3 -m mlx_router [-c CONFIG] [--check] [--version]
```

| Flag | Description |
|---|---|
| `-c`, `--config PATH` | Path to the JSON configuration file (required unless `--version`). |
| `--check` | Load and strictly validate the config file, print backend count & listen address, and exit `0` (exits `2` on invalid config). |
| `--version` | Print `mlx-router <version>` and exit `0`. |

## Configuration reference

`mlx-router` rejects unknown configuration keys with their dotted path (for example `unknown config key: display.mirror.foo` or `unknown config key: backends[0].extra`). Every option below shows its default from [`mlx_router/config.py`](mlx_router/config.py):

```json
{
  "listen": "0.0.0.0:11234",
  "title": "mlx-router",
  "api_key_env": "MLX_ROUTER_API_KEY",
  "api_key_file": null,
  "read_timeout_s": 3600,
  "probe_ttl_s": 3,
  "backends": [
    {
      "name": "S1",
      "url": "http://127.0.0.1:11311",
      "box": "studio1",
      "mem_total_gb": 256
    }
  ],
  "sticky": {
    "table_size": 4096,
    "file": null
  },
  "request_log": {
    "path": null,
    "max_mb": 256
  },
  "feed": {
    "size": 1000,
    "prompt_tail_chars": 500
  },
  "sampler": {
    "interval_s": 1,
    "history": 300
  },
  "display": {
    "enabled": false,
    "nodes": ["studio1", "studio2"],
    "layout": "auto",
    "rotate_s": 15,
    "ttl_s": 10,
    "ingest_key_file": null,
    "state_file": null,
    "dim": null,
    "tz": "UTC",
    "mirror": {
      "enabled": false,
      "url": null,
      "key_file": null
    }
  }
}
```

### Key options

- **`listen`**: `"host:port"` or `"[::1]:port"` bind address.
- **`api_key_env` / `api_key_file`**: Router API key lookup order — first non-empty env var named by `api_key_env`, else stripped contents of `api_key_file`, else none. Never logged or exposed in HTTP responses.
- **`backends[]`**: Non-empty list of `{name, url, box, mem_total_gb}`. `box` maps a backend to `?node=BOX` on `/metrics.json` and to fallback metrics for `display.nodes`; `mem_total_gb` enables memory percent calculation when no agent `/ingest` report is active.
- **`sticky`**: In-memory LRU `table_size` and optional `file` for atomic periodic persistence (plus `.meta` token/recency metadata) across restarts.
- **`request_log`**: Optional JSONL `path` (written with `0600` permissions, `.1` rotation at `max_mb`) used to persist finished POST metadata (no full prompt bodies) and seed `/requests.json` on startup.
- **`feed`**: Ring `size` and `prompt_tail_chars` kept in memory for `/requests.json`.
- **`sampler`**: Background polling `interval_s` and per-backend sample `history` length for `/backends.json` and fallback display node metrics.
- **`display`**: See [Display & mirroring](#display--mirroring).

## HTTP API

### Auth model ("feed auth")

Protected inspection and control endpoints use **feed auth**:
- **Loopback clients** (`127.0.0.0/8`, `::1`, `::ffff:127.0.0.0/8`) are always admitted.
- **Non-loopback clients** must present `Authorization: Bearer <router-key>` or `X-Api-Key: <router-key>` (constant-time comparison). If no router key is configured, non-loopback clients are denied (`401`).

> [!WARNING]
> **Same-host reverse proxy caveat:** Feed auth checks the TCP peer address (`client_address[0]`). Running nginx, Caddy, or another reverse proxy on the **same host** makes every proxied request arrive from `127.0.0.1` / `::1`, so `mlx-router` treats every caller as loopback (`X-Forwarded-For` is ignored). See [docs/deploy.md](docs/deploy.md#reverse-proxy-caveats) before putting a reverse proxy in front of `mlx-router`.

### Endpoints

| Method & path | Auth | Description |
|---|---|---|
| `GET /` | open | `302` redirect to `/dashboard`. |
| `GET /health` | open | `200 {"status":"ok"}` when at least one backend answers `/health`, else `503`. |
| `GET /stats.json` | open | Router uptime, sticky key/session counts, 1m/5m/1h windows, 1h series, and per-backend stats (no secrets). |
| `GET /backends.json` | open | Live sampler snapshots (`latest`, `series`, `window_5m`, `sessions`) for all backends (`recent_requests` is never included). |
| `GET /requests.json?limit=N` | feed auth | Active `inflight` requests, `recent` finished requests (with `prompt_tail`), and per-backend `direct` requests. |
| `GET /metrics.json?node=BOX` | open (partial) | Proxies `/metrics.json` from the backend whose `box` is `BOX` (`404` unknown box, `503` unreachable). `recent_requests` is stripped unless caller has feed auth. |
| `GET /dashboard`, `/dashboard/<file>` | open | Serves the static dashboard UI (`index.html`, `app.js`, `style.css`). Path traversal returns `404`. |
| `GET /display/state.json` | open (partial) | Current layout, rotation, node states, and mirror status. `mirror.url` and `mirror.last_error` are included only with feed auth. Returns `404` when `display.enabled` is `false`. |
| `GET /display/frame.png?layout=` | open | 128×64 PNG frame for current or named layout (`400` on unknown layout, `404` when display is off). |
| `GET /display/frame.rgb?layout=` | open | Raw 24,576-byte RGB888 frame (undimmed; `404` when display is off). |
| `POST /display/select` | feed auth or ingest key | Body `{"layout": "auto" \| "rows" \| "cols" \| "quad" \| "spark" \| "focus"}`. Pins or unpins layout (`404` when display is off). |
| `POST /display/mirror` | feed auth | Body `{"enabled": true \| false}`. Enables or disables frame mirroring (`404` when display is off). |
| `POST /layout` | `X-Api-Key` == ingest key | Alias of `/display/select` for pixoticker scripts (requires ingest key even on loopback; `404` when display is off). |
| `POST /ingest` | `X-Api-Key` == ingest key | Accepts pixostat `agent.py` node metrics JSON (requires configured `display.ingest_key_file`; `404` when display is off). |
| `/v1/cache*`, `/v1/internal*` | — | Always `404` (never forwarded to backends). |
| `*` (any other path) | backend | Forwarded to a selected backend with `X-DS41-Request-Id` stamped; responses include `X-DS41-Group`. Supports optional `X-DS41-Pin-Group` (`400` if unknown). |

## Display & mirroring

When `display.enabled` is `true`, `mlx-router` runs a 1 Hz display loop rendering the first four `display.nodes` onto a 128×64 RGB canvas across five layouts:
- `rows`, `cols`, `quad`, `spark`, `focus` (with `auto` rotating every `display.rotate_s` seconds).

Each node uses the most recent fresh `/ingest` report (winning whole over sampler data until `display.ttl_s` expires), falling back to the backend sampler whose `box` matches the node name. Nodes with no matching backend (such as tensor-parallel workers) are supported via `/ingest`.

- **Night dimming (`display.dim` & `display.tz`)**: Optional `"HH:MM-HH:MM@LEVEL[:FLOOR]"` schedule (e.g. `"20:00-07:30@0.25"`, default floor `40`) evaluated in `display.tz`. Dimming applies **only to mirrored frames**, never to `/display/frame.png` or `/display/frame.rgb` in the dashboard.
- **Mirroring (`display.mirror`)**: When enabled, sends an HTTP `POST` of the 24,576-byte RGB888 frame to `<url>/frame?fmt=888` only when the frame changes, with `X-Api-Key` read from `display.mirror.key_file` if set. Redirects are never followed.
- **Persistence (`display.state_file`)**: Atomically persists the pinned layout, mirror toggle, and learned rate peaks across restarts.

## Production deployment

See [docs/deploy.md](docs/deploy.md) for macOS `launchd` service setup, secret file permissions, reverse proxy warnings, running alongside `ds41-router.py`, and pixoticker/ESP32 relay mirroring.
