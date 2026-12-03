# Deploying `mlx-router` in Production

This guide covers running `mlx-router` on macOS (Mac Studio), securing API/ingest/mirror keys, reverse-proxy caveats, migrating alongside `ds41-router.py`, and mirroring to an ESP32 / pixoticker relay.

---

## 1. Key files and permissions

Create a dedicated directory for secrets and state with restrictive permissions:

```bash
mkdir -p ~/.mlx-router
chmod 700 ~/.mlx-router
```

Generate separate random keys for the router API, cluster internal control (`mlx-serve` `/v1/internal/*`), cache transfer (`/v1/cache/*`), pixostat `/ingest`, and the pixoticker relay:

```bash
openssl rand -hex 24 > ~/.mlx-router/api_key
openssl rand -hex 24 > ~/.mlx-router/internal_key
openssl rand -hex 24 > ~/.mlx-router/cache_transfer_key
openssl rand -hex 24 > ~/.pxt_ingest_key
openssl rand -hex 24 > ~/.pxt_relay_key
chmod 600 ~/.mlx-router/api_key ~/.mlx-router/internal_key ~/.mlx-router/cache_transfer_key ~/.pxt_ingest_key ~/.pxt_relay_key
```

Notes:
- Configure `"api_key_file": "~/.mlx-router/api_key"` (or set the `MLX_ROUTER_API_KEY` environment variable when `api_key_env` is used).
- When `"cluster": {"enabled": true}` is active, configure `"cluster": {"internal_key_file": "~/.mlx-router/internal_key"}` for TP1↔TP4 switching (`/v1/internal/*`), and optionally `"cluster": {"cache_transfer_key_file": "~/.mlx-router/cache_transfer_key"}` to attach `Authorization: Bearer <key>` on outgoing `/v1/cache/*` requests (when unset, loopback / existing auth behavior is used; if set, the file must exist and be non-empty on startup).
- `POST /ingest` and `POST /layout` **refuse all requests (`401`)** when `display.ingest_key_file` is unset or unreadable—even from loopback.
- `request_log.path`, `sticky.file`, `display.state_file`, and `layout_dir/switch.n` are written atomically with mode `0600`.
- Validate your config before loading the service:
  ```bash
  ./target/release/mlx-router -c ~/.mlx-router/router.json --check
  ```

---

## 2. macOS `launchd` service (Mac Studio)

Build the single Rust binary (`cargo build --release`) and install it (e.g. `/usr/local/bin/mlx-router`, ~5 MB, ~6 MB RSS). If you only need the standalone v1 Python proxy without cluster switching or TB5 RDMA, you can alternatively point `ProgramArguments` at `/usr/bin/python3 -m mlx_router`.

Create `~/Library/LaunchAgents/com.local.mlx-router.plist`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>com.local.mlx-router</string>

  <key>ProgramArguments</key>
  <array>
    <string>/usr/local/bin/mlx-router</string>
    <string>-c</string>
    <string>/Users/YOUR_USER/.mlx-router/router.json</string>
  </array>

  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>

  <key>StandardOutPath</key>
  <string>/Users/YOUR_USER/.mlx-router/mlx-router.out.log</string>
  <key>StandardErrorPath</key>
  <string>/Users/YOUR_USER/.mlx-router/mlx-router.err.log</string>
</dict>
</plist>
```

Load, check, and stop/restart:

```bash
launchctl load -w ~/Library/LaunchAgents/com.local.mlx-router.plist
launchctl list | grep mlx-router

# Graceful restart (SIGTERM flushes display state_file and sticky.file)
launchctl kickstart -k gui/$(id -u)/com.local.mlx-router
```

### A backend shows `down` but `curl` reaches it

Read the Rust router's own reason (the Python proxy doesn't record one). It is also on the dashboard's backend card, and stderr logs it as `backend_error` when it changes. A passing `/health` probe clears it, and `/stats.json` runs that probe:

```bash
curl -s http://127.0.0.1:11234/stats.json | python3 -c 'import json,sys; [print(n, g["state"], g.get("last_error")) for n, g in json.load(sys.stdin)["groups"].items()]'
```

| `last_error` | Cause |
|---|---|
| `connect: No route to host (os error 65)` | macOS Local Network privacy can refuse a detached router's dials to other boxes. A dial from an SSH session can still work, so test a detached process. |
| `connect: Connection refused (os error 61)` | Nothing listens on that address. |
| `health: HTTP 503` | The backend is up but not ready. |

If detached dials fail with error 65, grant the app under **System Settings > Privacy & Security > Local Network** on the router's Mac, then restart the router. Loopback backends don't need the grant, so a router can serve its own box while every remote backend is down.

---

## 3. Reverse proxy caveats (`X-Forwarded-For` warning)

> [!CAUTION]
> **Do not place a same-host reverse proxy in front of `mlx-router` without proxy-level authentication.**

`mlx-router` implements **feed auth** by checking the raw TCP peer address (`self.client_address[0]`):
- Loopback peers (`127.0.0.0/8`, `::1`, `::ffff:127.0.0.0/8`) are **automatically trusted** without an API key.
- `X-Forwarded-For` and `Forwarded` headers are **never trusted** (to prevent client header spoofing).

If you put nginx, Caddy, Traefik, or Tailscale Serve on the **same host** proxying to `http://127.0.0.1:11234`, every external browser or API client arrives at `mlx-router` from `127.0.0.1`. That means **all external callers gain loopback feed auth**:
- `GET /requests.json` exposes prompt tails and direct-request rows without a key.
- `GET /metrics.json?node=...` includes `recent_requests` without a key.
- `GET /display/state.json` exposes `mirror.url` and `mirror.last_error`.
- `POST /display/select` and `POST /display/mirror` are allowed without a key.
- Forwarded requests without an `Authorization` header inherit `router.api_key` on loopback (`proxy.py`).

### Safe patterns

1. **Direct Tailscale / LAN binding (recommended):** Bind `"listen": "<tailscale-ip>:11234"` (or `"0.0.0.0:11234"` on a firewalled LAN) with `api_key_file` / `api_key_env` set. Remote callers have non-loopback peer IPs and must provide `Authorization: Bearer <key>` or `X-Api-Key: <key>` for feed-auth endpoints.
2. **Enforce auth at the proxy:** If you must terminate TLS in a same-host reverse proxy, require authentication (e.g., proxy basic/bearer auth or mTLS) at the proxy layer before forwarding to `mlx-router`, or block `/requests.json`, `/display/*`, and `/metrics.json` from unauthenticated proxy routes.

---

## 4. Running alongside `ds41-router.py` (shadow / migration mode)

To validate `mlx-router` alongside a live `ds41-router.py` deployment without disrupting existing traffic:

1. Keep `ds41-router.py` on its normal port (`11234`) and bind `mlx-router` on a spare port (e.g., `"listen": "0.0.0.0:11235"`).
2. Point `backends` in `mlx-router`'s config at the same `mlx-serve` URLs:
   ```json
   "backends": [
     {"name": "S1", "url": "http://127.0.0.1:11311", "box": "studio1", "mem_total_gb": 256},
     {"name": "S2", "url": "http://10.254.12.2:11312", "box": "studio2", "mem_total_gb": 256}
   ]
   ```
3. Use a separate `"state_file"` and `"request_log"` path (e.g., `~/.mlx-router/display.json` and `~/.mlx-router/requests.jsonl`) so files do not collide with `ds41-router.py` or standalone `board.py`.
4. Point pixostat `agent.py` on each Studio at `mlx-router` using `--name`, `--board` (base URL; `agent.py` appends `/ingest`), `--key-file`, and `--metrics`:
   ```bash
   /usr/bin/python3 ~/opt/pixoticker/agent.py \
     --name studio1 \
     --board http://127.0.0.1:11235 \
     --key-file ~/.pxt_ingest_key \
     --metrics http://127.0.0.1:11235/metrics.json?node=studio1
   ```
   - On `studio2`, point `--board` at `http://<studio1-ip>:11235` with `--name studio2`, the same `~/.pxt_ingest_key`, and `--metrics http://<studio1-ip>:11235/metrics.json?node=studio2`.
   - See [Agent Setup Guide](agent-setup.md#2-pixostat-node-telemetry-agents-boardagentpy) for the complete `LaunchDaemon` plist and troubleshooting.
   - Compare `/dashboard` (Display tab) and `/display/frame.png` against your existing pixoticker board before retiring `board.py`.

---

## 5. ESP32 / pixoticker relay mirroring

To mirror the live 128×64 display to a pixoticker relay or custom ESP32 HTTP receiver:

```json
"display": {
  "enabled": true,
  "nodes": ["studio1", "studio2"],
  "layout": "auto",
  "rotate_s": 15,
  "ttl_s": 10,
  "ingest_key_file": "~/.pxt_ingest_key",
  "state_file": "~/.mlx-router/display.json",
  "dim": "20:00-07:30@0.25:40",
  "tz": "America/New_York",
  "mirror": {
    "enabled": true,
    "url": "http://192.168.86.251:18100",
    "key_file": "~/.pxt_relay_key"
  }
}
```

### Relay contract

- `mlx-router` issues `POST <mirror.url>/frame?fmt=888` with `Content-Type: application/octet-stream` and a raw **24,576-byte** body (`128 × 64 × 3` RGB888, row-major).
- Frames are sent **only when pixels change** (and immediately after toggling mirroring back on).
- If `mirror.key_file` is configured and non-empty, `X-Api-Key: <key>` is attached.
- HTTP redirects (`3xx`) are **never followed** (`_NoRedirectHandler`), preventing key leakage to unexpected hosts.
- Night dimming (`display.dim`) scales RGB values **only on mirrored frames**; the dashboard gallery (`/display/frame.png`) and `/display/frame.rgb` always return full-brightness frames.

### Troubleshooting

Inspect mirror status from loopback or with feed auth:

```bash
curl -s http://127.0.0.1:11234/display/state.json | python3 -m json.tool
```

Check `mirror.sent`, `mirror.last_ok`, `mirror.last_sent_at`, and `mirror.last_error`:
- `HTTP 401`: `mirror.key_file` does not match the relay's configured key.
- `redirect blocked (3xx)`: The relay URL returned a redirect; point `mirror.url` directly at the relay's base URL.
- `key file unreadable: ...`: Verify file path and `0600` ownership for the `launchd` user.
