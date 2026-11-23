# Agent Setup Guide

This guide covers three workflows for working with `mlx-router` and agents:

1. **Connecting AI coding agents & LLM SDKs** (Claude Code, OpenAI SDK, Anthropic SDK, `curl`) to get sticky KV prefix-cache hits across multi-turn agent loops.
2. **Setting up `pixostat` node telemetry agents (`board/agent.py`)** on each Mac Studio so the 128×64 display shows live GPU, memory, temperature, power (watts), CPU, and tensor-parallel worker state.
3. **Automated / AI-agent setup runbook** — a deterministic, copy-pasteable checklist an agent or operator can run to install, configure, launch, and verify `mlx-router` end-to-end.

---

## 1. Connecting AI Coding Agents & LLM Clients

`mlx-router` transparently forwards both OpenAI-compatible (`/v1/chat/completions`, `/v1/completions`, `/v1/responses`, `/v1/models`) and Anthropic-compatible (`/v1/messages`) requests.

### How sticky routing helps agents
Coding agents resend the same system prompt + growing conversation prefix on every tool turn. `mlx-router` hashes the `system` message(s) and first `user` message (plus tool/schema cache-variant fields) so every turn of an agent session stays pinned to the same `mlx-serve` backend, maximizing KV prefix-cache reuse while spreading parallel agents across backends by least-inflight load.

### OpenAI SDK (Python / TypeScript)

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://127.0.0.1:11234/v1",
    api_key="your-backend-or-router-key",
)

resp = client.chat.completions.create(
    model="default",
    messages=[
        {"role": "system", "content": "You are a concise coding assistant."},
        {"role": "user", "content": "Inspect mlx_router/proxy.py"},
    ],
)
print(resp.choices[0].message.content)
```

### Anthropic SDK / Claude Code

Point `ANTHROPIC_BASE_URL` at the router (no `/v1` suffix for Anthropic SDKs, which append `/v1/messages`):

```bash
export ANTHROPIC_BASE_URL="http://127.0.0.1:11234"
export ANTHROPIC_API_KEY="your-backend-or-router-key"
```

### Pinning an agent to a specific backend
Pass `X-DS41-Pin-Group: <backend-name>` to force a request onto one named backend (useful for A/B benchmarks or isolating a batch job). Unknown group names fail closed with `400`; an unreachable pinned group fails closed with `503` instead of silently spilling onto another Studio:

```bash
curl -s http://127.0.0.1:11234/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "X-DS41-Pin-Group: S2" \
  -d '{"model":"default","messages":[{"role":"user","content":"ping"}]}'
```

### Inspecting agent traffic & prompt tails
- Open **`http://<router>:11234/dashboard`** → **Requests** tab to watch live inflight turns, cached token counts, TTFT/duration, expandable 500-char prompt tails, and any direct-to-server traffic bypassing the router.
- Programmatic query (from loopback, or with `Authorization: Bearer <router-key>` / `X-Api-Key: <router-key>` remotely):

```bash
curl -s -H "X-Api-Key: $(cat ~/.mlx-router/api_key)" \
  "http://<router-host>:11234/requests.json?limit=25" | python3 -m json.tool
```

---

## 2. `pixostat` Node Telemetry Agents (`board/agent.py`)

Without node agents, `mlx-router`'s display renders GPU %, memory %, and live decode/prefill tok/s from its own `/metrics.json` sampler. Adding `pixoticker`'s `board/agent.py` (`pixostat`) on each Mac Studio upgrades the display with:

- **Live machine telemetry**: whole-machine power (`watts` via IOKit/SMC `PD0R`), CPU busy % (`host_statistics`), and GPU temperature (`temp` via `~/.local/bin/latch sensors`, optional).
- **Tensor-parallel (TP) worker mirroring**: TP workers do not run an HTTP server; `agent.py` detects `mlx-serve worker` processes, sets `worker: true` and `follows: studio<N>`, and `mlx-router` mirrors rank 0's token rates onto each worker without double-counting cluster totals.
- **No sudo required** for metrics collection; pure Python 3.9 standard library (runs on stock macOS `/usr/bin/python3`).

### Step 1: Enable display & ingest key on the router

On the host running `mlx-router`, generate a shared ingest key (if you don't already have `~/.pxt_ingest_key`):

```bash
openssl rand -hex 24 > ~/.pxt_ingest_key
chmod 600 ~/.pxt_ingest_key
```

Ensure `router.json` enables the display, lists your Studio box names in panel order (up to 4 shown), and points `ingest_key_file` at that file:

```json
"display": {
  "enabled": true,
  "nodes": ["studio1", "studio2", "studio3", "studio4"],
  "layout": "auto",
  "rotate_s": 15,
  "ttl_s": 10,
  "ingest_key_file": "~/.pxt_ingest_key",
  "state_file": "~/.mlx-router/display.json",
  "dim": "20:00-07:30@0.25",
  "tz": "America/New_York"
}
```

> [!IMPORTANT]
> `POST /ingest` and `POST /layout` require `X-Api-Key` to match `display.ingest_key_file` even from `127.0.0.1`. If `ingest_key_file` is `null` or unreadable, `mlx-router` refuses all ingest/layout requests with `401`.

### Step 2: Copy the agent and ingest key to each Studio

Copy `board/agent.py` from [pixoticker](https://github.com/STRML/pixoticker) and the same `~/.pxt_ingest_key` to every Mac in `display.nodes`:

```bash
# On each Studio (example target: ~/opt/pixoticker/agent.py)
mkdir -p ~/opt/pixoticker ~/.mlx-serve/logs
# Copy agent.py and ~/.pxt_ingest_key, then lock permissions:
chmod 600 ~/.pxt_ingest_key
```

### Step 3: Run and test `agent.py` interactively

`agent.py` accepts four flags:
- `--name <box>` — must match an entry in `display.nodes` (1–16 chars of `a-z 0-9 . _ -`).
- `--board <base-url>` — base URL of `mlx-router` (do **not** append `/ingest`; `agent.py` appends `/ingest` automatically).
- `--key-file <path>` — path to the ingest key file (defaults to `~/.pxt_ingest_key`).
- `--metrics <url>` — per-node metrics URL on `mlx-router`, e.g. `http://<router>:11234/metrics.json?node=<box>`.

> [!TIP]
> **Always use `?node=<box>`** when reading metrics through `mlx-router` (never bare `/metrics.json`). Bare `/metrics.json` forwards to whichever backend is least-loaded, causing rates to flicker between nodes. With `?node=<box>`, `mlx-router` answers `200` for that box's backend, `404` for unknown/worker boxes (which `agent.py` handles silently via `ps`), and strips `recent_requests` automatically for unauthenticated callers.

On `studio1` (same host as `mlx-router`):

```bash
/usr/bin/python3 ~/opt/pixoticker/agent.py \
  --name studio1 \
  --board http://127.0.0.1:11234 \
  --key-file ~/.pxt_ingest_key \
  --metrics http://127.0.0.1:11234/metrics.json?node=studio1
```

On `studio2` (pointing across the LAN / Thunderbolt mesh to `studio1`):

```bash
/usr/bin/python3 ~/opt/pixoticker/agent.py \
  --name studio2 \
  --board http://<studio1-ip>:11234 \
  --key-file ~/.pxt_ingest_key \
  --metrics http://<studio1-ip>:11234/metrics.json?node=studio2
```

### Step 4: Install as a macOS `LaunchDaemon` (starts at boot without GUI login)

Use a system **LaunchDaemon** (`/Library/LaunchDaemons/local.pixostat.plist` with `UserName` set to your user) rather than a `LaunchAgent`, so the agent boots and reports even after a headless reboot unlocked over SSH:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>local.pixostat</string>

  <key>UserName</key>
  <string>YOUR_USER</string>

  <key>ProgramArguments</key>
  <array>
    <string>/usr/bin/python3</string>
    <string>/Users/YOUR_USER/opt/pixoticker/agent.py</string>
    <string>--name</string>
    <string>studio1</string>
    <string>--board</string>
    <string>http://127.0.0.1:11234</string>
    <string>--key-file</string>
    <string>/Users/YOUR_USER/.pxt_ingest_key</string>
    <string>--metrics</string>
    <string>http://127.0.0.1:11234/metrics.json?node=studio1</string>
  </array>

  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>

  <key>StandardOutPath</key>
  <string>/Users/YOUR_USER/.mlx-serve/logs/pixostat.log</string>
  <key>StandardErrorPath</key>
  <string>/Users/YOUR_USER/.mlx-serve/logs/pixostat.log</string>
</dict>
</plist>
```

Load and manage the daemon:

```bash
sudo chown root:wheel /Library/LaunchDaemons/local.pixostat.plist
sudo chmod 644 /Library/LaunchDaemons/local.pixostat.plist
sudo launchctl bootstrap system /Library/LaunchDaemons/local.pixostat.plist

# Restart after config changes
sudo launchctl kickstart -k system/local.pixostat
```

### Step 5: Verify agent ingestion & remote layout control

1. Check `/display/state.json` — each active node should report `"source": "agent"`, `"state": "LIVE"` or `"IDLE"`, and fresh `age` (< 2 s):

```bash
curl -s http://127.0.0.1:11234/display/state.json | python3 -m json.tool
```

2. Test pinning a layout via the pixoticker-compatible `/layout` endpoint:

```bash
curl -s -X POST http://127.0.0.1:11234/layout \
  -H "Content-Type: application/json" \
  -H "X-Api-Key: $(cat ~/.pxt_ingest_key)" \
  -d '{"layout":"quad"}'

# Return to automatic rotation
curl -s -X POST http://127.0.0.1:11234/layout \
  -H "Content-Type: application/json" \
  -H "X-Api-Key: $(cat ~/.pxt_ingest_key)" \
  -d '{"layout":"auto"}'
```

### Agent Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `POST /ingest` returns `401` | Key mismatch or `display.ingest_key_file` unset/unreadable | Confirm `sha256sum ~/.pxt_ingest_key` matches on router and Studio, and `chmod 600` owned by the service user. |
| `POST /ingest` returns `404` | `display.enabled` is `false` | Set `"display": {"enabled": true, ...}` and restart `mlx-router`. |
| Node stays `"source": "sampler"` | Agent `--name` does not match `display.nodes[]` | Match `--name` verbatim to the slot name in `display.nodes`. |
| Node turns `STALE` after 10 s | Agent process stopped or network blocked | Check `~/.mlx-serve/logs/pixostat.log` and test `curl -i http://<router>:11234/health` from that Studio. |
| `temp` is `null` | `~/.local/bin/latch` not installed | Optional; temperature is omitted cleanly without `latch`. |
| `metrics refused: HTTP 503` | Backend `mlx-serve` for that box is down | Check backend `/health`; `agent.py` continues reporting GPU/mem/watts/CPU with `null` token rates. |

---

## 3. Automated / AI-Agent Setup Runbook

If you are an AI agent (or automation script) provisioning `mlx-router` on a host, execute these steps in order and verify every check passes before declaring setup complete:

```bash
# 1. Preflight: verify Python >= 3.9 and repo tests
python3 --version
python3 -m unittest discover -s tests -v

# 2. Create state/secret directory and generate keys (skip if keys already exist)
mkdir -p ~/.mlx-router && chmod 700 ~/.mlx-router
[ -f ~/.mlx-router/api_key ] || (openssl rand -hex 24 > ~/.mlx-router/api_key && chmod 600 ~/.mlx-router/api_key)
[ -f ~/.pxt_ingest_key ]     || (openssl rand -hex 24 > ~/.pxt_ingest_key     && chmod 600 ~/.pxt_ingest_key)

# 3. Write config (adapt backends, boxes, listen port, and mirror settings)
cp examples/router.json ~/.mlx-router/router.json
# Edit ~/.mlx-router/router.json as needed, e.g. set "api_key_file": "~/.mlx-router/api_key"

# 4. Strict config validation (must exit 0)
python3 -m mlx_router -c ~/.mlx-router/router.json --check

# 5. Start the router (or install launchd plist from docs/deploy.md)
python3 -m mlx_router -c ~/.mlx-router/router.json &
ROUTER_PID=$!
sleep 1

# 6. End-to-end smoke checks (all must succeed)
curl -sf http://127.0.0.1:11234/stats.json        | python3 -m json.tool > /dev/null
curl -sf http://127.0.0.1:11234/backends.json     | python3 -m json.tool > /dev/null
curl -sf http://127.0.0.1:11234/requests.json     | python3 -m json.tool > /dev/null
curl -sf http://127.0.0.1:11234/display/state.json | python3 -m json.tool > /dev/null
curl -sf http://127.0.0.1:11234/display/frame.rgb | wc -c | grep -qx ' *24576'

# 7. Verify unauthenticated ingest is rejected (must return 401)
test "$(curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1:11234/ingest -d '{}')" = "401"

# 8. Verify internal/cache paths are blocked (must return 404)
test "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:11234/v1/internal/status)" = "404"
test "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:11234/v1/cache/export)" = "404"
```

Once verified, switch to the `launchd` service in [`docs/deploy.md`](deploy.md) for persistent operation.
