# Agent Setup Guide

This guide covers three workflows for working with `mlx-router` and agents:

1. **Connecting AI coding agents & LLM SDKs** (Claude Code, OpenAI SDK, Anthropic SDK, `curl`) to get sticky KV prefix-cache hits across multi-turn agent loops.
2. **Running the built-in node telemetry agent (`mlx-router agent`)** on each machine so the dashboard and 128×64 display show live GPU %, CPU %, memory %, GPU temperature, whole-board power (watts), hardware specs (`chip`, `cpu_cores`, `gpu_cores`, `mem_total_gb`), Latch leases, and tensor-parallel worker state.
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
        {"role": "user", "content": "Inspect src/proxy/mod.rs"},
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

## 2. Node Telemetry Agent (`mlx-router agent`)

Without node agents, `mlx-router` renders GPU %, memory usage, and live decode/prefill tok/s from `/metrics.json` and `/props`. Running the built-in **`mlx-router agent`** subcommand on each host (same compiled binary, zero Python or extra repos required) upgrades the dashboard and display with:

- **Live machine telemetry**: whole-machine power (`watts` via AppleSMC `PD0R` on Mac Studio / `PSTR` on MacBook Pro, or `nvidia-smi` on Linux), GPU temperature (AppleSMC `Tg*` sensors with `latch sensors` fallback, or Linux thermal/NVIDIA), CPU busy % (`host_statistics` / `/proc/stat`), GPU utilization %, and Activity-Monitor-matched unified memory %.
- **Automatic hardware specs**: reports `chip`, `cpu_cores`, `gpu_cores`, and `mem_total_gb` on every heartbeat for heterogeneous clusters (M3/M4/M5 Base/Pro/Max/Ultra + Linux).
- **Tensor-parallel (TP) worker mirroring & Latch leases**: detects `mlx-serve worker` processes and optional `latch view --json` leases without double-counting cluster totals.
- **No sudo required**; single native binary with ~2 MB RSS.

### Step 1: Enable display & ingest key on the router

On the host running `mlx-router`, generate a shared ingest key (if you don't already have `~/.pxt_ingest_key`):

```bash
openssl rand -hex 24 > ~/.pxt_ingest_key
chmod 600 ~/.pxt_ingest_key
```

Ensure `router.json` enables the display, lists your node names in panel order (up to 4 shown on the LED display), and points `ingest_key_file` at that file:

```json
"display": {
  "enabled": true,
  "nodes": ["node1", "node2", "node3", "node4"],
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

### Step 2: Copy `mlx-router` and the ingest key to each node

Copy the `mlx-router` binary and the same `~/.pxt_ingest_key` to every host in `display.nodes` (and lock permissions with `chmod 600 ~/.pxt_ingest_key`).

### Step 3: Run and test `mlx-router agent` interactively

`mlx-router agent` flags:
- `--router <base-url>` (alias `--board`) — base URL of `mlx-router` (appends `/ingest` automatically).
- `--name <node>` — optional; defaults to the local short hostname (1–16 chars of `a-z 0-9 . _ -`), matching `display.nodes` / `backends[].box`.
- `--key-file <path>` — optional; path to the ingest key file (falls back to `MLX_ROUTER_INGEST_KEY` env var or `~/.pxt_ingest_key`).
- `--metrics <url|none>` — optional per-node metrics URL on `mlx-router`, e.g. `http://<router>:11234/metrics.json?node=<node>` (pass `none` to skip).
- `--interval <seconds>` — polling interval (default `1.0`).
- `--once` / `--dry-run` — collect one sample and POST once, or print the JSON payload to stdout without POSTing.

> [!TIP]
> **Always use `?node=<box>`** when reading metrics through `mlx-router` (never bare `/metrics.json`). Bare `/metrics.json` forwards to whichever backend is least-loaded, causing rates to flicker between nodes.

Quick local check (prints one full telemetry payload without posting):

```bash
mlx-router agent --dry-run
```

On the router host (`node1`):

```bash
mlx-router agent \
  --router http://127.0.0.1:11234 \
  --name node1 \
  --key-file ~/.pxt_ingest_key \
  --metrics http://127.0.0.1:11234/metrics.json?node=node1
```

On a remote node (`node2`):

```bash
mlx-router agent \
  --router http://<router-ip>:11234 \
  --name node2 \
  --key-file ~/.pxt_ingest_key \
  --metrics http://<router-ip>:11234/metrics.json?node=node2
```

### Step 4: Install as a macOS `LaunchDaemon` (starts at boot without GUI login)

Use a system **LaunchDaemon** (`/Library/LaunchDaemons/local.mlx-router-agent.plist` with `UserName` set to your user) rather than a `LaunchAgent`, so the agent boots and reports even after a headless reboot unlocked over SSH:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>local.mlx-router-agent</string>

  <key>UserName</key>
  <string>YOUR_USER</string>

  <key>ProgramArguments</key>
  <array>
    <string>/Users/YOUR_USER/opt/mlx-router/mlx-router</string>
    <string>agent</string>
    <string>--name</string>
    <string>node1</string>
    <string>--router</string>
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
# 1. Preflight: build the router binary and verify dashboard tests
cargo build --release
python3 -m unittest tests/test_dashboard_static.py -v

# 2. Create state/secret directory and generate keys (skip if keys already exist)
mkdir -p ~/.mlx-router && chmod 700 ~/.mlx-router
[ -f ~/.mlx-router/api_key ] || (openssl rand -hex 24 > ~/.mlx-router/api_key && chmod 600 ~/.mlx-router/api_key)
[ -f ~/.pxt_ingest_key ]     || (openssl rand -hex 24 > ~/.pxt_ingest_key     && chmod 600 ~/.pxt_ingest_key)

# 3. Write config (adapt backends, boxes, listen port, and mirror settings)
cp examples/router.json ~/.mlx-router/router.json
# Edit ~/.mlx-router/router.json as needed, e.g. set "api_key_file": "~/.mlx-router/api_key"

# 4. Strict config validation (must exit 0)
./target/release/mlx-router -c ~/.mlx-router/router.json --check

# 5. Start the router (or install launchd plist from docs/deploy.md)
./target/release/mlx-router -c ~/.mlx-router/router.json &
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
