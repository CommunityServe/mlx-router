# mlx-router v1 plan

Status: plan for an implementation swarm (agy). Owner: Sam (STRML). Reviewed by a skeptical pass on 2026-11-23; its
findings are folded in below and marked (R).

## 1. Goal and scope

Turn local-llm's `bench/studio-cluster/ds41-router.py` (the sticky router in front of Sam's mlx-serve Studios) into a
general, configurable package in this repo, with:

1. A sticky, OpenAI/Anthropic-compatible proxy for any set of mlx-serve backends, configured by one JSON file.
2. A live web dashboard: traffic, per-backend charts, every request with its prompt tail, direct-to-server requests.
3. The pixoticker board built in: the same five 128x64 layouts the board renders today, previewed live in the dashboard,
   picked there, and optionally mirrored to a pixoticker relay or any ESP32 driver that takes a raw RGB frame over HTTP.

Python >= 3.9, standard library only at runtime (the Studios run Xcode's /usr/bin/python3 3.9.6). No build step, no CDN.

Out of scope for v1 (they stay in local-llm's ds41-router.py): TP1/TP4 SwitchController, Mover and rebalancing, peer
cache fetch/export/import, borrow/drain layout files, ProgressWatchdog, ablation routing, window ports. Do not add a
plugin/hook framework in v1 (R: nothing would call it). A follow-up issue tracks making ds41-router.py import mlx_router
so the proxy, feed and sticky code live once.

## 2. Sources to port (read these; do not reinvent)

| What | From |
|---|---|
| Backend, probe_health, fetch_metrics, sticky key (conversation_key_of, message_chain, chat_cache_variant), least-inflight pick, memory-refusal retry (is_memory_refusal and the refusal re-home), forward/attempt/relay/send_buffered, HOP headers, cut and client_gone handling, UsageTail/extract_usage, RequestLog, RequestFeed, prompt_tail and TailText, feed_allowed, metrics_for_caller, direct_rows, windows/percentiles/series, StickyStore | local-llm main, bench/studio-cluster/ds41-router.py (lines per the 2026-11-23 split: Backend 599, RequestLog/RequestFeed/feed_allowed/metrics_for_caller/direct_rows 2586-2739, UsageTail..parse_request 3736-3878, TailText..prompt_tail 3885-4038, Handler 4058-4698) |
| Their tests (port the cases, keep the behaviour) | local-llm tests/test_router_requests.py, test_router_request_log.py, test_router_stats.py, test_router_refusal.py, test_router_status.py |
| Layouts rows, cols, quad, spark, focus; Node; colours; rate/pct text | pixoticker board/layouts.py (MIT, Sam) |
| 4x6 font | pixoticker tools/font46.py |
| Board state machine (TTL, LIVE/IDLE/STALE/ABSENT, last averages, rotation, pin), Dimmer, dim_image, peaks | pixoticker board/board.py 41-45, 58-174, 322-393; board/peaks.py |
| Agent ingest payload and rate maths | pixoticker board/agent.py (report() 440-446; Rates 322-386) |

## 3. Package layout and ownership

Each work unit (section 7) owns its files; no file has two owners.

```
mlx_router/
  __init__.py            version                                     [U0 scaffold]
  __main__.py, cli.py    python -m mlx_router -c router.json         [U1]
  config.py              load, defaults, validate (unknown key = error) [U1]
  util.py                small shared helpers (loopback, json read)  [U1]
  proxy.py               Handler: routes table, forward/attempt/relay [U2]
  router.py              Backend, Router: pick, sticky, refusals, counters, windows [U2]
  sticky.py              StickyStore                                  [U2]
  feed.py                RequestLog, RequestFeed, prompt_tail, UsageTail [U3]
  auth.py                feed_allowed, metrics_for_caller            [U3]
  direct.py              direct_rows, direct_requests cache          [U3]
  sampler.py             backend /metrics.json sampler + Rates       [U4]
  server.py              wires config -> Router, Sampler, Display, HTTP server [U1]
  dashboard/             index.html, app.js, style.css               [U6]
  display/
    font46.py            copied from pixoticker tools/               [U5]
    canvas.py            pure-Python RGB framebuffer with the layouts.py Canvas API [U5]
    png.py               zlib PNG encoder                             [U5]
    layouts.py           port of pixoticker layouts.py onto canvas.py [U5]
    board.py             Board state, peaks, Dimmer, rotation, pin    [U5]
    sink.py              HTTP frame sink (pixoticker relay)           [U5]
    service.py           DisplayService (section 6)                   [U5]
tests/
  stubs.py               stub mlx-serve backend + stub relay          [U1]
  test_config.py, test_cli.py                                         [U1]
  test_proxy_*.py, test_router_*.py                                   [U2]
  test_feed_*.py, test_auth_*.py, test_direct_*.py                    [U3]
  test_sampler_*.py                                                   [U4]
  test_display_*.py, fixtures/display/*.rgb                           [U5]
  test_dashboard_*.py                                                 [U6]
  test_e2e.py            all routes through a real server process     [U7]
```

## 4. Config (JSON; U1 parses; defaults shown; unknown keys are an error)

```json
{
  "listen": "0.0.0.0:11234",
  "title": "mlx-router",
  "api_key_env": "MLX_ROUTER_API_KEY",
  "api_key_file": null,
  "read_timeout_s": 3600,
  "probe_ttl_s": 3,
  "backends": [{"name": "S1", "url": "http://127.0.0.1:11311", "box": "studio1", "mem_total_gb": 256}],
  "sticky": {"table_size": 4096, "file": null},
  "request_log": {"path": null, "max_mb": 256},
  "feed": {"size": 1000, "prompt_tail_chars": 500},
  "sampler": {"interval_s": 1, "history": 300},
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
    "mirror": {"enabled": false, "url": null, "key_file": null}
  }
}
```
- Router key: the env var named by api_key_env, else api_key_file's contents (stripped), else none.
- backends[].box names the machine; mem_total_gb lets the display show memory percent for a backend-fed node (R).
- display.nodes are box names, in panel order (the layouts show the first four). A node gets data from a pixostat agent
  posting /ingest with that name, else from the backend whose box matches (R: no separate nodes[].backend).
- display.dim uses the board's spec HH:MM-HH:MM@LEVEL[:FLOOR] (board.py:328-349), applied to mirrored frames only; tz
  defaults to UTC, as the board (R).
- display.mirror: one HTTP POST of the raw RGB888 frame to url + "/frame?fmt=888" (the pixoticker relay contract,
  board.py:194-199), X-Api-Key from key_file when set, only when the frame changed, redirects never followed. Any ESP32
  driver that accepts the same POST works (R: no type field, no 565).
- Width and height are fixed at 128x64 (the layouts hard-code them, R).

## 5. HTTP surface (U2 owns the route table in proxy.py; handlers call U3/U4/U5 objects)

"feed auth" = loopback client, or Authorization: Bearer / x-api-key equal to the router key (constant-time). With no key
configured: loopback only. Document that a same-host reverse proxy makes every caller loopback (R).

| Method, path | Auth | Owner of the body |
|---|---|---|
| GET /health | open | U2: {"status":"ok"} or 503 when no backend answers |
| GET /stats.json | open | U2: {title, keys, sessions, start_time, uptime_s, total{inflight, routed, bytes_in, bytes_out, windows, series_1h}, groups{name:{inflight, routed, failed, cut, refused, s2xx, s4xx, s5xx, down, state, last_error (Rust router only), at, box, sessions, bytes_in, bytes_out, windows, series_1h}}} (R: no /router.json; title here, no /config.json) |
| GET /requests.json?limit=N | feed auth | U3: {now, inflight[], recent[], seeded, direct{name:{at, available, note, rows[], via_router, total}}}; rows as ds41-router #327/#331, prompt_tail included |
| GET /backends.json | open | U4: section 5.1 |
| GET /metrics.json?node=BOX | open; recent_requests stripped unless feed auth | U2 + U3: the /metrics.json of the backend whose box is BOX; 404 for an unknown box; 503 when it does not answer (R: keep ?node= so pixostat agents keep working unchanged) |
| GET /dashboard, /dashboard/<file> | open | U2 serves files from mlx_router/dashboard/ (no path traversal; content types for html/js/css); GET / redirects to /dashboard |
| GET /display/state.json | open; mirror url and last_error only with feed auth | U5 (R) |
| GET /display/frame.png?layout= | open | U5, cached per tick and layout (R: no scale; the dashboard scales with CSS) |
| GET /display/frame.rgb?layout= | open | U5: 24,576 bytes |
| POST /display/select {"layout": "auto" or a name} | feed auth, or X-Api-Key == ingest key | U5 |
| POST /display/mirror {"enabled": bool} | feed auth | U5 |
| POST /layout {"layout": ...} | X-Api-Key == ingest key | U5: alias of /display/select, so existing board scripts keep working (R) |
| POST /ingest | X-Api-Key == ingest key; refused when no ingest key | U5: pixostat agent JSON (agent.py:440-446) |
| /display/*, /ingest, /layout when display is off | | 404, never forwarded (R: forwarding would hand the ingest key to a backend) |
| /v1/cache*, /v1/internal* | | 404 (as ds41-router) |
| anything else | | forwarded to a backend (U2) |

The proxy stamps X-DS41-Request-Id on every forwarded request (keep the name: mlx-serve's recent_requests ring keys on
it, STRML/mlx-serve#60).

### 5.1 /backends.json (U4)

```json
{"now": 0.0, "interval_s": 1, "backends": {"S1": {"at": "127.0.0.1:11311", "box": "studio1", "ok": true, "note": "",
  "fetched_at": 0.0,
  "latest": {"decode_tps": null, "prefill_tps": null, "running": 0, "waiting": 0, "prefilling": 0, "memory_gb": 0,
             "gpu_pct": null, "ttft_p50_ms": null, "ttft_p90_ms": null, "cache_hit_rate": null},
  "series": {"t": [], "decode_tps": [], "prefill_tps": [], "running": [], "waiting": [], "memory_gb": [], "gpu_pct": []},
  "window_5m": {"ttft_p50_ms": null, "ttft_p90_ms": null, "cache_hit_rate": null, "requests": 0},
  "sessions": [{"phase": "", "context_tokens": 0, "cached_tokens": 0, "generated_tokens": 0, "client": ""}]}}}
```
- Rates come from the live gauges, as pixostat's agent does (R: the *_total counters move only when a request ends, so
  their deltas read 0 through a long stream): port agent.py Rates (322-386) over gauges.generation_tokens_live and
  gauges.prefill_tokens_live, 8 s window. One Rates implementation; the display reads the same numbers.
- TTFT percentiles and cache hit rate over the last 5 minutes, from deltas of the cumulative histogram buckets and of
  prefix_cache_hits_total / prefix_cache_queries_total. A counter that went down (server restart) resets the window.
- The sampler polls every interval_s in its own thread with a per-fetch timeout of interval_s; a slow backend never
  blocks a request handler (reads return the last snapshot).
- recent_requests is never copied into /backends.json.

## 6. DisplayService contract (U5 implements; U1 constructs; U2 routes)

```python
class DisplayService:
    def __init__(self, cfg: dict, sampler, clock=time.time): ...
        # cfg = config["display"]; sampler.node_metrics(box) -> {"fetched_at", "ok", "gpu_pct", "mem_gb",
        #   "mem_total_gb", "decode_tps", "prefill_tps", "decode_last", "prefill_last", "busy"} or None  [U4 provides]
    def start(self) -> None: ...            # tick thread at 1 s: state, rotation, peaks, render, mirror
    def stop(self) -> None: ...             # also saves the state file
    def layouts(self) -> list: ...          # ["rows", "cols", "quad", "spark", "focus"]
    def state(self, private: bool) -> dict: ...
        # {"layouts", "layout" (the pin or "auto"), "current", "rotate_s", "tick_s", "dim_factor",
        #  "nodes": [{"name","state","source","age","gpu","mem","dec","pre","temp","watts","cpu","tp"}],
        #  "mirror": {"enabled", "sent", "last_sent_at", "last_ok"} + {"url","last_error"} when private}
    def frame_rgb(self, layout=None) -> bytes: ...   # current layout, or a named one (gallery); undimmed
    def frame_png(self, layout=None) -> bytes: ...
    def select(self, layout: str) -> dict: ...       # "auto" or a name; ValueError otherwise
    def set_mirror(self, enabled: bool) -> dict: ...
    def ingest(self, payload: dict) -> None: ...     # ValueError on a bad payload
    def ingest_key(self): ...                        # str or None
```
Node mapping (R):

| Node field | From a fresh agent report (/ingest) | From the backend (sampler) |
|---|---|---|
| gpu | gpu | gauges.gpu_utilization_pct |
| mem (percent) | mem_gb / mem_total_gb | memory_mb/1024 / backends[].mem_total_gb, else None ("--") |
| dec, pre, dec_last, pre_last | the agent's rate fields | sampler Rates |
| temp, watts, cpu | agent fields | None |
| tp | agent | None |
| state | LIVE/IDLE by busy, STALE after ttl_s, as board.py:141-155 | same rules on fetched_at; a failed fetch ages like a silent agent |

A fresh agent report wins whole. A node with no matching backend is agent-only (TP workers).
One state file holds the pin, the mirror flag and the learned peaks (peaks.py 71-87), written atomically.
Rendering is pure Python. Port layouts.py onto a Canvas with the same methods (text, text_right, text_center, big, rect,
hbar, vbar) over a bytearray; the layouts only draw rectangles and points, so pixel parity is exact (R).

## 7. Work units for the swarm

Order: U0 first (main loop, done with this plan). U1-U6 in parallel. U7 last.
Every unit: tests first (red), then code; python -m unittest discover -s tests passes on 3.9 and 3.12; no new runtime
dependency; no file outside its row of section 3; one PR per unit against main, title "<unit>: <what>".

| Unit | Owns | Depends on | Done when |
|---|---|---|---|
| U0 scaffold | README, docs, pyproject, CI, examples | | done: the repo's first commit |
| U1 config + cli + server | config.py, cli.py, __main__.py, util.py, server.py, tests/stubs.py, test_config/test_cli | contracts here | every key in section 4 has a default and a validation test; unknown key fails with its path; python -m mlx_router -c examples/router.json starts against tests/stubs.py backends; stubs.py serves /health, /v1/models, a chat (plain and SSE with usage), /metrics.json with gauges/histograms/recent_requests, and a relay /frame that records bodies |
| U2 proxy + router + sticky | proxy.py, router.py, sticky.py, their tests | U1 stubs (code against the stubs contract; use a local copy until U1 merges) | ported ds41-router cases pass: sticky key, least-inflight, memory-refusal re-home, cut vs client_gone, streaming relay, 502/504, unknown pin 400, route table incl. 404s of section 5, /metrics.json?node= |
| U3 feed + auth + direct | feed.py, auth.py, direct.py, their tests | U1 stubs | ported test_router_requests.py cases 1-15 pass at module level; prompt_tail bounded (20 MB message touches only its tail) |
| U4 sampler | sampler.py, its tests | U1 stubs | Rates match agent.py on a recorded gauge sequence; live-gauge decode rate is nonzero mid-stream; restart resets windows; /backends.json shape of 5.1; node_metrics() of section 6 |
| U5 display | mlx_router/display/**, test_display_*, fixtures | U4's node_metrics contract (fake it in tests) | golden: for 12 fixed Node sets x 5 layouts, frame_rgb equals pixoticker's Pillow render byte for byte (fixtures generated once with ~/.cache/claude/venv Python + Pillow from pixoticker at a pinned commit, script committed as tests/fixtures/display/make_golden.py); rotation, pin, TTL states, peaks persistence, dim only on mirrored frames, mirror only on change, no redirect follow, X-Api-Key sent, ingest key refusal |
| U6 dashboard | mlx_router/dashboard/*, test_dashboard_* | section 5 shapes | tabs Overview, Backends (canvas line charts: decode/prefill tok/s, running/waiting, GPU %, memory; TTFT and hit-rate tiles from window_5m), Requests (router + direct tables, prompt tails expandable and kept open across refresh, key prompt in sessionStorage with tab-memory fallback), Display (gallery: one live tile per layout from /display/frame.png?layout=, click = select; Auto toggle; mirror toggle with sent/last_ok, url/last_error when private); a failed poll shows a banner and never stops other panels; light/dark; static test: every fetched path exists in proxy.ROUTES, no http(s):// URLs to other hosts |
| U7 integration | tests/test_e2e.py, README usage, docs/deploy.md | U1-U6 merged | one server process with display on and two stub backends: every route in section 5 answers as specified; a pixostat-shaped /ingest changes the frame; the mirror stub receives 24,576-byte frames; dashboard loads in a headless browser with no console errors (agent-browser screenshot in the PR) |

## 8. Gates for every PR
- python -m unittest discover -s tests green on 3.9 and 3.12 (CI).
- A review (CodeRabbit or codex-review.sh) passes on HEAD; fix every blocking finding by class.
- No secret in a log line, a URL, /stats.json or /display/state.json without feed auth.

## 9. After v1
- Deploy beside the live router on a spare port on studio1, point the pixostat agents' --board at it, compare frames with
  the board for a day, then retire board.py.
- Issue: make local-llm's ds41-router.py import mlx_router (proxy, feed, sticky), keeping only the cluster parts there.
