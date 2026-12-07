import os
import re
import shutil
import subprocess
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DASH_DIR = os.path.join(ROOT, "mlx_router", "dashboard")
INDEX_PATH = os.path.join(DASH_DIR, "index.html")
APP_PATH = os.path.join(DASH_DIR, "app.js")
STYLE_PATH = os.path.join(DASH_DIR, "style.css")

CANONICAL_ROUTES = {
    "/",
    "/health",
    "/stats.json",
    "/requests.json",
    "/backends.json",
    "/metrics.json",
    "/dashboard",
    "/display/state.json",
    "/display/frame.png",
    "/display/frame.rgb",
    "/display/select",
    "/display/mirror",
    "/layout",
    "/ingest",
}


def _known_routes():
    try:
        from mlx_router import proxy

        routes = getattr(proxy, "ROUTES", None)
        if isinstance(routes, dict):
            return set(routes.keys())
    except ImportError:
        pass
    return CANONICAL_ROUTES


class TestDashboardStatic(unittest.TestCase):
    def _read_text(self, path):
        with open(path, "r", encoding="utf-8") as f:
            return f.read()

    def test_files_exist_and_valid_utf8(self):
        for path in (INDEX_PATH, APP_PATH, STYLE_PATH):
            self.assertTrue(os.path.isfile(path), f"missing dashboard file: {path}")
            content = self._read_text(path)
            self.assertTrue(len(content.strip()) > 0, f"empty dashboard file: {path}")

    def test_no_external_http_urls(self):
        url_re = re.compile(r"https?://", re.IGNORECASE)
        for name in sorted(os.listdir(DASH_DIR)):
            full = os.path.join(DASH_DIR, name)
            if not os.path.isfile(full):
                continue
            text = self._read_text(full)
            matches = url_re.findall(text)
            self.assertEqual(
                matches,
                [],
                f"external http(s):// URL found in {name}: {matches}",
            )

    def test_all_fetched_and_referenced_paths_in_routes(self):
        routes = _known_routes()
        self.assertTrue(CANONICAL_ROUTES.issubset(routes))
        app_js = self._read_text(APP_PATH)
        index_html = self._read_text(INDEX_PATH)

        # Extract quoted paths starting with '/' that look like endpoints or asset paths.
        # Match string literals ("/..." or '/...' or `/...`) in app.js.
        js_paths = set()
        for m in re.finditer(r"""(["'`])(/[^"'`\s\\]*)\1""", app_js):
            raw = m.group(2)
            base = raw.split("?", 1)[0]
            # Ignore regex/fragment or non-route prefixes like "/" if standalone, or check all
            js_paths.add(base)

        # Also catch template literals with query params like `/display/frame.png?layout=${...}`
        for m in re.finditer(r"`(/[^`\s?$]+)\?", app_js):
            js_paths.add(m.group(1))

        required_endpoints = {
            "/stats.json",
            "/backends.json",
            "/requests.json",
            "/display/state.json",
            "/display/frame.png",
            "/display/select",
            "/display/mirror",
        }
        self.assertTrue(
            required_endpoints.issubset(js_paths),
            f"missing required endpoints in app.js: {required_endpoints - js_paths}",
        )

        for path in sorted(js_paths):
            if path == "/dashboard/":
                continue
            self.assertIn(
                path,
                routes,
                f"app.js references path {path!r} which is not in proxy.ROUTES",
            )

        # Check index.html href/src attributes
        for m in re.finditer(r"""\b(?:href|src)\s*=\s*(["'])([^"']+)\1""", index_html):
            ref = m.group(2)
            if ref.startswith("data:") or ref.startswith("#"):
                continue
            base = ref.split("?", 1)[0]
            if base.startswith("/dashboard/"):
                rel = base[len("/dashboard/"):]
                self.assertTrue(
                    os.path.isfile(os.path.join(DASH_DIR, rel)),
                    f"index.html references missing dashboard asset: {ref}",
                )
            else:
                self.assertIn(
                    base,
                    routes,
                    f"index.html references path {base!r} not in proxy.ROUTES",
                )

    def test_four_tabs_present(self):
        index_html = self._read_text(INDEX_PATH)
        for tab in ("Overview", "Backends", "Requests", "Display"):
            self.assertIn(tab, index_html, f"missing tab {tab!r} in index.html")

    def test_backends_charts_tiles_and_sessions(self):
        app_js = self._read_text(APP_PATH)
        index_html = self._read_text(INDEX_PATH)
        combined = index_html + "\n" + app_js
        self.assertIn("canvas", combined.lower())
        for field in (
            "decode_tps",
            "prefill_tps",
            "running",
            "waiting",
            "gpu_pct",
            "memory_gb",
            "window_5m",
            "ttft_p50_ms",
            "ttft_p90_ms",
            "cache_hit_rate",
            "sessions",
        ):
            self.assertIn(field, app_js, f"missing Backends field {field!r} in app.js")

    def test_requests_feed_tail_state_and_session_storage_fallback(self):
        app_js = self._read_text(APP_PATH)
        self.assertIn("/requests.json?limit=200", app_js)
        self.assertIn("inflight", app_js)
        self.assertIn("recent", app_js)
        self.assertIn("direct", app_js)
        self.assertIn("prompt_tail", app_js)
        self.assertIn("sessionStorage", app_js)
        # Must wrap sessionStorage access in try/catch for SecurityError fallback
        self.assertRegex(app_js, re.compile(r"try\s*\{[^}]*sessionStorage", re.DOTALL))

    def test_display_gallery_controls_and_pixelated_css(self):
        app_js = self._read_text(APP_PATH)
        style_css = self._read_text(STYLE_PATH)
        self.assertRegex(style_css, re.compile(r"image-rendering\s*:\s*pixelated", re.IGNORECASE))
        for layout in ("rows", "cols", "quad", "spark", "focus", "auto"):
            self.assertIn(layout, app_js, f"missing display layout {layout!r} in app.js")
        for field in ("/display/state.json", "/display/frame.png", "/display/select", "/display/mirror", "sent", "last_ok", "last_error", "nodes"):
            self.assertIn(field, app_js, f"missing display contract field {field!r} in app.js")

    def test_theme_support(self):
        style_css = self._read_text(STYLE_PATH)
        app_js = self._read_text(APP_PATH)
        index_html = self._read_text(INDEX_PATH)
        self.assertIn("prefers-color-scheme", style_css)
        self.assertIn("theme", (index_html + app_js).lower())

    def test_safe_dom_rendering_no_raw_innerhtml(self):
        app_js = self._read_text(APP_PATH)
        for dangerous in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write"):
            self.assertNotIn(
                dangerous,
                app_js,
                f"unsafe DOM API {dangerous!r} used in app.js; use textContent/createElement",
            )

    def test_js_syntax_with_node_if_available(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("node not installed")
        proc = subprocess.run(
            [node, "--check", APP_PATH],
            capture_output=True,
            text=True,
        )
        self.assertEqual(proc.returncode, 0, f"node --check failed:\n{proc.stderr}")

    def test_js_runtime_behavior_with_node_if_available(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("node not installed")
        script = r"""
const assert = require("assert");
const fs = require("fs");
const vm = require("vm");

const appCode = fs.readFileSync(process.argv[1], "utf8");
const html = fs.readFileSync(process.argv[2], "utf8");

class FakeClassList {
  constructor(el) { this.el = el; this.set = new Set(); }
  add(...cs) { cs.forEach(c => this.set.add(c)); }
  remove(...cs) { cs.forEach(c => this.set.delete(c)); }
  toggle(c, force) {
    if (force === undefined) force = !this.set.has(c);
    if (force) this.set.add(c); else this.set.delete(c);
    return force;
  }
  contains(c) { return this.set.has(c); }
}

class FakeElement {
  constructor(tag) {
    this.tagName = tag.toUpperCase();
    this.attrs = {};
    this.dataset = {};
    this.children = [];
    this.parentNode = null;
    this.classList = new FakeClassList(this);
    this.listeners = {};
    this._text = "";
    this.hidden = false;
    this.open = false;
    this.scrollTop = 0;
    this.clientWidth = 360;
    this.clientHeight = 96;
    this.value = "";
  }
  set className(v) {
    this.attrs.class = v;
    this.classList.set = new Set(String(v).split(/\s+/).filter(Boolean));
  }
  get className() { return Array.from(this.classList.set).join(" "); }
  set id(v) { this.attrs.id = v; }
  get id() { return this.attrs.id || ""; }
  set src(v) { this.attrs.src = v; }
  get src() { return this.attrs.src || ""; }
  set textContent(v) { this._text = String(v == null ? "" : v); this.children = []; }
  get textContent() {
    if (this.children.length) return this.children.map(c => c.textContent).join("");
    return this._text;
  }
  setAttribute(k, v) {
    this.attrs[k] = String(v);
    if (k === "class") this.className = v;
    if (k.startsWith("data-")) {
      const camel = k.slice(5).replace(/-([a-z])/g, (_, c) => c.toUpperCase());
      this.dataset[camel] = String(v);
    }
  }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  removeAttribute(k) {
    delete this.attrs[k];
    if (k.startsWith("data-")) {
      const camel = k.slice(5).replace(/-([a-z])/g, (_, c) => c.toUpperCase());
      delete this.dataset[camel];
    }
  }
  appendChild(c) {
    if (c.parentNode && c.parentNode.children) {
      const idx = c.parentNode.children.indexOf(c);
      if (idx !== -1) c.parentNode.children.splice(idx, 1);
    }
    c.parentNode = this;
    this.children.push(c);
    return c;
  }
  insertBefore(c, ref) {
    if (c.parentNode && c.parentNode.children) {
      const prevIdx = c.parentNode.children.indexOf(c);
      if (prevIdx !== -1) c.parentNode.children.splice(prevIdx, 1);
    }
    c.parentNode = this;
    if (!ref) {
      this.children.push(c);
      return c;
    }
    const idx = this.children.indexOf(ref);
    if (idx === -1) this.children.push(c);
    else this.children.splice(idx, 0, c);
    return c;
  }
  removeChild(c) {
    const idx = this.children.indexOf(c);
    if (idx !== -1) this.children.splice(idx, 1);
    c.parentNode = null;
    return c;
  }
  replaceChildren(...nodes) {
    this.children = [];
    for (const n of nodes) this.appendChild(n);
  }
  addEventListener(ev, fn) {
    (this.listeners[ev] = this.listeners[ev] || []).push(fn);
  }
  async trigger(ev, extra) {
    for (const fn of this.listeners[ev] || []) {
      await fn(Object.assign({ target: this, preventDefault() {} }, extra || {}));
    }
  }
  closest(sel) {
    let cur = this;
    while (cur) {
      if (cur._matches(sel)) return cur;
      cur = cur.parentNode;
    }
    return null;
  }
  _matches(sel) {
    if (sel === ".gallery-tile[data-layout]") {
      return this.classList.contains("gallery-tile") && "layout" in this.dataset;
    }
    const m = sel.match(/^([a-z]+)?(?:\.([a-z0-9_-]+))?(?:\[([^\]]+)\])?$/i);
    if (!m) return false;
    if (m[1] && this.tagName !== m[1].toUpperCase()) return false;
    if (m[2] && !this.classList.contains(m[2])) return false;
    if (m[3]) {
      const [attr, val] = m[3].split("=");
      const cleanVal = val ? val.replace(/^["']|["']$/g, "") : null;
      if (attr.startsWith("data-")) {
        const camel = attr.slice(5).replace(/-([a-z])/g, (_, c) => c.toUpperCase());
        if (!(camel in this.dataset)) return false;
        if (cleanVal !== null && this.dataset[camel] !== cleanVal) return false;
      }
    }
    return true;
  }
  querySelectorAll(sel) {
    const out = [];
    const walk = (n) => {
      for (const c of n.children || []) {
        if (c._matches && c._matches(sel)) out.push(c);
        walk(c);
      }
    };
    walk(this);
    return out;
  }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
  getContext() {
    const el = this;
    if (!el._drawStats) el._drawStats = { lineTo: 0, stroke: 0 };
    return {
      setTransform() {}, clearRect() {}, beginPath() {}, moveTo() {},
      lineTo() { el._drawStats.lineTo += 1; },
      stroke() { el._drawStats.stroke += 1; },
      fillRect() {}, fillText() {}, arc() {},
    };
  }
  focus() {}
}

// Parse all elements with id/class/data-tab from index.html minimally
const rootEl = new FakeElement("html");
const bodyEl = new FakeElement("body");
rootEl.appendChild(bodyEl);
const byId = new Map();
function buildStubTree() {
  const tagRe = /<(section|div|nav|header|main|button|form|input|label|span|h1|h2|p|table|canvas)\b([^>]*)>/gi;
  let m;
  while ((m = tagRe.exec(html)) !== null) {
    const el = new FakeElement(m[1]);
    const attrs = m[2];
    let am;
    const attrRe = /([a-z0-9-]+)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'))?/gi;
    while ((am = attrRe.exec(attrs)) !== null) {
      const k = am[1];
      const v = am[2] !== undefined ? am[2] : (am[3] !== undefined ? am[3] : true);
      if (k === "hidden" && v === true) el.hidden = true;
      else if (v !== true) el.setAttribute(k, v);
    }
    if (el.id) byId.set(el.id, el);
    bodyEl.appendChild(el);
  }
}
buildStubTree();

let reqCall = 0;
let displayEnabled = false;
let displayLayout = "auto";
let displaySeenAt = 1000.0;
let displayS2SeenAt = null;
let displayExtraSeenAt = null;
let backendsOk = true;
let backendS2Enabled = false;
let backendS2Ok = true;
let backendS2FetchedAt = 999.5;
let backendsHttpFail = false;
let mirrorEnabled = false;
let clusterPayload = null;
let posted = [];
const fetchCalls = [];

async function fakeFetch(url, opts) {
  fetchCalls.push({ url, opts: opts || {} });
  if (url === "/stats.json") {
    return {
      ok: true, status: 200,
      async json() {
        const base = {
          title: "Studio Router Test",
          keys: 3, sessions: 2, uptime_s: 125,
          total: {
            inflight: 1, routed: 42, bytes_in: 1024, bytes_out: 4096,
            windows: {
              "1m": { requests: 5, errors: 0, error_rate: 0, ttfb_ms: { p50: 12, p90: 24, p99: 30 }, duration_ms: { p50: 100, p90: 200 }, bytes_in: 500, bytes_out: 1000 },
              "5m": { requests: 20, errors: 1, error_rate: 0.05, ttfb_ms: { p50: 14, p90: 28, p99: 35 }, duration_ms: { p50: 110, p90: 210 }, bytes_in: 800, bytes_out: 2000 },
              "1h": { requests: 42, errors: 1, error_rate: 0.0238, ttfb_ms: { p50: 15, p90: 30, p99: 40 }, duration_ms: { p50: 120, p90: 240 }, bytes_in: 1024, bytes_out: 4096 },
            },
            series_1h: { requests: new Array(60).fill(1), errors: new Array(60).fill(0) },
          },
          groups: {
            S1: {
              at: "127.0.0.1:11311", box: "studio1", state: "serving", inflight: 1, routed: 42,
              failed: 0, cut: 0, refused: 0, s2xx: 41, s4xx: 1, s5xx: 0, sessions: 2,
              bytes_in: 1024, bytes_out: 4096,
              windows: { "1m": { requests: 5, errors: 0, error_rate: 0, ttfb_ms: { p50: 12, p90: 24 } }, "5m": { requests: 20 }, "1h": { requests: 42, errors: 1 } },
              series_1h: { requests: new Array(60).fill(1), errors: new Array(60).fill(0) },
            },
          },
        };
        if (clusterPayload !== null) {
          base.cluster = clusterPayload;
        }
        return base;
      },
    };
  }
  if (url === "/backends.json") {
    if (backendsHttpFail) return { ok: false, status: 503 };
    return {
      ok: true, status: 200,
      async json() {
        return {
          now: 1000.0, interval_s: 1,
          backends: Object.assign({
            S1: {
              at: "127.0.0.1:11311", box: "studio1", ok: backendsOk, note: backendsOk ? "" : "http 401", fetched_at: 999.5,
              latest: { decode_tps: 44.2, prefill_tps: 310.5, running: 1, waiting: 0, prefilling: 0, memory_gb: 64.5, gpu_pct: 78.0 },
              series: { t: [998, 999, 1000], decode_tps: [40, 42, 44.2], prefill_tps: [300, 305, 310.5], running: [1, 1, 1], waiting: [0, 0, 0], memory_gb: [64, 64.2, 64.5], gpu_pct: [70, 75, 78] },
              window_5m: { ttft_p50_ms: 42.0, ttft_p90_ms: 88.0, cache_hit_rate: 0.75, requests: 12 },
              sessions: [{ phase: "decode", context_tokens: 2048, cached_tokens: 1500, generated_tokens: 120, client: "127.0.0.1" }],
            },
          }, backendS2Enabled ? {
            S2: {
              at: "127.0.0.1:11312", box: "studio2", ok: backendS2Ok, note: backendS2Ok ? "" : "http 503", fetched_at: backendS2FetchedAt,
              latest: { decode_tps: 20.0, prefill_tps: 100.0, running: 1, waiting: 0, prefilling: 0, memory_gb: 32.0, gpu_pct: 40.0 },
              series: { t: [998, 999, 1000], decode_tps: [20, 20, 20], prefill_tps: [100, 100, 100], running: [1, 1, 1], waiting: [0, 0, 0], memory_gb: [32, 32, 32], gpu_pct: [40, 40, 40] },
              window_5m: { ttft_p50_ms: 30.0, ttft_p90_ms: 60.0, cache_hit_rate: 0.5, requests: 6 },
              sessions: [],
            },
          } : {}),
        };
      },
    };
  }
  if (url === "/requests.json?limit=200") {
    reqCall += 1;
    if (reqCall === 1) {
      return { ok: false, status: 401, async json() { return { error: "auth" }; } };
    }
    return {
      ok: true, status: 200,
      async json() {
        return {
          now: 1000.0, seeded: 1,
          inflight: [{ id: "live-1", ts_start: 999, age_s: 1.0, method: "POST", path: "/v1/chat/completions", group: "S1", client: "127.0.0.1", ua: "<img src=x onerror=alert(1)>", key: "abc", prompt_tail: "<script>alert(1)</script> hello" }],
          recent: [{ id: "done-1", ts_start: 990, status: 200, error: false, method: "POST", path: "/v1/chat/completions", group: "S1", ttfb_ms: 15, dur_ms: 120, prompt_tokens: 10, cached_tokens: 4, completion_tokens: 8, client: "127.0.0.1", ua: "curl", key: "abc", prompt_tail: "tail text 1" }],
          direct: {
            S1: {
              at: "127.0.0.1:11311", available: true, note: "", via_router: 1, total: 2,
              rows: [{ id: "d1", ts_end: 995, path: "/v1/chat/completions", stream: true, outcome: "success", prompt_tokens: 5, cached_tokens: 0, generation_tokens: 3, ttft_ms: 10, dur_ms: 50, client: "10.0.0.2", peer: "p1", prompt_tail: "direct tail" }],
            },
          },
        };
      },
    };
  }
  if (url === "/display/state.json") {
    if (!displayEnabled) return { ok: false, status: 404 };
    return {
      ok: true, status: 200,
      async json() {
        return {
          layouts: ["rows", "cols", "quad", "spark", "focus"],
          layout: displayLayout, current: displayLayout === "auto" ? "quad" : displayLayout, rotate_s: 15, tick_s: 1, dim_factor: 1.0,
          nodes: [
            { name: "studio1", state: "LIVE", source: "sampler", age: 0.4, seen_at: displaySeenAt, rates_seen_at: displaySeenAt, gpu: 78, mem: 50, dec: 44.2, pre: 310.5, temp: null, watts: null, cpu: null, tp: null },
          ].concat(displayS2SeenAt != null ? [
            { name: "studio2", state: "LIVE", source: "sampler", age: 0.4, seen_at: displayS2SeenAt, rates_seen_at: displayS2SeenAt, gpu: 42, mem: 30, dec: 22.0, pre: 110.0, temp: null, watts: null, cpu: null, tp: null },
          ] : []).concat(displayExtraSeenAt != null ? [
            { name: "studio99", state: "LIVE", source: "agent", age: 0.2, seen_at: displayExtraSeenAt, rates_seen_at: displayExtraSeenAt, gpu: 11, mem: 20, dec: 5.0, pre: 10.0, temp: 55, watts: 90, cpu: 12, tp: null },
          ] : []),
          mirror: { enabled: mirrorEnabled, sent: mirrorEnabled ? 3 : 2, last_sent_at: 999, last_ok: true, url: "http://relay.local", last_error: null },
        };
      },
    };
  }
  if (url === "/display/select") {
    posted.push({ url, body: JSON.parse(opts.body) });
    displayLayout = JSON.parse(opts.body).layout;
    return {
      ok: true, status: 200,
      async json() {
        return { ok: true, layout: displayLayout, current: displayLayout === "auto" ? "quad" : displayLayout };
      },
    };
  }
  if (url === "/display/mirror") {
    posted.push({ url, body: JSON.parse(opts.body) });
    mirrorEnabled = JSON.parse(opts.body).enabled;
    return {
      ok: true, status: 200,
      async json() {
        return { ok: true, enabled: mirrorEnabled };
      },
    };
  }
  throw new Error("unexpected fetch: " + url);
}

let intervalCb = null;
const sandbox = {
  window: {
    location: { hash: "" },
    get sessionStorage() { throw new Error("SecurityError: storage denied"); },
    addEventListener() {},
  },
  document: {
    title: "",
    documentElement: rootEl,
    body: bodyEl,
    getElementById(id) { return byId.get(id) || null; },
    querySelectorAll(sel) { return bodyEl.querySelectorAll(sel); },
    querySelector(sel) { return bodyEl.querySelector(sel); },
    createElement(tag) { return new FakeElement(tag); },
    createTextNode(t) { return { textContent: String(t) }; },
  },
  history: { replaceState() {} },
  getComputedStyle() { return { getPropertyValue() { return "#2563eb"; } }; },
  requestAnimationFrame(cb) { cb(); },
  AbortController: class { abort() {} },
  fetch: fakeFetch,
  setTimeout, clearTimeout,
  setInterval(cb) { intervalCb = cb; return 1; },
  Date, Math, Number, String, Array, Object, Map, Set, JSON, Error,
  encodeURIComponent,
};
sandbox.window.document = sandbox.document;

(async () => {
  vm.runInNewContext(appCode, sandbox);
  await new Promise(r => setTimeout(r, 30));

  // Overview updated title and KPIs; cluster card hidden when stats.cluster omitted
  assert.strictEqual(sandbox.document.title, "Studio Router Test");
  assert.strictEqual(byId.get("router-title").textContent, "Studio Router Test");
  const clusterCard = byId.get("overview-cluster-card");
  assert(clusterCard, "expected overview-cluster-card element");
  assert.strictEqual(clusterCard.hidden, true, "cluster card must be hidden when stats.cluster omitted");

  // 401 prompted API key without crashing despite SecurityError on sessionStorage
  assert.strictEqual(byId.get("req-key-prompt-btn").hidden, false);
  const bannerKeyBtns = byId.get("banners").querySelectorAll("button.banner-action");
  assert(bannerKeyBtns.length >= 1, "expected Add API key button in 401 banner");
  const ovKeyBtns = byId.get("overview-req-stream").querySelectorAll("button.banner-action");
  assert(ovKeyBtns.length >= 1, "expected Add API key button in overview 401 empty state");
  await ovKeyBtns[0].trigger("click");
  assert.strictEqual(byId.get("key-drawer").hidden, false, "clicking Add API key must open drawer");

  // Save API key via form -> triggers pollRequests
  byId.get("key-input").value = "secret-token";
  await byId.get("key-form").trigger("submit");
  await new Promise(r => setTimeout(r, 20));
  assert.strictEqual(byId.get("req-key-prompt-btn").hidden, true);

  // Verify prompt_tail details open state is preserved across refreshes (Requests + Overview)
  const tailDetails = byId.get("req-router-table").querySelectorAll("details[data-tail]");
  assert(tailDetails.length >= 2, "expected prompt_tail details");
  tailDetails[0].open = true;
  const ovDetails = byId.get("overview-req-stream").querySelectorAll("details[data-tail]");
  assert(ovDetails.length >= 1, "expected overview prompt_tail details");
  ovDetails[0].open = true;
  await ovDetails[0].trigger("toggle");
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const reopened = byId.get("req-router-table").querySelectorAll("details[data-tail]");
  assert.strictEqual(reopened[0].open, true, "open tail state must persist across refresh");
  const ovReopened = byId.get("overview-req-stream").querySelectorAll("details[data-tail]");
  assert.strictEqual(ovReopened[0], ovDetails[0], "overview prompt_tail DOM node must be reused across refresh");
  assert.strictEqual(ovReopened[0].open, true, "open overview tail state must persist across refresh");

  // Verify Display disabled on 404
  assert.strictEqual(byId.get("display-disabled").hidden, false);
  assert.strictEqual(byId.get("display-active").hidden, true);

  // Enable display and poll again
  displayEnabled = true;
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  assert.strictEqual(byId.get("display-disabled").hidden, true);
  assert.strictEqual(byId.get("display-active").hidden, false);
  const tiles = byId.get("display-gallery").querySelectorAll(".gallery-tile[data-layout]");
  assert.strictEqual(tiles.length, 5);
  assert(tiles[0].querySelector("img.pixel-frame").src.includes("/display/frame.png?layout=rows"));

  // Click a tile -> POST /display/select and re-polls /display/state.json preserving nodes
  await byId.get("display-gallery").trigger("click", { target: tiles[1] });
  await new Promise(r => setTimeout(r, 15));
  assert.deepStrictEqual(posted[0], { url: "/display/select", body: { layout: "cols" } });
  assert(byId.get("display-nodes-table").children.length > 0, "nodes table preserved after select");

  // Click Auto -> POST /display/select {"layout": "auto"}
  await byId.get("display-auto-btn").trigger("click");
  await new Promise(r => setTimeout(r, 15));
  assert.deepStrictEqual(posted[1], { url: "/display/select", body: { layout: "auto" } });

  // Click Mirror twice -> POST /display/mirror true then false (proves full state re-fetched)
  await byId.get("display-mirror-btn").trigger("click");
  await new Promise(r => setTimeout(r, 15));
  assert.deepStrictEqual(posted[2], { url: "/display/mirror", body: { enabled: true } });
  assert.strictEqual(byId.get("display-mirror-btn").dataset.enabled, "1");
  await byId.get("display-mirror-btn").trigger("click");
  await new Promise(r => setTimeout(r, 15));
  assert.deepStrictEqual(posted[3], { url: "/display/mirror", body: { enabled: false } });
  assert.strictEqual(byId.get("display-mirror-btn").dataset.enabled, "0");

  // Toggle theme
  await byId.get("theme-toggle").trigger("click");
  assert.strictEqual(rootEl.getAttribute("data-theme"), "light");

  // Cluster card stays hidden when cluster.enabled is false
  clusterPayload = { enabled: false, mode: "tp1", N: 1 };
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  assert.strictEqual(clusterCard.hidden, true, "cluster card must be hidden when cluster.enabled is false");

  // Cluster card renders TP4, RDMA transfers, Mover/Watchdog, layout, and escapes XSS safely
  clusterPayload = {
    enabled: true,
    mode: "tp4",
    N: 4,
    state: "tp4",
    leader: "S1",
    up_blocker: "<script>alert(1)</script> blocked",
    transport: "auto",
    rdma_links: 6,
    switcher: {
      mode: "tp4",
      N: 4,
      state: "tp4",
      leader: "S1",
      switches_up: 3,
      switches_down: 1,
      aborts: 0,
      on: true,
      boxes: { studio1: { mode: "tp4", state: "idle" } },
    },
    admission: {
      holding: true,
      down_draining: false,
      waiters: 3,
      recovery_waiters: 1,
    },
    peer_fetch: {
      transport: "auto",
      rdma_links: 6,
      total: 10,
      imported: 9,
      rdma: 7,
      relay: 2,
      fallback: 1,
      failed: 1,
      refused: 0,
      bytes_total: 8589934592,
      active: 1,
      gb_per_s: 7.85,
      last: {
        src: "S1",
        dst: "S2",
        transport: "rdma",
        bytes: 1073741824,
        gb_per_s: 8.1,
        stage_ms: { offer: 4, transfer: 120, attach: 3, total: 127 },
        outcome: "imported",
      },
    },
    mover: {
      enabled: true,
      queued: 2,
      moved: 5,
      parked: 1,
      evacuations: 1,
      failed: { import_no_room: 1 },
      dropped: 0,
    },
    watchdog: {
      enabled: true,
      stalls: 1,
      restarts: 2,
    },
    layout: {
      S1: { borrowed: false, drained: false },
      S2: { borrowed: true, drained: false },
      S3: { borrowed: false, drained: true },
    },
  };
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  assert.strictEqual(clusterCard.hidden, false, "cluster card must be visible when cluster.enabled is true");
  const clBody = byId.get("overview-cluster-body");
  const clBadges = byId.get("overview-cluster-badges");
  const clFoot = byId.get("overview-cluster-foot");
  const clMeta = byId.get("overview-cluster-meta");
  const clText = clBody.textContent + " " + clBadges.textContent + " " + clFoot.textContent + " " + clMeta.textContent;
  assert(clText.includes("TP4"), "expected TP4 mode in cluster card");
  assert(clText.includes("N=4"), "expected N=4 in cluster card");
  assert(clText.includes("up 3"), "expected switches_up in cluster card");
  assert(clText.includes("Admission Queue"), "expected Admission Queue label in cluster card");
  assert(clText.includes("holding yes"), "expected admission holding state");
  assert(clText.includes("3 waiters"), "expected admission waiters count");
  assert(clText.includes("1 recovery"), "expected admission recovery_waiters count");
  assert(clText.includes("rdma 7"), "expected RDMA transfer count");
  assert(clText.includes("relay 2"), "expected relay transfer count");
  assert(clText.includes("7.85 GB/s"), "expected RDMA throughput");
  assert(clText.includes("8.10 GB/s"), "expected last transfer gb_per_s");
  assert(clText.includes("127ms"), "expected last transfer stage_ms total");
  assert(clText.includes("off 4ms/xfer 120ms/att 3ms"), "expected last transfer stage_ms breakdown");
  assert(clText.includes("S1→S2"), "expected last transfer src->dst");
  assert(clText.includes("1.0 GB"), "expected last transfer bytes");
  assert(clText.includes("imported"), "expected last transfer outcome");
  assert(clText.includes("6 RDMA links"), "expected RDMA link count");
  assert(clText.includes("1 active"), "expected active transfer / mover count");
  assert(clText.includes("5 moved"), "expected mover moved count");
  assert(clText.includes("1 stalled"), "expected watchdog stalled count");
  assert(clText.includes("2 restarted"), "expected watchdog restarted count");
  assert(clText.includes("S2"), "expected borrowed box S2");
  assert(clText.includes("S3"), "expected draining box S3");
  assert(clText.includes("<script>alert(1)</script>"), "expected literal escaped blocker text");
  assert.strictEqual(clBody.querySelectorAll("script").length, 0, "must not create script elements");
  assert.strictEqual(clFoot.hidden, false, "cluster footer should be visible when boxes present");

  // Admission queue non-holding state renders cleanly
  clusterPayload.admission = { holding: false, down_draining: false, waiters: 0, recovery_waiters: 0 };
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const clTextNoHold = clBody.textContent;
  assert(clTextNoHold.includes("holding no"), "expected holding no when admission.holding is false");
  assert(clTextNoHold.includes("0 waiters"), "expected 0 waiters");
  assert(clTextNoHold.includes("0 recovery"), "expected 0 recovery");

  // Minimal cluster payload with missing sub-objects (including missing admission) must not throw
  clusterPayload = { enabled: true };
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  assert.strictEqual(clusterCard.hidden, false, "minimal enabled cluster must render without throwing");
  assert(clBody.textContent.includes("Admission Queue"), "expected Admission Queue row on minimal cluster");
  assert.strictEqual(clFoot.hidden, true, "cluster footer should hide when no boxes present");

  // Reset clusterPayload null and verify hidden again
  clusterPayload = null;
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  assert.strictEqual(clusterCard.hidden, true, "cluster card must hide again when stats.cluster omitted");

  // Sampler failure (b.ok === false) on healthy router backend must show 'metrics off' without DOWN or anomaly pill
  backendsOk = false;
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  assert.strictEqual(byId.get("header-anomaly").hidden, true, "sampler failure must not trigger header-anomaly");
  const ovNodesText = byId.get("overview-nodes").textContent;
  assert(ovNodesText.includes("metrics off"), "expected metrics off badge on sampler failure");
  assert(!ovNodesText.includes("DOWN"), "healthy backend with sampler error must not show DOWN");

  // Backend poll failure while display polls receive steady values with advancing seen_at must record new history points
  // and render live display rates instead of stale backend rates, without duplicating at identical seen_at.
  backendsHttpFail = true;
  displaySeenAt = 1003.0;
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const sparkLines1 = byId.get("overview-cluster-kpis").querySelectorAll("canvas.ckpi-spark").map(c => (c._drawStats ? c._drawStats.lineTo : 0));
  displaySeenAt = 1006.0;
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const sparkLines2 = byId.get("overview-cluster-kpis").querySelectorAll("canvas.ckpi-spark").map(c => (c._drawStats ? c._drawStats.lineTo : 0));
  assert(sparkLines2[0] > sparkLines1[0], "advancing display seen_at must append history and add sparkline segments (" + sparkLines1[0] + " -> " + sparkLines2[0] + ")");
  // Repeating the same seen_at must NOT grow the history
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const sparkLines3 = byId.get("overview-cluster-kpis").querySelectorAll("canvas.ckpi-spark").map(c => (c._drawStats ? c._drawStats.lineTo : 0));
  assert.strictEqual(sparkLines3[0], sparkLines2[0], "identical display seen_at must not duplicate history points");

  // Two-backend partial sampler failure:
  // 1) S2 transitioning ok: true -> ok: false while S1 stays at the same fetched_at must NOT create a false history point.
  // 2) While S1 remains ok: true and S2 is ok: false, advancing studio2 display seen_at MUST record new history points.
  backendsHttpFail = false;
  backendsOk = true;
  backendS2Enabled = true;
  backendS2Ok = true;
  backendS2FetchedAt = 1010.0;
  displayS2SeenAt = 1010.0;
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const sparkTwoOk = byId.get("overview-cluster-kpis").querySelectorAll("canvas.ckpi-spark").map(c => (c._drawStats ? c._drawStats.lineTo : 0));

  // S2's sampler now fails while S1's fetched_at and display seen_at are unchanged -> MUST NOT append a false point
  backendS2Ok = false;
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const sparkAfterS2Fail = byId.get("overview-cluster-kpis").querySelectorAll("canvas.ckpi-spark").map(c => (c._drawStats ? c._drawStats.lineTo : 0));
  assert.strictEqual(sparkAfterS2Fail[0], sparkTwoOk[0], "sampler failure on S2 must not create a false history observation");

  // Fresh display observation for failed backend studio2 while S1 stays ok: true MUST NOT be suppressed
  displayS2SeenAt = 1013.0;
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const sparkAfterS2Disp = byId.get("overview-cluster-kpis").querySelectorAll("canvas.ckpi-spark").map(c => (c._drawStats ? c._drawStats.lineTo : 0));
  assert(sparkAfterS2Disp[0] > sparkAfterS2Fail[0], "fresh display observation for failed backend S2 must advance history while S1 is ok (" + sparkAfterS2Fail[0] + " -> " + sparkAfterS2Disp[0] + ")");

  // Repeating identical studio2 display seen_at must NOT duplicate history
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const sparkAfterS2DispRepeat = byId.get("overview-cluster-kpis").querySelectorAll("canvas.ckpi-spark").map(c => (c._drawStats ? c._drawStats.lineTo : 0));
  assert.strictEqual(sparkAfterS2DispRepeat[0], sparkAfterS2Disp[0], "identical studio2 display seen_at must not duplicate history");

  // Stale backend ok:true at 1020 must NOT suppress a fresher display sampler reading at 1021,
  // and catching up backend fetched_at to 1021 must NOT duplicate it.
  backendS2Ok = true;
  backendS2FetchedAt = 1020.0;
  displayS2SeenAt = 1020.0;
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const sparkAt1020 = byId.get("overview-cluster-kpis").querySelectorAll("canvas.ckpi-spark").map(c => (c._drawStats ? c._drawStats.lineTo : 0));

  displayS2SeenAt = 1021.0; // display sees 1021 while backend S2 still holds ok:true @ 1020
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const sparkAt1021Disp = byId.get("overview-cluster-kpis").querySelectorAll("canvas.ckpi-spark").map(c => (c._drawStats ? c._drawStats.lineTo : 0));
  assert(sparkAt1021Disp[0] > sparkAt1020[0], "fresher display sampler reading at 1021 must not be suppressed by cached backend @ 1020 (" + sparkAt1020[0] + " -> " + sparkAt1021Disp[0] + ")");

  backendS2FetchedAt = 1021.0; // backend catches up to 1021 -> must not duplicate 1021
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const sparkAt1021Backend = byId.get("overview-cluster-kpis").querySelectorAll("canvas.ckpi-spark").map(c => (c._drawStats ? c._drawStats.lineTo : 0));
  assert.strictEqual(sparkAt1021Backend[0], sparkAt1021Disp[0], "backend catching up to 1021 already recorded by display must not duplicate history");

  // Unrelated display-only node (studio99, not in backend hosts) advancing seen_at must NOT add history points
  displayExtraSeenAt = 2000.0;
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const sparkExtra1 = byId.get("overview-cluster-kpis").querySelectorAll("canvas.ckpi-spark").map(c => (c._drawStats ? c._drawStats.lineTo : 0));
  assert.strictEqual(sparkExtra1[0], sparkAt1021Backend[0], "unrelated display node studio99 must not add cluster history points");

  displayExtraSeenAt = 2005.0;
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const sparkExtra2 = byId.get("overview-cluster-kpis").querySelectorAll("canvas.ckpi-spark").map(c => (c._drawStats ? c._drawStats.lineTo : 0));
  assert.strictEqual(sparkExtra2[0], sparkExtra1[0], "advancing unrelated display node studio99 must not add cluster history points");
})();
"""
        proc = subprocess.run(
            [node, "-e", script, APP_PATH, INDEX_PATH],
            capture_output=True,
            text=True,
        )
        self.assertEqual(
            proc.returncode,
            0,
            f"node runtime behavioral test failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}",
        )


if __name__ == "__main__":
    unittest.main()
