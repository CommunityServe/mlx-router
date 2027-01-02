import os
import re
import shutil
import subprocess
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DASH_DIR = os.path.join(ROOT, "mlx_router", "dashboard")
INDEX_PATH = os.path.join(DASH_DIR, "index.html")
APP_PATH = os.path.join(DASH_DIR, "app.js")
RGL_CORE_PATH = os.path.join(DASH_DIR, "rgl-core.js")
STYLE_PATH = os.path.join(DASH_DIR, "style.css")

CANONICAL_ROUTES = {
    "/",
    "/health",
    "/auth/me",
    "/admin/keys",
    "/stats.json",
    "/stats/history.json",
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
    "/cluster/mode",
    "/cluster/lease",
    "/requests/cancel",
}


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
        routes = CANONICAL_ROUTES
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
        for tab in ("Overview", "Backends", "Requests", "Stats", "Display", "Keys"):
            self.assertIn(tab, index_html, f"missing tab {tab!r} in index.html")

    def test_stats_tab_windows_and_filters(self):
        index_html = self._read_text(INDEX_PATH)
        app_js = self._read_text(APP_PATH)
        self.assertIn("/stats/history.json", app_js)
        for win in ("5m", "15m", "1h", "8h", "1d", "7d", "30d", "90d", "365d", "lifetime"):
            self.assertIn(f'data-window="{win}"', index_html)
        for control in ("stats-filter-model", "stats-filter-swarm", "stats-filter-key", "stats-filter-session", "stats-series-canvas"):
            self.assertIn(control, index_html)
            self.assertIn(control, app_js)
        self.assertIn("req-filter-key", index_html)
        self.assertIn("req-filter-key", app_js)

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
        index_html = self._read_text(INDEX_PATH)
        style_css = self._read_text(STYLE_PATH)
        for name, text in (("app.js", app_js), ("index.html", index_html)):
            for dangerous in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write"):
                self.assertNotIn(
                    dangerous,
                    text,
                    f"unsafe DOM API {dangerous!r} used in {name}; use textContent/createElement",
                )
            self.assertIsNone(
                re.search(r"\bsrcdoc\b", text, re.IGNORECASE),
                f"banned srcdoc token found in {name}",
            )
            self.assertIsNone(
                re.search(r"\beval\s*\(", text),
                f"banned eval(...) call found in {name}",
            )
            self.assertIsNone(
                re.search(r"\bnew\s+Function\b", text),
                f"banned new Function found in {name}",
            )
            self.assertIsNone(
                re.search(r"javascript\s*:", text, re.IGNORECASE),
                f"banned javascript: URI found in {name}",
            )

        stripped_html = re.sub(r"<!--.*?-->", "", index_html, flags=re.DOTALL)
        for tag_match in re.finditer(r"<[a-zA-Z][^>]*>", stripped_html):
            tag = tag_match.group(0)
            self.assertIsNone(
                re.search(r"[\s/]+on[a-z]+\s*=", tag, re.IGNORECASE),
                f"banned inline event handler attribute in index.html tag: {tag}",
            )

        for name, text in (("index.html", index_html), ("app.js", app_js), ("style.css", style_css)):
            self.assertIsNone(
                re.search(r"\bconsole\.[a-zA-Z_]+\b", text),
                f"banned console.* call found in {name}",
            )

    def test_css_hygiene_skeletons_and_anti_slop_ratchets(self):
        index_html = self._read_text(INDEX_PATH)
        app_js = self._read_text(APP_PATH)
        style_css = self._read_text(STYLE_PATH)
        combined = index_html + "\n" + app_js

        for name, text in (("index.html", index_html), ("app.js", app_js), ("style.css", style_css)):
            self.assertIsNone(
                re.search(r"\bborder-left\b|\bborder-l-[248]\b", text),
                f"banned border-left / border-l-[248] style found in {name}",
            )

        defined_vars = set(re.findall(r"(--[a-zA-Z0-9_-]+)\s*:", style_css))
        used_css_vars = set(re.findall(r"var\(\s*(--[a-zA-Z0-9_-]+)", style_css))
        used_html_vars = set(re.findall(r"var\(\s*(--[a-zA-Z0-9_-]+)", index_html))
        used_js_vars = set(re.findall(r"var\(\s*(--[a-zA-Z0-9_-]+)", app_js)) | set(
            re.findall(r"""getPropertyValue\(\s*["'](--[a-zA-Z0-9_-]+)["']\s*\)""", app_js)
        )
        all_used_vars = used_css_vars | used_html_vars | used_js_vars
        self.assertEqual(
            sorted(all_used_vars - defined_vars),
            [],
            f"undefined CSS custom properties referenced: {sorted(all_used_vars - defined_vars)}",
        )
        self.assertEqual(
            sorted(defined_vars - all_used_vars),
            [],
            f"unused dead CSS custom properties in style.css: {sorted(defined_vars - all_used_vars)}",
        )

        css_no_comments = re.sub(r"/\*.*?\*/", "", style_css, flags=re.DOTALL)
        selector_text = " ".join(m.group(1) for m in re.finditer(r"([^{}]+)\{", css_no_comments))
        dynamic_prefixes = ("ar-seg-", "is-cols-", "is-tp", "stats-prop-", "tb-", "w-lg-")
        dead_classes = [
            cls
            for cls in sorted(set(re.findall(r"\.([a-zA-Z_-][a-zA-Z0-9_-]*)", selector_text)))
            if cls not in combined and not cls.startswith(dynamic_prefixes)
        ]
        self.assertEqual(dead_classes, [], f"unused dead CSS class selectors in style.css: {dead_classes}")

        self.assertIsNone(
            re.search(r"\banimation\b[^;{}]*\binfinite\b", style_css, re.IGNORECASE),
            "infinite CSS animation banned in style.css",
        )

        for async_id in (
            "overview-telemetry-strip",
            "overview-nodes",
            "backends-cards",
            "stats-kpis",
            "display-gallery",
        ):
            tag_match = re.search(rf'<[^>]*\bid="{async_id}"[^>]*>', index_html, re.IGNORECASE)
            self.assertIsNotNone(tag_match, f"missing async container #{async_id} in index.html")
            self.assertIn("is-skeleton", tag_match.group(0), f"async container #{async_id} must start with is-skeleton")
            self.assertRegex(
                style_css,
                re.compile(rf"#{async_id}\s*\{{[^}}]*\bmin-height\s*:", re.DOTALL),
                f"async container #{async_id} must reserve min-height in style.css",
            )

        slop_patterns = [
            r"Welcome back.*here is what",
            r"Click any [^<\n\"']+ to ",
            r"Waiting for /[a-z0-9_./-]+\.json",
            r"Loading /stats/history\.json",
            r"\(24h max\)",
            r"one point per finished request",
            r"Stored in localStorage",
            r"click row for preview",
        ]
        for name, text in (("index.html", index_html), ("app.js", app_js)):
            for pat in slop_patterns:
                self.assertIsNone(
                    re.search(pat, text, re.IGNORECASE),
                    f"banned UI slop phrase {pat!r} found in {name}",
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

const appCode = fs.readFileSync(process.argv[2], "utf8");
const html = fs.readFileSync(process.argv[3], "utf8");
const rglCoreCode = fs.readFileSync(process.argv[4], "utf8");

// Timers fire in due order as soon as the event loop is idle, so waits cost no wall-clock time.
function virtualTimers() {
  const pending = new Map();
  let now = 0;
  let lastId = 0;
  const fireNext = () => {
    let next = null;
    for (const timer of pending.values()) if (!next || timer.at < next.at) next = timer;
    if (!next) return;
    pending.delete(next.id);
    now = next.at;
    if (pending.size) setImmediate(fireNext);
    next.callback();
  };
  return {
    setTimeout(callback, ms) {
      const id = ++lastId;
      if (!pending.size) setImmediate(fireNext);
      pending.set(id, { id, callback, at: now + Math.max(1, ms) });
      return id;
    },
    clearTimeout(id) { pending.delete(id); },
  };
}
const { setTimeout, clearTimeout } = virtualTimers();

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
    this.style = {};
    this.value = "";
  }
  getBoundingClientRect() {
    return { left: 0, top: 0, width: this.clientWidth || 720, height: this.clientHeight || 280 };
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
    if (k === "value") this.value = String(v);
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
  replaceChild(nextNode, oldNode) {
    const idx = this.children.indexOf(oldNode);
    if (idx === -1) return this.appendChild(nextNode);
    oldNode.parentNode = null;
    nextNode.parentNode = this;
    this.children[idx] = nextNode;
    return oldNode;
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
      await fn(Object.assign({ target: this, preventDefault() {}, stopPropagation() {} }, extra || {}));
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
    if (!el._drawStats) el._drawStats = { lineTo: 0, stroke: 0, bezier: 0, lastY: null, fillRects: [], fillTexts: [], strokes: [], lines: [] };
    let curMove = null;
    let curLine = null;
    const ctx = {
      fillStyle: "",
      strokeStyle: "",
      globalAlpha: 1,
      globalCompositeOperation: "source-over",
      shadowBlur: 0,
      shadowColor: "",
      lineWidth: 1,
      lineCap: "butt",
      setTransform() {},
      save() {},
      restore() {},
      closePath() {},
      createLinearGradient() { return { addColorStop() {} }; },
      createRadialGradient() { return { addColorStop() {} }; },
      measureText(t) { return { width: String(t || "").length * 7 }; },
      clearRect() { el._drawStats.fillRects = []; el._drawStats.fillTexts = []; el._drawStats.strokes = []; el._drawStats.lines = []; el._drawStats.arcs = []; el._drawStats.bezier = 0; curMove = null; curLine = null; },
      beginPath() { curMove = null; curLine = null; },
      moveTo(x, y) { curMove = [x, y]; },
      lineTo(x, y) { el._drawStats.lineTo += 1; el._drawStats.lastY = y; curLine = [x, y]; },
      bezierCurveTo() { el._drawStats.bezier += 1; },
      quadraticCurveTo() {},
      stroke() {
        el._drawStats.stroke += 1;
        el._drawStats.strokes.push(ctx.strokeStyle);
        if (curMove && curLine) {
          el._drawStats.lines.push({ x1: curMove[0], y1: curMove[1], x2: curLine[0], y2: curLine[1], strokeStyle: ctx.strokeStyle });
        }
      },
      fillRect(x, y, w, h) { el._drawStats.fillRects.push({ x, y, w, h, fillStyle: ctx.fillStyle }); },
      fillText(text, x, y) { el._drawStats.fillTexts.push({ text: String(text), x, y, fillStyle: ctx.fillStyle }); },
      arc(x, y, r) { el._drawStats.arcs = (el._drawStats.arcs || []); el._drawStats.arcs.push({ x, y, r, fillStyle: ctx.fillStyle }); },
      fill() {},
    };
    return ctx;
  }
  focus() {}
}

// Parse all elements with id/class/data-tab from index.html minimally
const rootEl = new FakeElement("html");
const bodyEl = new FakeElement("body");
rootEl.appendChild(bodyEl);
const byId = new Map();
function buildStubTree() {
  const tagRe = /<(section|div|nav|header|main|button|form|input|select|label|span|h1|h2|p|table|canvas|img|code)\b([^>]*)>/gi;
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
let displayNodesOverride = null;
let displayLayout = "auto";
let displaySeenAt = 1000.0;
let backendsOk = true;
let backendS1Note = null;
let backendS1FetchedAt = 999.5;
let backendS1MemGb = 64.5;
let backendS1Dec = 44.2;
let backendS1Pre = 310.5;
let backendS1Wait = 0;
let backendS1Prefilling = 0;
let backendS1PreLive = null;
let backendS1PreExp = null;
let backendS1Model = "DeepSeek-V4.1-Flash-1017-Sushi-STQ-2.7bpw";
let backendS1Sessions = [{ model: "DeepSeek-V4.1-Flash-1017-Sushi-STQ-2.7bpw", phase: "decode", context_tokens: 2048, cached_tokens: 1500, generated_tokens: 120, client: "127.0.0.1" }];
let inflightOverride = null;
let backendsDelayMs = 0;
let statsDelayMs = 0;
let backendsHttpFail = false;
let statsHttpFail = false;
let mirrorEnabled = false;
let leaseAlreadyReleased = false;
let clusterPayload = null;
let sidecarPayload = null;
let cacheAnomalyPayload = null;
let displayS1MemPct = 50;
let groupsOverride = null;
let seriesOverride = null;
let clusterModeStatus = 200;
let clusterModeDelayMs = 0;
let authMeOverride = null;
let adminKeysState = [];
let byKeyStatsOverride = [];
let filterKeyOptionsOverride = [];
let reqApiKeysOverride = null;
let recentRequestsOverride = null;
let posted = [];
const fetchCalls = [];

async function fakeFetch(url, opts) {
  fetchCalls.push({ url, opts: opts || {} });
  if (url === "/auth/me") {
    if (authMeOverride) {
      return {
        ok: authMeOverride.status >= 200 && authMeOverride.status < 300,
        status: authMeOverride.status,
        async json() { return authMeOverride.body; },
      };
    }
    return {
      ok: true, status: 200,
      async json() {
        return {
          role: "su",
          rights: { inference: true, dashboard: true, admin: true },
          keys_enabled: true,
        };
      },
    };
  }
  if (url === "/admin/keys" && (!opts || !opts.method || opts.method === "GET")) {
    return {
      ok: true, status: 200,
      async json() { return { enabled: true, keys: adminKeysState.map(k => Object.assign({}, k)) }; },
    };
  }
  if (url === "/admin/keys" && opts && opts.method === "POST") {
    const body = JSON.parse(opts.body);
    const created = {
      id: "k_new_" + (adminKeysState.length + 1),
      name: body.name,
      prefix: "mlxr_test123",
      rights: body.rights || { inference: true, dashboard: false, models: [] },
      created_at: 1000,
      revoked_at: null,
      last_used_at: null,
      active: true,
      usage: null,
    };
    adminKeysState.push(created);
    posted.push({ url, method: "POST", body, headers: opts.headers || {} });
    return {
      ok: true, status: 201,
      async json() { return { key: created, secret: "mlxr_secret_123456" }; },
    };
  }
  if (url.startsWith("/admin/keys/") && opts && opts.method === "PATCH") {
    const id = decodeURIComponent(url.slice("/admin/keys/".length));
    const body = JSON.parse(opts.body);
    const target = adminKeysState.find(k => k.id === id);
    if (!target) return { ok: false, status: 404, async json() { return { error: "not found" }; } };
    if (body.name !== undefined) target.name = body.name;
    if (body.rights !== undefined) target.rights = body.rights;
    posted.push({ url, method: "PATCH", body, headers: opts.headers || {} });
    return { ok: true, status: 200, async json() { return { key: Object.assign({}, target) }; } };
  }
  if (url.startsWith("/admin/keys/") && url.endsWith("/revoke") && opts && opts.method === "POST") {
    const id = decodeURIComponent(url.slice("/admin/keys/".length, -"/revoke".length));
    const target = adminKeysState.find(k => k.id === id);
    if (!target) return { ok: false, status: 404, async json() { return { error: "not found" }; } };
    target.active = false;
    target.revoked_at = 1000;
    posted.push({ url, method: "POST", body: JSON.parse(opts.body || "{}"), headers: opts.headers || {} });
    return { ok: true, status: 200, async json() { return { key: Object.assign({}, target) }; } };
  }
  if (url.startsWith("/admin/keys/") && opts && opts.method === "DELETE") {
    const id = decodeURIComponent(url.slice("/admin/keys/".length));
    adminKeysState = adminKeysState.filter(k => k.id !== id);
    posted.push({ url, method: "DELETE", headers: opts.headers || {} });
    return { ok: true, status: 200, async json() { return { ok: true, id }; } };
  }
  if (url === "/stats.json") {
    if (statsDelayMs > 0) {
      await new Promise(r => setTimeout(r, statsDelayMs));
    }
    if (statsHttpFail) return { ok: false, status: 503 };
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
            series_1h: seriesOverride || { requests: new Array(60).fill(1), errors: new Array(60).fill(0) },
          },
          groups: groupsOverride || {
            S1: {
              at: "127.0.0.1:11311", box: "studio1", state: "serving", inflight: 1, routed: 42,
              failed: 0, cut: 0, refused: 0, s2xx: 41, s4xx: 1, s5xx: 0, sessions: 2,
              bytes_in: 1024, bytes_out: 4096,
              windows: { "1m": { requests: 5, errors: 0, error_rate: 0, ttfb_ms: { p50: 12, p90: 24 } }, "5m": { requests: 20 }, "1h": { requests: 42, errors: 1 } },
              series_1h: seriesOverride || { requests: new Array(60).fill(1), errors: new Array(60).fill(0) },
            },
          },
        };
        if (clusterPayload !== null) {
          base.cluster = clusterPayload;
        }
        if (sidecarPayload !== null) {
          base.sidecar = sidecarPayload;
        }
        if (cacheAnomalyPayload !== null) {
          base.cache_anomaly = cacheAnomalyPayload;
        }
        return base;
      },
    };
  }
  if (url === "/backends.json") {
    if (backendsDelayMs > 0) {
      await new Promise(r => setTimeout(r, backendsDelayMs));
    }
    if (backendsHttpFail) return { ok: false, status: 503 };
    return {
      ok: true, status: 200,
      async json() {
        return {
          now: 1000.0, interval_s: 1,
          backends: {
            S1: {
              at: "127.0.0.1:11311", box: "studio1", mem_total_gb: 128, model: backendS1Model, ok: backendsOk, note: backendS1Note !== null ? backendS1Note : (backendsOk ? "" : "http 401"), fetched_at: backendS1FetchedAt,
              latest: { decode_tps: backendS1Dec, prefill_tps: backendS1Pre, running: 1, waiting: backendS1Wait, prefilling: backendS1Prefilling, prefill_tokens_live: backendS1PreLive, prefill_tokens_expected: backendS1PreExp, memory_gb: backendS1MemGb, gpu_pct: 78.0 },
              series: { t: [998, 999, 1000], decode_tps: [40, 42, backendS1Dec], prefill_tps: [300, 305, backendS1Pre], running: [1, 1, 1], waiting: [0, 0, 0], memory_gb: [64, 64.2, backendS1MemGb], gpu_pct: [70, 75, 78] },
              window_5m: { ttft_p50_ms: 42.0, ttft_p90_ms: 88.0, cache_hit_rate: 0.75, requests: 12 },
              sessions: backendS1Sessions,
            },
          },
        };
      },
    };
  }
  if (url.startsWith("/requests.json")) {
    reqCall += 1;
    if (reqCall === 1) {
      return { ok: false, status: 401, async json() { return { error: "auth" }; } };
    }
    const qsIdx = url.indexOf("?");
    const reqQs = new URLSearchParams(qsIdx >= 0 ? url.slice(qsIdx + 1) : "");
    const reqApiKey = reqQs.get("api_key_id") || null;
    const matchKey = (r) => {
      if (!reqApiKey) return true;
      const rid = r && r.api_key_id != null ? String(r.api_key_id) : "";
      return reqApiKey === "su" ? (!rid || rid === "su") : rid === reqApiKey;
    };
    const allInflight = inflightOverride !== null ? inflightOverride : [{ id: "live-1", ts_start: 999, age_s: 1.0, method: "POST", path: "/v1/chat/completions", model: "claude-opus-4-6", bytes_in: 8192, group: "S1", client: "127.0.0.1", ua: "<img src=x onerror=alert(1)>", key: "abc", prompt_tail: "<script>alert(1)</script> hello" }];
    const allRecent = recentRequestsOverride !== null ? recentRequestsOverride : [
      { id: "done-1", ts_start: 990, ts_end: 990.12, status: 200, error: false, method: "POST", path: "/v1/chat/completions", model: "ds4.1", group: "S1", ttfb_ms: 15, ttft_ms: 20, dur_ms: 120, total_ms: 120, prompt_tokens: 10, cached_tokens: 4, completion_tokens: 8, bytes_in: 4096, bytes_out: 1024, mode: "tp4", N: 4, client: "127.0.0.1", ua: "curl", key: "abc", prompt_tail: "tail text 1" },
      { id: "err-503", ts_start: 985, ts_end: 985.003, status: 503, error: true, method: "POST", path: "/v1/chat/completions", group: null, ttfb_ms: null, ttft_ms: null, dur_ms: 3.0, total_ms: 3.0, bytes_in: 65536, bytes_out: 32, reason: "no backend reachable", client: "127.0.0.1", ua: "omp/19.4.9", key: "def" },
      { id: "buf-json", ts_start: 970, ts_end: 980, status: 200, error: false, method: "POST", path: "/v1/chat/completions", group: "S1", ttfb_ms: 10000, ttft_ms: null, dur_ms: 10000, total_ms: 10000, prompt_tokens: 100, cached_tokens: null, completion_tokens: 50, bytes_in: 2048, bytes_out: 512, client: "127.0.0.1", ua: "curl" },
      { id: "held-1", ts_start: 900, ts_end: 961, status: 200, error: false, method: "POST", path: "/v1/chat/completions", group: "S1", ttfb_ms: 100, ttft_ms: 120, dur_ms: 1000, total_ms: 61000, held_ms: 60000, prompt_tokens: 100, cached_tokens: null, completion_tokens: 11, bytes_in: 1024, bytes_out: 256, client: "127.0.0.1", ua: "curl" },
      { id: "rec-old", ts_start: 800, ts_end: 861, status: 200, error: false, method: "POST", path: "/v1/chat/completions", group: "S1", ttfb_ms: 100, ttft_ms: null, dur_ms: 61000, held_ms: 60000, prompt_tokens: 50, cached_tokens: 25, completion_tokens: 10, bytes_in: 512, bytes_out: 128, client: "127.0.0.1", ua: "curl" },
      { id: "partial-tok", ts_start: 700, ts_end: 701, status: 200, error: false, method: "POST", path: "/v1/chat/completions", group: "S1", ttfb_ms: 50, ttft_ms: null, dur_ms: 1000, total_ms: 1000, prompt_tokens: 100, cached_tokens: null, completion_tokens: null, bytes_in: 512, bytes_out: 64, client: "127.0.0.1", ua: "curl" },
    ];
    return {
      ok: true, status: 200,
      async json() {
        return {
          now: 1000.0, seeded: 1,
          api_key_id: reqApiKey,
          api_keys: reqApiKeysOverride || [],
          inflight: allInflight.filter(matchKey),
          recent: allRecent.filter(matchKey),
          direct: {
            S1: {
              at: "127.0.0.1:11311", available: true, note: "", via_router: 1, total: 2,
              rows: [{ id: "d1", ts_end: 995, path: "/v1/chat/completions", model: "direct-model-1", stream: true, outcome: "success", prompt_tokens: 5, cached_tokens: 0, generation_tokens: 3, ttft_ms: 10, dur_ms: 50, client: "10.0.0.2", peer: "p1", prompt_tail: "direct tail" }],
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
          nodes: displayNodesOverride || [
            { name: "studio1", state: "LIVE", source: "sampler", age: 0.4, seen_at: displaySeenAt, rates_seen_at: displaySeenAt, gpu: 78, mem: displayS1MemPct, dec: 44.2, pre: 310.5, temp: null, watts: null, cpu: null, tp: null },
          ],
          mirror: Object.assign(
            { enabled: mirrorEnabled, sent: mirrorEnabled ? 3 : 2, last_sent_at: 999, last_ok: true, url: "http://relay.local", last_error: null },
            mirrorOverride || {}
          ),
        };
      },
    };
  }
  if (url.startsWith("/stats/history.json")) {
    const qsIdx = url.indexOf("?");
    const statsQs = new URLSearchParams(qsIdx >= 0 ? url.slice(qsIdx + 1) : "");
    const statsApiKey = statsQs.get("api_key_id") || null;
    return {
      ok: true, status: 200,
      async json() {
        return {
          now: 1000.0, window: "7d", bucket_s: 3600, electricity_usd_per_kwh: 0.15,
          filtered: url.includes("model=") || Boolean(statsApiKey),
          filters: { api_key_id: statsApiKey },
          coverage: { total_requests_in_db: 12, first_request_ts: 900, first_power_ts: 900, persistence_complete: true },
          filter_options: { models: ["ds4.1"], swarms: [], sessions: [], api_keys: filterKeyOptionsOverride },
          summary: { total_tokens: 1800, prompt_tokens: 1200, cached_tokens: 900, uncached_tokens: 300, completion_tokens: 600, requests: 12, errors: 0, cache_hit_rate: 0.75, decode_tps: 82.0, cluster_total_wh: 45.0, cluster_active_wh: 30.0, cluster_idle_wh: 15.0 },
          series: [{ ts: 900, requests: 12, cached_tokens: 900, uncached_tokens: 300, completion_tokens: 600, avg_watts: 120 }],
          by_model: [{ model: "ds4.1", requests: 12, prompt_tokens: 1200, uncached_tokens: 300, cached_tokens: 900, cache_hit_rate: 0.75, completion_tokens: 600, decode_tps: 82.0, attributed_active_wh: 30.0 }],
          by_swarm: [{
            swarm: "mega", members_count: 1, models: ["ds4.1"], requests: 5, prompt_tokens: 500, uncached_tokens: 100,
            cache_hit_rate: 0.8, completion_tokens: 200, decode_tps: 80.0, attributed_active_wh: 10.0, last_ts: 990,
            members: [{
              member: "m2-cloud", sessions_count: 1, requests: 5, prompt_tokens: 500, uncached_tokens: 100,
              cache_hit_rate: 0.8, completion_tokens: 200, decode_tps: 80.0, attributed_active_wh: 10.0, last_ts: 990,
            }],
          }],
          by_session: [],
          by_key: byKeyStatsOverride,
          traffic_flow: {
            total_requests: 12,
            total_tokens: 1800,
            total_errors: 1,
            paths: [
              {
                client_id: "ua:omp", client: "omp", client_kind: "ua", api_key_id: null,
                route: "mega", route_kind: "swarm", server: "S1", server_kind: "primary", model: "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw",
                requests: 8, errors: 0, prompt_tokens: 900, cached_tokens: 700, completion_tokens: 400, tokens: 1300,
              },
              {
                client_id: "key:k_alex", client: "alex", client_kind: "key", api_key_id: "k_alex",
                route: "python", route_kind: "ua", server: "M2", server_kind: "sidecar", model: "Qwen4-35B-A3B-oQ4e-mtp",
                requests: 3, errors: 0, prompt_tokens: 300, cached_tokens: 200, completion_tokens: 200, tokens: 500,
              },
              {
                client_id: "ua:curl", client: "curl", client_kind: "ua", api_key_id: null,
                route: "(direct)", route_kind: "direct", server: "(no backend)", server_kind: "unrouted", model: "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw",
                requests: 1, errors: 1, prompt_tokens: 0, cached_tokens: 0, completion_tokens: 0, tokens: 0,
              },
            ],
          },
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
  if (url === "/cluster/lease") {
    const body = JSON.parse(opts.body);
    posted.push({ url, body, headers: opts.headers || {} });
    return {
      ok: true,
      status: 200,
      async json() {
        return { ok: true, action: body.action, node: body.node, already_released: leaseAlreadyReleased };
      },
    };
  }
  if (url === "/cluster/mode") {
    if (clusterModeDelayMs > 0) {
      await new Promise(r => setTimeout(r, clusterModeDelayMs));
    }
    const body = JSON.parse(opts.body);
    posted.push({ url, body, headers: opts.headers || {} });
    if (clusterModeStatus === 401) {
      return { ok: false, status: 401, async json() { return { error: "unauthorized" }; } };
    }
    if (clusterModeStatus >= 400) {
      return { ok: false, status: clusterModeStatus, async json() { return { error: "unsupported mode" }; } };
    }
    if (clusterPayload && clusterPayload.switcher) {
      clusterPayload.switcher.manual_mode = body.mode;
    }
    return {
      ok: true, status: 200,
      async json() {
        return { ok: true, manual_mode: body.mode, mode: (clusterPayload && clusterPayload.mode) || "tp1", available_modes: ["auto", "tp1", "tp2", "tp4"] };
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
    removeEventListener() {},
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
  Date, Math, Number, String, Array, Object, Map, Set, JSON, Error, URLSearchParams,
  encodeURIComponent,
};
let mirrorOverride = null;
sandbox.window.document = sandbox.document;

// Hidden tabs are never rebuilt, so assertions on a panel first open its tab.
async function showTab(name) {
  const btn = bodyEl.querySelectorAll(".tab[data-tab]").find(b => b.dataset.tab === name);
  await btn.trigger("click");
}

(async () => {
  if (byId.get("overview-rgl-grid")) byId.get("overview-rgl-grid").clientWidth = 1280;
  vm.runInNewContext(rglCoreCode, sandbox);
  // Count the two expensive per-tick passes by instrumenting their entry points.
  const counted = [["renderOverviewNodes(force) {", "nodes"], ["collectActiveRequests(reqData, backendsData) {", "collects"]];
  const instrumented = counted.reduce((code, [signature, key]) => {
    assert(code.includes("function " + signature), "ratchet target renamed: " + signature);
    return code.replace("function " + signature, "function " + signature + " calls." + key + " += 1;");
  }, appCode);
  sandbox.calls = { nodes: 0, collects: 0 };
  statsDelayMs = 360;
  backendsDelayMs = 360;
  backendsHttpFail = true;
  vm.runInNewContext(instrumented, sandbox);
  await new Promise(r => setTimeout(r, 250));
  assert.strictEqual(byId.get("overview-telemetry-strip").classList.contains("is-skeleton"), true,
    "401 on /requests.json or /display/state.json must not clear telemetry skeleton at flush deadline before /backends.json settles");
  await new Promise(r => setTimeout(r, 150));
  statsDelayMs = 0;
  backendsDelayMs = 0;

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

  await showTab("backends");
  assert.strictEqual(byId.get("backends-cards").classList.contains("is-skeleton"), false,
    "first-load /backends.json failure must clear backends-cards skeleton");
  assert(byId.get("backends-cards").textContent.includes("Failed to poll /backends.json"),
    "first-load /backends.json failure must surface error message in backends-cards");
  await showTab("overview");
  backendsHttpFail = false;
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));

  // Verify prompt_tail details open state is preserved across refreshes (Requests + Overview)
  await showTab("requests");
  const tailDetails = byId.get("req-router-table").querySelectorAll("details[data-tail]");
  assert(tailDetails.length >= 2, "expected prompt_tail details");
  tailDetails[0].open = true;
  await showTab("overview");
  const ovDetails = byId.get("overview-req-stream").querySelectorAll("details[data-tail]");
  assert(ovDetails.length >= 1, "expected overview prompt_tail details");
  ovDetails[0].open = true;
  await ovDetails[0].trigger("toggle");
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  await showTab("requests");
  const reopened = byId.get("req-router-table").querySelectorAll("details[data-tail]");
  assert.strictEqual(reopened[0].open, true, "open tail state must persist across refresh");
  await showTab("overview");
  const ovReopened = byId.get("overview-req-stream").querySelectorAll("details[data-tail]");
  assert.strictEqual(ovReopened[0], ovDetails[0], "overview prompt_tail DOM node must be reused across refresh");
  assert.strictEqual(ovReopened[0].open, true, "open overview tail state must persist across refresh");

  // Verify Display disabled on 404
  assert.strictEqual(byId.get("display-disabled").hidden, false);
  assert.strictEqual(byId.get("display-active").hidden, true);

  await showTab("display");
  assert.strictEqual(byId.get("display-gallery").classList.contains("is-skeleton"), true);
  // Enable display and poll again
  displayEnabled = true;
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  assert.strictEqual(byId.get("display-disabled").hidden, true);
  assert.strictEqual(byId.get("display-active").hidden, false);
  assert.strictEqual(byId.get("display-gallery").classList.contains("is-skeleton"), false, "display-gallery must lose is-skeleton on first success");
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

  await showTab("overview");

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

  // Active cache_anomaly on /stats.json must raise #header-anomaly pill and #banners warning, then clear when inactive
  cacheAnomalyPayload = {
    active: true,
    threshold: 3,
    min_prompt_tokens: 4096,
    groups: { S1: { consecutive_misses: 4, uncached_tokens: 400000, last_prompt_tokens: 100000, last_model: "ds41" } },
  };
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  assert.strictEqual(byId.get("header-anomaly").hidden, false, "cache_anomaly must show header-anomaly pill");
  assert(byId.get("header-anomaly").textContent.includes("0% cache"), "header-anomaly must mention 0% cache");
  assert(byId.get("banners").textContent.includes("0% prefix cache hit rate"), "banners must warn on cache_anomaly");
  cacheAnomalyPayload = { active: false, threshold: 3, min_prompt_tokens: 4096, groups: {} };
  await intervalCb();
  await new Promise(r => setTimeout(r, 20));
  assert.strictEqual(byId.get("header-anomaly").hidden, true, "clearing cache_anomaly must hide header-anomaly pill");
  assert(!byId.get("banners").textContent.includes("0% prefix cache hit rate"), "clearing cache_anomaly must clear banner");
  cacheAnomalyPayload = null;

  // Fixed-cadence sparkline history behavior:
  // 1) One sample per tick when both /backends.json and /display/state.json succeed,
  //    even when display resolves first with the same timestamp (issue #11).
  function readSparkStats() {
    return byId.get("overview-cluster-kpis").querySelectorAll("canvas.ckpi-spark").map(c => (c._drawStats || { lineTo: 0, lastY: null }));
  }
  backendsOk = true;
  backendsHttpFail = false;
  displayEnabled = true;
  backendsDelayMs = 15; // display resolves before backends
  displaySeenAt = 1020.0;
  backendS1FetchedAt = 1020.0;
  backendS1MemGb = 120.0; // new peak -> top of sparkline (lastY === 2)
  backendS1Dec = 99.0;
  backendS1Pre = 900.0;
  intervalCb(); // records prior tick and kicks off display-first + delayed backend fetch
  await new Promise(r => setTimeout(r, 35));
  backendsDelayMs = 0;
  const beforeBoth = readSparkStats();
  intervalCb(); // records the 120.0 / 99.0 / 900.0 values on the tick boundary
  await new Promise(r => setTimeout(r, 20));
  const afterBoth = readSparkStats();
  assert.strictEqual(afterBoth[0].lineTo, beforeBoth[0].lineTo + 1, "one tick must append exactly one GPU point");
  assert.strictEqual(afterBoth[2].lineTo, beforeBoth[2].lineTo + 1, "display-first arrival must not drop backend Memory sparkline sample");
  assert.strictEqual(afterBoth[2].lastY, 2, "fresh backend Memory peak must be plotted in sparkline");
  assert.strictEqual(afterBoth[4].lineTo, beforeBoth[4].lineTo + 1, "display-first arrival must not drop backend Decode sparkline sample");
  assert.strictEqual(afterBoth[4].lastY, 2, "fresh backend Decode peak must be plotted in sparkline");
  assert.strictEqual(afterBoth[5].lineTo, beforeBoth[5].lineTo + 1, "display-first arrival must not drop backend Prefill sparkline sample");
  assert.strictEqual(afterBoth[5].lastY, 2, "fresh backend Prefill peak must be plotted in sparkline");

  // 2) Backward wall-clock step on server timestamps must not freeze sparkline history (issue #12).
  displaySeenAt = 500.0;
  backendS1FetchedAt = 500.0;
  intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const afterBackFetch = readSparkStats();
  intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const afterBackStep = readSparkStats();
  assert.strictEqual(afterBackStep[0].lineTo, afterBackFetch[0].lineTo + 1, "backward wall-clock step must not freeze GPU sparkline");
  assert.strictEqual(afterBackStep[2].lineTo, afterBackFetch[2].lineTo + 1, "backward wall-clock step must not freeze Memory sparkline");

  // 3) Backend HTTP failure while display succeeds continues recording from live display fallback.
  backendsHttpFail = true;
  intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const afterBackendFailFetch = readSparkStats();
  intervalCb();
  await new Promise(r => setTimeout(r, 20));
  const afterBackendFail = readSparkStats();
  assert.strictEqual(afterBackendFail[0].lineTo, afterBackendFailFetch[0].lineTo + 1, "display fallback must advance GPU sparkline when backends fail");

  // 4) Non-poll actions (display layout select, theme toggle) must not append extra sparkline points.
  await byId.get("display-auto-btn").trigger("click");
  await new Promise(r => setTimeout(r, 15));
  await byId.get("theme-toggle").trigger("click");
  const afterUiActions = readSparkStats();
  assert.strictEqual(afterUiActions[0].lineTo, afterBackendFail[0].lineTo, "non-poll UI actions must not append sparkline points");

  // 5) Slow overlapping backend finishing after a failed tick still records once on the next tick,
  //    even if subsequent polls fail, and late completion itself never appends off-tick.
  displayEnabled = false;
  backendsHttpFail = true;
  intervalCb(); // drains any prior dirty state and runs failing pollAll
  await new Promise(r => setTimeout(r, 20));
  const beforeSlowOnly = readSparkStats();
  intervalCb(); // no fresh data arrived -> must NOT append stale cached point
  await new Promise(r => setTimeout(r, 20));
  assert.strictEqual(readSparkStats()[0].lineTo, beforeSlowOnly[0].lineTo, "failed telemetry polls must not append stale cached points");

  backendsHttpFail = false;
  backendsDelayMs = 45;
  intervalCb(); // tick A starts slow backend (45ms) while display is 404
  await new Promise(r => setTimeout(r, 15));
  intervalCb(); // tick B runs while backend is still busy -> telemetryDirty is false, no record
  assert.strictEqual(readSparkStats()[0].lineTo, beforeSlowOnly[0].lineTo, "busy backend with no fresh data must not record");
  backendsDelayMs = 0;
  await new Promise(r => setTimeout(r, 45)); // tick A's slow backend completes (200 OK) -> sets telemetryDirty, does NOT append off-tick
  assert.strictEqual(readSparkStats()[0].lineTo, beforeSlowOnly[0].lineTo, "late async poll completion must not append off-tick");
  backendsHttpFail = true; // tick C's new polls will fail completely
  intervalCb(); // tick C records tick A's successful sample before running failing pollAll
  await new Promise(r => setTimeout(r, 20));
  const afterRecordedSlow = readSparkStats();
  assert.strictEqual(afterRecordedSlow[0].lineTo, beforeSlowOnly[0].lineTo + 1, "next tick must record the slow backend sample even if that tick's new polls fail");
  intervalCb(); // tick D sees no fresh data from tick C -> must NOT append stale cached point
  await new Promise(r => setTimeout(r, 20));
  assert.strictEqual(readSparkStats()[0].lineTo, afterRecordedSlow[0].lineTo, "subsequent failed tick must not append stale cached points");

  // 6) Traffic chart: stacked error segment, Y-axis peak/mid labels, exact p90 TTFB Y & null-gap split, whisker legend.
  const reqArr = new Array(60).fill(0);
  const errArr = new Array(60).fill(0);
  const ttfbArr = new Array(60).fill(null);
  reqArr[54] = 30;  errArr[54] = 0;  ttfbArr[54] = 20.0;
  reqArr[55] = 40;  errArr[55] = 0;  ttfbArr[55] = 30.0;
  // index 56 is null gap -> must split into 2 distinct cyan strokes
  reqArr[58] = 100; errArr[58] = 10; ttfbArr[58] = 45.0;
  reqArr[59] = 50;  errArr[59] = 0;  ttfbArr[59] = 80.0;
  seriesOverride = { requests: reqArr, errors: errArr, ttfb_p90_ms: ttfbArr };
  groupsOverride = {
    S1: { at: "127.0.0.1:11311", box: "studio1", state: "serving", inflight: 0, routed: 10 },
    S2: { at: "127.0.0.1:11312", box: "studio2", state: "serving", inflight: 0, routed: 10 },
    S3: { at: "127.0.0.1:11313", box: "studio3", state: "serving", inflight: 0, routed: 10 },
    S4: { at: "127.0.0.1:11314", box: "studio4", state: "serving", inflight: 0, routed: 10 },
  };
  clusterPayload = {
    enabled: true,
    mode: "tp4",
    N: 4,
    state: "idle",
    leader: "S1",
    switcher: {
      enabled: true,
      mode: "tp4",
      manual_mode: "auto",
      available_modes: ["auto", "tp1", "tp2", "tp4"],
      groups: {
        P12: { members: ["S1", "S2"], size: 2 },
        P34: { members: ["S3", "S4"], size: 2 },
        T4: { members: ["S1", "S2", "S3", "S4"], size: 4 },
      },
      desired: ["T4"],
      formed: [{ group: "T4", members: ["S1", "S2", "S3", "S4"], leader: "S1", N: 4 }],
    },
  };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));

  const seriesCanvas = byId.get("overview-cluster-canvas");
  const sStats = seriesCanvas._drawStats;
  const yTexts = sStats.fillTexts.map(t => t.text);
  assert(yTexts.includes("100/m"), "expected peak Y-axis label 100/m, got: " + yTexts.join(", "));
  assert(yTexts.includes("50/m"), "expected mid Y-axis label 50/m, got: " + yTexts.join(", "));
  const cyanStrokes = sStats.strokes.filter(s => s === "#00c8ff");
  assert.strictEqual(cyanStrokes.length, 2, "null gap must split cyan p90 TTFB line into 2 separate strokes, got " + cyanStrokes.length);
  // 80ms on 100ms scale with height=140, padT=10, padB=10 -> plotH=120 -> y = 10 + 120 - 0.8 * 120 = 34
  assert.strictEqual(Math.round(sStats.lastY), 34, "expected final p90 TTFB Y=34 for 80ms/100ms, got " + sStats.lastY);
  const redBars = sStats.fillRects.filter(r => r.fillStyle === "#ff6452");
  const grayBars = sStats.fillRects.filter(r => r.fillStyle !== "#ff6452");
  assert.strictEqual(redBars.length, 1, "expected exactly 1 stacked red error segment");
  const matchingGray = grayBars.find(g => Math.abs(g.x - redBars[0].x) < 0.01);
  assert(matchingGray, "expected gray total bar behind stacked red error segment");
  assert(redBars[0].h < matchingGray.h, "error segment must be shorter than total request bar when e < r");

  // Whisker inline p50/p90/p99 legend rendered
  const whiskerText = byId.get("overview-whiskers").querySelectorAll(".whisker-lg-item").map(n => n.textContent).join(" ");
  assert(whiskerText.includes("p50") && whiskerText.includes("p90") && whiskerText.includes("p99"), "expected inline p50/p90/p99 whisker legend, got: " + whiskerText);

  // When ttfb_p90_ms is absent, cyan line is omitted
  seriesOverride = { requests: reqArr, errors: errArr };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  assert(!seriesCanvas._drawStats.strokes.includes("#00c8ff"), "cyan line must be omitted when ttfb_p90_ms is absent");

  // 7) Interactive TP mode selector: auth header, busy guard, 401/400 errors, disabled fallback, partial TP2 live label.
  const tpBtns = byId.get("overview-cluster-body").querySelectorAll(".tp-seg-btn");
  assert.strictEqual(tpBtns.length, 4, "expected 4 TP mode buttons (Auto, TP1, TP2x2, TP4), got " + tpBtns.length);
  const tp2Btn = tpBtns.find(b => b.textContent.includes("TP2"));
  const tp1Btn = tpBtns.find(b => b.textContent.includes("TP1"));
  assert(tp2Btn && tp1Btn, "expected TP2 and TP1 mode buttons");

  // Busy guard: a second click while the first POST is still in flight must be ignored.
  const beforeModePosts = posted.filter(p => p.url === "/cluster/mode").length;
  clusterModeDelayMs = 40;
  const pClick1 = tp2Btn.trigger("click");
  await tp1Btn.trigger("click");
  await pClick1;
  clusterModeDelayMs = 0;
  await new Promise(r => setTimeout(r, 25));
  const modePosts = posted.filter(p => p.url === "/cluster/mode");
  assert.strictEqual(modePosts.length, beforeModePosts + 1, "busy guard must drop overlapping mode clicks");
  const lastPost = modePosts[modePosts.length - 1];
  assert.strictEqual(lastPost.body.mode, "tp2");
  assert.strictEqual(lastPost.headers["Content-Type"], "application/json", "mode POST must send application/json Content-Type");
  assert.strictEqual(lastPost.headers.Authorization, "Bearer secret-token", "mode POST must send router API key Authorization header");

  // 401 opens key drawer and shows inline error; 400 shows server error text.
  clusterModeStatus = 401;
  await byId.get("overview-cluster-body").querySelectorAll(".tp-seg-btn")[1].trigger("click");
  await new Promise(r => setTimeout(r, 20));
  const err401 = byId.get("overview-cluster-body").querySelector(".cluster-mode-err");
  assert(err401 && err401.textContent.includes("401"), "401 mode response must display auth error");

  clusterModeStatus = 400;
  await byId.get("overview-cluster-body").querySelectorAll(".tp-seg-btn")[1].trigger("click");
  await new Promise(r => setTimeout(r, 20));
  const err400 = byId.get("overview-cluster-body").querySelector(".cluster-mode-err");
  assert(err400 && err400.textContent.includes("unsupported mode"), "400 mode response must display rejection detail");
  clusterModeStatus = 200;

  // Partial TP2 (2 configured pairs P12+P34, only P12 desired & formed) marks allocation partial instead of reached.
  clusterPayload.mode = "tp2";
  clusterPayload.switcher.mode = "tp2";
  clusterPayload.switcher.manual_mode = "tp2";
  clusterPayload.switcher.desired = ["P12"];
  clusterPayload.switcher.groups.P12.formed = true;
  clusterPayload.switcher.groups.P34.formed = false;
  clusterPayload.switcher.formed = [{ group: "P12", members: ["S1", "S2"], leader: "S1", N: 5 }];
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const partialTxt = byId.get("overview-cluster-body").querySelector(".tp-mode-live").textContent;
  assert.strictEqual(partialTxt, "Live TP2 + TP1×2 (partial TP2)", "expected partial TP2 indicator when second configured pair is unformed, got: " + partialTxt);

  // Single-configured-pair cluster (only P12 configured) with P12 formed reports reached without partial/unavailable.
  delete clusterPayload.switcher.groups.P34;
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const singlePairTxt = byId.get("overview-cluster-body").querySelector(".tp-mode-live").textContent;
  assert.strictEqual(singlePairTxt, "Live TP2 + TP1×2", "single-configured-pair cluster must report reached, got: " + singlePairTxt);

  // Pinning TP4 when desired has no size-4 group shows unavailable instead of infinite switching.
  clusterPayload.switcher.manual_mode = "tp4";
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const degTxt = byId.get("overview-cluster-body").querySelector(".tp-mode-live").textContent;
  assert(degTxt.includes("TP4 unavailable"), "expected TP4 unavailable when desired has no size-4 group, got: " + degTxt);

  // Isolated per-condition exclusion checks (kills !isDown-only mutants):
  // 1) Router down only (no layout borrow/drain)
  groupsOverride.S4.down = true;
  clusterPayload.mode = "tp2";
  clusterPayload.switcher.mode = "tp2";
  clusterPayload.switcher.manual_mode = "auto";
  clusterPayload.switcher.formed = [{ group: "P12", members: ["S1", "S2"], leader: "S1", N: 5 }];
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const downPairTxt = byId.get("overview-cluster-body").querySelector(".tp-mode-live").textContent;
  assert.strictEqual(downPairTxt, "Live TP2 + TP1×1", "down S4 must not be counted in solo TP1 count, got: " + downPairTxt);

  clusterPayload.mode = "tp1";
  clusterPayload.switcher.mode = "tp1";
  clusterPayload.switcher.formed = [];
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const downTp1Txt = byId.get("overview-cluster-body").querySelector(".tp-mode-live").textContent;
  assert.strictEqual(downTp1Txt, "Live TP1×3", "3 live TP1 nodes with 1 down must read Live TP1×3, got: " + downTp1Txt);
  delete groupsOverride.S4.down;

  // 2) Switcher-drained state only (down=false, layout.drained=false, g.state="drained")
  groupsOverride.S4.state = "drained";
  clusterPayload.layout = { S4: { borrowed: false, drained: false } };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  assert.strictEqual(
    byId.get("overview-cluster-body").querySelector(".tp-mode-live").textContent,
    "Live TP1×3",
    "g.state=drained alone must exclude S4 from live TP1 count"
  );

  // 3) g.state="borrowed" only (down=false, layout.borrowed=false)
  groupsOverride.S4.state = "borrowed";
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  assert.strictEqual(
    byId.get("overview-cluster-body").querySelector(".tp-mode-live").textContent,
    "Live TP1×3",
    "g.state=borrowed alone must exclude S4 from live TP1 count"
  );
  groupsOverride.S4.state = "serving";

  // 4) layout.borrowed only (down=false, g.state="serving")
  clusterPayload.layout = { S4: { borrowed: true, drained: false } };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  assert.strictEqual(
    byId.get("overview-cluster-body").querySelector(".tp-mode-live").textContent,
    "Live TP1×3",
    "layout.borrowed alone must exclude S4 from live TP1 count"
  );
  delete clusterPayload.layout;

  // 5) Four serving nodes with a sampler-only failure (metrics off, !g.down) must still read Live TP1×4.
  const prevBackendsHttpFail = backendsHttpFail;
  const prevBackendsOk = backendsOk;
  backendsHttpFail = false;
  backendsOk = false;
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  // Run a second tick so the stats render sees the updated lastBackends with ok:false.
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const nodeCardsTxt = byId.get("overview-nodes").textContent;
  assert(nodeCardsTxt.includes("metrics off"), "expected sampler-only failure to surface as metrics off, got: " + nodeCardsTxt);
  const samplerFailTp1Txt = byId.get("overview-cluster-body").querySelector(".tp-mode-live").textContent;
  assert.strictEqual(samplerFailTp1Txt, "Live TP1×4", "sampler-only failure must not drop a serving TP1 node, got: " + samplerFailTp1Txt);
  backendsOk = prevBackendsOk;
  backendsHttpFail = prevBackendsHttpFail;

  // When switcher is disabled, fall back to read-only rocker with 0 interactive buttons.
  clusterPayload.switcher.enabled = false;
  clusterPayload.switcher.available_modes = [];
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  assert.strictEqual(byId.get("overview-cluster-body").querySelectorAll(".tp-seg-btn").length, 0, "disabled switcher must not render interactive mode buttons");
  assert(byId.get("overview-cluster-body").querySelector(".tp-rocker"), "disabled switcher must render read-only rocker fallback");

  // 8) Overview Live & Recent Requests rows show time, live bytes_in (when backend sessions are stale/unavailable), honest TTFT/TTFB, admission-inclusive duration, and unknown-cache handling.
  const reqStream = byId.get("overview-req-stream");
  const liveRow = reqStream.querySelector(".is-live");
  assert(liveRow && liveRow.querySelector(".trace-toks").textContent === "8.0 KB", "live inflight row must display bytes_in size when sampler is unavailable, got: " + (liveRow && liveRow.querySelector(".trace-toks").textContent));
  const detNodes = reqStream.querySelectorAll("div.is-compact").map(r => r.querySelector("details.trace-details")).filter(Boolean);
  assert(detNodes.length >= 4, "expected all 4 completed rows to be expandable, got " + detNodes.length);
  const doneRow = detNodes[0];
  assert(doneRow.querySelector(".trace-time").textContent.includes(":"), "expected HH:MM:SS clock in trace-time");
  assert(doneRow.querySelector(".trace-speed").textContent.includes("t/s"), "expected decode tok/s in collapsed streaming row, got: " + doneRow.querySelector(".trace-speed").textContent);
  const doneMeta = doneRow.querySelector(".trace-meta-grid").textContent;
  assert(doneMeta.includes("TTFT 20ms") && doneMeta.includes("4.0 KB in / 1.0 KB out") && doneMeta.includes("pre ") && doneMeta.includes("40% cached"), "expected timing, size, cache%, and prefill speed in expanded meta drawer, got: " + doneMeta);
  const errRow = detNodes[1];
  assert.strictEqual(errRow.querySelector(".trace-toks").textContent, "64.0 KB", "expected byte size fallback on 0-token 503 row, got: " + errRow.querySelector(".trace-toks").textContent);
  assert(errRow.querySelector(".trace-meta-grid").textContent.includes("no backend reachable"), "expected failure reason in expanded 503 drawer");

  // Buffered JSON row (ttft_ms: null, ttfb_ms: 10000, cached_tokens: null): must NOT invent TTFT, prefill/decode speeds, or 0% cached.
  const bufRow = detNodes[2];
  assert.strictEqual(bufRow.querySelector(".trace-speed").textContent, "", "buffered JSON without ttft_ms must not fabricate tok/s, got: " + bufRow.querySelector(".trace-speed").textContent);
  const bufMeta = bufRow.querySelector(".trace-meta-grid").textContent;
  assert(bufMeta.includes("TTFB 10.00s") && !bufMeta.includes("TTFT"), "buffered JSON must label ttfb_ms as TTFB, not TTFT, got: " + bufMeta);
  assert(!bufMeta.includes("0% cached"), "unknown cached_tokens=null must not render 0% cached, got: " + bufMeta);
  assert(!bufMeta.includes("Speed"), "buffered JSON without ttft_ms must omit Speed row, got: " + bufMeta);

  // Held row (dur_ms: 1000, held_ms: 60000, ttft_ms: 120, cached_tokens: null): total duration includes admission wait (61.00s), decode speed still works, prefill & 0% cached omitted.
  const heldRow = detNodes[3];
  const heldLat = heldRow.querySelector(".trace-lat");
  assert.strictEqual(heldLat.textContent, "61.00s", "held row latency must include admission held_ms (61.00s), got: " + heldLat.textContent);
  const heldTitle = heldLat.getAttribute("title") || "";
  assert(heldTitle.includes("Total 61.00s") && heldTitle.includes("Held 60.00s") && heldTitle.includes("TTFT 120ms"), "held row tooltip must report Total, Held, and TTFT, got: " + heldTitle);
  assert(heldRow.querySelector(".trace-speed").textContent.includes("t/s"), "held streaming row must still compute decode tok/s from post-hold dur_ms - ttft_ms");
  const heldMeta = heldRow.querySelector(".trace-meta-grid").textContent;
  assert(heldMeta.includes("61.00s") && heldMeta.includes("held 60.00s") && !heldMeta.includes("0% cached") && !heldMeta.includes("pre "), "held row meta must include 61.00s total and omit 0% cached & prefill when cached_tokens is null, got: " + heldMeta);

  // Old recovery-held row (dur_ms=61000 already includes held_ms=60000, no total_ms, ts_end-ts_start=61s): must NOT double-count to 121s.
  const oldRecRow = detNodes[4];
  assert.strictEqual(oldRecRow.querySelector(".trace-lat").textContent, "61.00s", "old recovery-held row must not double-count held_ms, got: " + oldRecRow.querySelector(".trace-lat").textContent);

  // Partial token row (prompt_tokens=100, cached_tokens=null, completion_tokens=null): renders 100 → ? and neutral .tb-prompt bar (never .tb-pre or 100 → 0).
  const partRow = detNodes[5];
  assert.strictEqual(partRow.querySelector(".trace-toks").textContent, "100 → ?", "unknown completion_tokens must render ?, not 0, got: " + partRow.querySelector(".trace-toks").textContent);
  assert(partRow.querySelector(".tb-prompt") && !partRow.querySelector(".tb-pre"), "unknown cached_tokens must render neutral .tb-prompt bar, not prefill .tb-pre");

  // Queue pill must NOT report "0 queued" when sampler/admission telemetry is missing (backendsHttpFail=true, admission absent).
  const reqPillsUnknown = byId.get("overview-req-pills").textContent;
  assert(reqPillsUnknown.includes("queue —") && !reqPillsUnknown.includes("0 queued"), "missing queue telemetry must show queue —, not 0 queued, got: " + reqPillsUnknown);

  // With admission waiters=1 and recovery_waiters=1 (subset of waiters), queue pill must count 1, NOT 2.
  clusterPayload.admission = { holding: true, waiters: 1, recovery_waiters: 1 };
  clusterPayload.switcher.member_waiters = 0;
  clusterPayload.switcher.prompt_waiters = 0;
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const reqPillsHold = byId.get("overview-req-pills").textContent;
  assert(reqPillsHold.includes("1+ queued (hold:1)") && !reqPillsHold.includes("2 queued") && !reqPillsHold.includes("2+ queued"), "recovery_waiters subset must not be double-counted, got: " + reqPillsHold);

  // A backend marked down in router cooldown whose sampler still reports waiting=1 must still surface in queue pill.
  const prevBHttp = backendsHttpFail;
  const prevBOk = backendsOk;
  backendsHttpFail = false;
  backendsOk = true;
  backendS1Wait = 1;
  groupsOverride.S1.down = true;
  clusterPayload.layout = { S2: { borrowed: true }, S3: { borrowed: true }, S4: { borrowed: true } };
  clusterPayload.admission = { holding: false, waiters: 0, recovery_waiters: 0 };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const reqPillsCooldown = byId.get("overview-req-pills").textContent;
  assert(reqPillsCooldown.includes("1 queued (S1:1)"), "routing cooldown must not hide live sampler queue on S1, got: " + reqPillsCooldown);
  delete groupsOverride.S1.down;

  // TP4 formed group (S1 leader waiting=0, S2..S4 followers with state=drained and no standalone sampler) must quiet steady-state 0 queued without poisoning to "queue —".
  backendS1Wait = 0;
  delete clusterPayload.layout;
  groupsOverride.S2.state = "drained";
  groupsOverride.S3.state = "drained";
  groupsOverride.S4.state = "drained";
  clusterPayload.switcher.enabled = true;
  clusterPayload.switcher.formed = [{ group: "T4", members: ["S1", "S2", "S3", "S4"], leader: "S1", N: 4 }];
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const reqPillsTp4 = byId.get("overview-req-pills").textContent;
  assert(!reqPillsTp4.includes("queue —") && !reqPillsTp4.includes("queued"), "TP4 formed followers must not poison queue pill to unknown or show steady-state 0 queued, got: " + reqPillsTp4);

  // Grouped switcher waiters (member_waiters=1, prompt_waiters=1) must be counted even when admission.waiters=0.
  clusterPayload.switcher.member_waiters = 1;
  clusterPayload.switcher.prompt_waiters = 1;
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const reqPillsGrouped = byId.get("overview-req-pills").textContent;
  assert(reqPillsGrouped.includes("2 queued (hold:2)"), "grouped switcher member+prompt waiters must surface in queue pill, got: " + reqPillsGrouped);
  clusterPayload.switcher.member_waiters = 0;
  clusterPayload.switcher.prompt_waiters = 0;
  clusterPayload.switcher.enabled = false;

  // When /stats.json fails while /backends.json reports waiting=0, admission queue is unknown -> must show "queue —", NOT "0 queued".
  statsHttpFail = true;
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const reqPillsStatsFail = byId.get("overview-req-pills").textContent;
  assert(reqPillsStatsFail.includes("queue —") && !reqPillsStatsFail.includes("0 queued"), "failed /stats.json must show queue —, not 0 queued, got: " + reqPillsStatsFail);
  statsHttpFail = false;
  groupsOverride.S2.state = "serving";
  groupsOverride.S3.state = "serving";
  groupsOverride.S4.state = "serving";
  clusterPayload.switcher.formed = [];
  backendsHttpFail = prevBHttp;
  backendsOk = prevBOk;
  delete clusterPayload.admission;

  // 9) Failed Last KV transfer (e.g. mixed_build, 0 B) must NOT draw cyan RDMA edge or 3-part transfer bar.
  clusterPayload.rdma_pairs = [["S1", "S2"], ["S2", "S4"], ["S1", "S3"], ["S3", "S4"]];
  clusterPayload.peer_fetch = {
    enabled: true, rdma: 0, relay: 0, failed: 24,
    last: { src: "S4", dst: "S2", transport: "rdma", bytes: 0, stage_ms: { offer: null, transfer: null, attach: null, total: 1.0 }, outcome: "mixed_build" },
  };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const failSegs = byId.get("overview-cluster-body").querySelectorAll(".seg-part");
  assert.strictEqual(failSegs.length, 1, "failed Last KV must render 1 failure segment, not 3 transfer segments, got " + failSegs.length);
  assert(!String(failSegs[0].style || "").includes("#00c8ff"), "failed Last KV bar must not render cyan transfer segment");
  const meshFail = byId.get("overview-cluster-body").querySelector(".mesh-canvas");
  assert(!meshFail._drawStats.strokes.includes("#00c8ff"), "failed Last KV must not highlight RDMA mesh edge in cyan");

  // Successful Last KV transfer with stage timings renders all 3 phase segments and cyan mesh highlight.
  clusterPayload.peer_fetch.last = { src: "S4", dst: "S2", transport: "rdma", bytes: 8192, stage_ms: { offer: 1.0, transfer: 4.0, attach: 1.0, total: 6.0 }, outcome: "imported" };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const okSegs = byId.get("overview-cluster-body").querySelectorAll(".seg-part");
  assert.strictEqual(okSegs.length, 3, "successful Last KV with stage_ms must render 3 phase segments, got " + okSegs.length);
  const meshOk = byId.get("overview-cluster-body").querySelector(".mesh-canvas");
  assert(meshOk._drawStats.strokes.includes("#00c8ff"), "successful RDMA Last KV must highlight mesh edge in cyan");

  // 9b) Per-link RDMA port health colors healthy links subtly green and down links red.
  const prevDispEn = displayEnabled;
  displayEnabled = true;
  clusterPayload.rdma_links = 2;
  clusterPayload.rdma_link_specs = [
    { a: "studio1", a_dev: "rdma_en2", b: "studio2", b_dev: "rdma_en2" },
    { a: "studio2", a_dev: "rdma_en3", b: "studio4", b_dev: "rdma_en2" },
  ];
  groupsOverride.S1.box = "studio1";
  groupsOverride.S2.box = "studio2";
  groupsOverride.S4.box = "studio4";
  displayNodesOverride = [
    { name: "studio1", state: "live", source: "agent", age: 0, rdma_ports: { rdma_en2: "active" } },
    { name: "studio2", state: "live", source: "agent", age: 0, rdma_ports: { rdma_en2: "active", rdma_en3: "down" } },
    { name: "studio4", state: "idle", source: "agent", age: 0, rdma_ports: { rdma_en2: "down" } },
  ];
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const meshHealth = byId.get("overview-cluster-body").querySelector(".mesh-canvas");
  assert(meshHealth._drawStats.strokes.includes("rgba(0, 210, 125, 0.28)"), "healthy RDMA edge must stroke subtly green, got: " + JSON.stringify(meshHealth._drawStats.strokes));
  assert(meshHealth._drawStats.strokes.includes("rgba(255, 93, 93, 0.80)"), "down RDMA edge must stroke red, got: " + JSON.stringify(meshHealth._drawStats.strokes));
  assert(String(meshHealth.title || "").includes("S2↔S4: DOWN"), "mesh canvas tooltip must call out down link, got: " + meshHealth.title);
  const meshStatsTxt = byId.get("overview-cluster-body").textContent;
  assert(meshStatsTxt.includes("1/2 RDMA links (1 down)"), "cluster inline stats must show up/total and down count, got: " + meshStatsTxt);

  // 9c) Multi-wire RDMA pair renders parallel offset lanes + 2× badge with independent per-wire health.
  clusterPayload.rdma_links = 2;
  clusterPayload.rdma_link_specs = [
    { a: "studio1", a_dev: "rdma_en2", b: "studio2", b_dev: "rdma_en2", preferred: true },
    { a: "studio1", a_dev: "rdma_en4", b: "studio2", b_dev: "rdma_en13", preferred: false },
  ];
  displayNodesOverride = [
    { name: "studio1", state: "live", source: "agent", age: 0, rdma_ports: { rdma_en2: "active", rdma_en4: "down" } },
    { name: "studio2", state: "live", source: "agent", age: 0, rdma_ports: { rdma_en2: "active", rdma_en13: "down" } },
  ];
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const meshMulti = byId.get("overview-cluster-body").querySelector(".mesh-canvas");
  const mwLines = meshMulti._drawStats.lines.filter((l) => l.strokeStyle !== "#00c8ff");
  assert.strictEqual(mwLines.length, 2, "dual-wire pair must stroke 2 lines, got: " + JSON.stringify(mwLines));
  assert(
    Math.abs(mwLines[0].x1 - mwLines[1].x1) > 1 || Math.abs(mwLines[0].y1 - mwLines[1].y1) > 1,
    "dual-wire parallel lanes must be visually offset, got: " + JSON.stringify(mwLines),
  );
  assert(
    meshMulti._drawStats.fillTexts.some((t) => t.text === "2×"),
    "dual-wire pair must render 2× midpoint badge, got: " + JSON.stringify(meshMulti._drawStats.fillTexts),
  );
  assert(String(meshMulti.title || "").includes("rdma_en2↔rdma_en2") && String(meshMulti.title || "").includes("[preferred]"),
    "dual-wire tooltip must include device names and preferred tag, got: " + meshMulti.title);

  // 9d) Transfer pill arrow follows visual diagram flow (right-to-left renders S1←S2, vertical renders S1↓S3 / S3↑S1).
  clusterPayload.rdma_links = 2;
  clusterPayload.rdma_link_specs = [
    { a: "studio1", a_dev: "rdma_en2", b: "studio2", b_dev: "rdma_en2", preferred: true },
    { a: "studio1", a_dev: "rdma_en3", b: "studio3", b_dev: "rdma_en3", preferred: false },
  ];
  const prevPf = clusterPayload.peer_fetch;
  clusterPayload.peer_fetch = { last: { src: "S2", dst: "S1", outcome: "imported", transport: "rdma", mb_per_s: 733.3 } };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const meshRtl = byId.get("overview-cluster-body").querySelector(".mesh-canvas");
  assert(
    meshRtl._drawStats.fillTexts.some((t) => t.text.includes("S1←S2")),
    "right-to-left transfer S2->S1 must render S1←S2, got: " + JSON.stringify(meshRtl._drawStats.fillTexts),
  );
  clusterPayload.peer_fetch = { last: { src: "S1", dst: "S2", outcome: "imported", transport: "rdma", mb_per_s: 733.3 } };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const meshLtr = byId.get("overview-cluster-body").querySelector(".mesh-canvas");
  assert(
    meshLtr._drawStats.fillTexts.some((t) => t.text.includes("S1→S2")),
    "left-to-right transfer S1->S2 must render S1→S2, got: " + JSON.stringify(meshLtr._drawStats.fillTexts),
  );
  clusterPayload.peer_fetch = { last: { src: "S3", dst: "S1", outcome: "imported", transport: "rdma", mb_per_s: 500.0 } };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const meshUp = byId.get("overview-cluster-body").querySelector(".mesh-canvas");
  assert(
    meshUp._drawStats.fillTexts.some((t) => t.text.includes("S3↑S1")),
    "bottom-to-top transfer S3->S1 must render S3↑S1, got: " + JSON.stringify(meshUp._drawStats.fillTexts),
  );
  clusterPayload.peer_fetch = prevPf;
  displayNodesOverride = null;
  displayEnabled = prevDispEn;
  delete clusterPayload.rdma_link_specs;

  // 10) Leased/borrowed offline Studio renders amber LEASED card with lessee instead of red DOWN/OFF.
  groupsOverride.S4.state = "down";
  groupsOverride.S4.down = true;
  groupsOverride.S4.last_error = "connect: Connection refused";
  clusterPayload.layout = {
    S4: { borrowed: true, drained: true, phase: "stopped", start: Math.floor(Date.now() / 1000) - 600, max_s: 3600, holder: 13049, hold: "borrow-studio4", lessee: "sprint-lease" },
  };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const nodesTxt = byId.get("overview-nodes").textContent;
  assert(nodesTxt.includes("LEASED"), "borrowed offline studio must render LEASED badge, got: " + nodesTxt);
  assert(nodesTxt.includes("sprint-lease"), "borrowed studio must show lessee name, got: " + nodesTxt);
  assert(!nodesTxt.includes("Connection refused"), "borrowed studio must not show raw connection refused error, got: " + nodesTxt);
  delete clusterPayload.layout;
  groupsOverride.S4.state = "serving";
  groupsOverride.S4.down = false;
  delete groupsOverride.S4.last_error;

  // 11) Requested and active models appear in Overview Live & Recent Requests, Requests tab tables, Backends tab, and Overview Studio node cards (including TP follower inheritance and client fallback).
  backendsHttpFail = false;
  backendsOk = true;
  backendS1Sessions = [{ model: "DeepSeek-V4.1-Flash-1017-Sushi-STQ-2.7bpw", phase: "decode", context_tokens: 2048, cached_tokens: 1500, generated_tokens: 120, client: "" }];
  inflightOverride = [
    { id: "live-1", ts_start: 999, age_s: 1.0, method: "POST", path: "/v1/messages", model: "claude-opus-4-6", bytes_in: 8192, group: "S1", client: "10.0.0.9", ua: "claude-cli", key: "abc" },
    { id: "live-2", ts_start: 999, age_s: 0.5, method: "POST", path: "/v1/chat/completions", model: "claude-opus-4-6", bytes_in: 4096, group: "S1", client: "10.0.0.9", ua: "claude-cli", key: "def" },
  ];
  clusterPayload.switcher.enabled = true;
  clusterPayload.switcher.formed = [{ group: "P12", members: ["S1", "S2"], leader: "S1", N: 2 }];
  intervalCb();
  await new Promise(r => setTimeout(r, 30));

  // Overview Live & Recent Requests rows display requested models directly on the trace line.
  const ovLiveModels = byId.get("overview-req-stream").querySelectorAll(".is-live").map(r => r.querySelector(".trace-model").textContent);
  assert.strictEqual(ovLiveModels[0], "claude-opus-4-6", "overview live row must show requested model, got: " + ovLiveModels);
  const ovDoneModels = byId.get("overview-req-stream").querySelectorAll(".is-compact").map(r => r.querySelector(".trace-model")).filter(Boolean).map(n => n.textContent);
  assert.strictEqual(ovDoneModels[0], "ds4.1", "overview completed row must show requested model on summary line, got: " + ovDoneModels);

  // Requests tab router & direct tables include Model column with requested models.
  await showTab("requests");
  const reqHeaders = byId.get("req-router-table").querySelectorAll("th").map(n => n.textContent);
  assert(reqHeaders.includes("Model"), "Requests table must include Model column, got: " + reqHeaders.join(", "));
  const reqModels = byId.get("req-router-table").querySelectorAll("td.req-model").map(n => n.textContent);
  assert(reqModels.includes("claude-opus-4-6") && reqModels.includes("ds4.1"), "Requests table must render requested models, got: " + reqModels.join(", "));
  const directModels = byId.get("req-direct-container").querySelectorAll("td.req-model").map(n => n.textContent);
  assert(directModels.includes("direct-model-1"), "Direct requests table must render model column, got: " + directModels.join(", "));

  // Backends tab shows backend model and session model column.
  await showTab("backends");
  const sessHeaders = byId.get("backends-sessions-table").querySelectorAll("th").map(n => n.textContent);
  assert(sessHeaders.includes("Model"), "Backends active sessions table must include Model column, got: " + sessHeaders.join(", "));
  assert(byId.get("backends-cards").textContent.includes("DeepSeek-V4.1-Flash-1017-Sushi-STQ-2.7bpw"), "Backends card must show backend model");

  await showTab("overview");
  // Overview node cards show requested model on leader (and tooltip includes loaded model), inherit onto TP follower S2, and fall back to inflight client when session.client is empty.
  const nodeCards = byId.get("overview-nodes").querySelectorAll("article.node-card");
  assert(nodeCards.length >= 2, "expected S1 and S2 node cards");
  const s1Card = nodeCards[0];
  const s2Card = nodeCards[1];
  const s1ModelEl = s1Card.querySelector(".node-model");
  assert.strictEqual(s1ModelEl.textContent, "claude-opus-4-6", "S1 card must show requested inflight model, got: " + s1ModelEl.textContent);
  assert((s1ModelEl.getAttribute("title") || "").includes("Loaded: DeepSeek-V4.1-Flash-1017-Sushi-STQ-2.7bpw"), "S1 model tooltip must include loaded backend model when different");
  assert.strictEqual(s1Card.querySelector(".node-client").textContent, "claude-cli ×2", "S1 footer must fall back to inflight request client when session.client is empty");
  assert.strictEqual(s2Card.querySelector(".node-model").textContent, "claude-opus-4-6", "TP follower S2 must inherit leader requested model");

  // When inflight is empty, S1 node card falls back to active session / loaded backend model.
  inflightOverride = [];
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const s1AfterIdleReq = byId.get("overview-nodes").querySelectorAll("article.node-card")[0].querySelector(".node-model");
  assert.strictEqual(s1AfterIdleReq.textContent, "DeepSeek-V4.1-Flash-1017-Sushi-STQ-2.7bpw", "S1 card must fall back to active session / loaded backend model when inflight is empty, got: " + s1AfterIdleReq.textContent);

  // 12) Full-width Active Requests table (Requests tab) + Generation speed area & Prompt speed lollipop charts (Overview).
  // 12a) Without memory_bytes on any session, Memory column is cleanly hidden; no Cancel button is rendered.
  inflightOverride = [
    {
      id: "req-abc123",
      ts_start: 990,
      age_s: 110.0,
      method: "POST",
      path: "/v1/messages",
      phase: "generating",
      model: "claude-opus-4-6",
      bytes_in: 16384,
      max_tokens: 256000,
      generated_tokens: 2853,
      decode_tps: 32.5,
      group: "S1",
      client: "10.0.0.9",
      ua: "claude-cli",
      key: "abc",
    },
  ];
  backendS1Sessions = [
    {
      id: "1675",
      router_id: "req-abc123",
      model: "DeepSeek-V4.1-Flash",
      phase: "decode",
      context_tokens: 215513,
      cached_tokens: 212167,
      generated_tokens: 2853,
      max_context: 1000000,
      max_tokens: 256000,
      speed_tps: 32.5,
      client: "claude-cli",
    },
    {
      id: "1679",
      model: "DeepSeek-V4.1-Flash",
      phase: "prefill",
      context_tokens: 64000,
      cached_tokens: 32000,
      generated_tokens: 0,
      client: "direct-bench",
    },
  ];
  intervalCb();
  await new Promise(r => setTimeout(r, 30));

  await showTab("requests");
  const arTbl = byId.get("req-active-table");
  const arHeadersNoMem = arTbl.querySelectorAll("th").map(n => n.textContent);
  assert(!arHeadersNoMem.includes("Memory"), "Memory column must stay hidden when no active request reports memory_bytes, got: " + arHeadersNoMem.join(", "));
  assert(!arHeadersNoMem.includes("Cancel"), "Cancel column must not be rendered");
  assert.strictEqual(byId.get("req-active-pill").textContent, "2 running", "Active requests pill must count fused router + direct sessions");
  const arRows = arTbl.querySelectorAll("tr.ar-row");
  assert.strictEqual(arRows.length, 2, "expected 1 fused router row + 1 direct session row, got " + arRows.length);
  const arTxt0 = arRows[0].textContent;
  assert(arTxt0.includes("1675") && arTxt0.includes("Generating") && arTxt0.includes("215,513") && arTxt0.includes("1.00M") && arTxt0.includes("212,167") && arTxt0.includes("2,853") && arTxt0.includes("32.5 tok/s"), "fused Active Requests row missing expected fields: " + arTxt0);
  assert(arRows[0].querySelector(".ar-seg-reused") && arRows[0].querySelector(".ar-seg-new") && arRows[0].querySelector(".ar-seg-gen"), "Active Requests row must render reused/new/generated segments");
  assert(arRows[1].textContent.includes("direct") && arRows[1].textContent.includes("Prefilling"), "unmatched backend session must appear with direct tag and Prefilling step: " + arRows[1].textContent);
  await showTab("overview");
  // Overview compact live row renders as a 2-line expandable card (prompt preview tucked inside details) with fused segments and live speed.
  const ovFusedLive = byId.get("overview-req-stream").querySelector(".is-live");
  assert(ovFusedLive && ovFusedLive.querySelector(".live-card") && ovFusedLive.querySelector("details.trace-details"), "overview fused live row must render as expandable 2-line card");
  assert(!ovFusedLive.querySelector(".trace-tail"), "live prompt preview must be tucked inside details rather than inline .trace-tail");
  assert(ovFusedLive.querySelector(".tb-reused") && ovFusedLive.querySelector(".tb-new") && ovFusedLive.querySelector(".tb-gen"), "overview fused live row must render real reused/new/generated segments");
  assert(ovFusedLive.querySelector(".trace-speed").textContent.includes("t/s"), "overview fused live row must show live speed, got: " + ovFusedLive.querySelector(".trace-speed").textContent);

  // 12b) When a session reports memory_bytes, Memory column appears with MiB formatting.
  backendS1Sessions[0].memory_bytes = Math.round(484.3 * 1024 * 1024);
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  await showTab("requests");
  const arHeadersWithMem = arTbl.querySelectorAll("th").map(n => n.textContent);
  assert(arHeadersWithMem.includes("Memory"), "Memory column must appear when memory_bytes is reported, got: " + arHeadersWithMem.join(", "));
  assert(arTbl.textContent.includes("484.3 MiB"), "Memory cell must format MiB cleanly, got: " + arTbl.textContent);

  await showTab("overview");

  // 12c) Overview Generation speed area chart (Aggregate + Per Node toggle) and Prompt speed lollipop chart.
  const genCanvas = byId.get("overview-gen-canvas");
  const preCanvas = byId.get("overview-pre-canvas");
  assert(byId.get("overview-gen-pill").textContent.includes("tok/s"), "Generation speed pill must render live tok/s, got: " + byId.get("overview-gen-pill").textContent);
  assert(genCanvas._drawStats.stroke > 0, "Generation speed canvas must draw grid and series");
  // Generation speed Y-axis must NOT multiply 1Hz samples by 3x (max sample ~92.5 tok/s -> ceiling <= 125, never 250+).
  const genAxisLabels = genCanvas._drawStats.fillTexts.map(t => t.text);
  const genAxisTop = Number(genAxisLabels[0]);
  assert(Number.isFinite(genAxisTop) && genAxisTop > 0 && genAxisTop <= 125, "Generation speed Y-axis must not triple-sum 1Hz samples into 3s buckets, got: " + genAxisLabels.join(", "));
  assert(byId.get("overview-pre-pill").textContent.includes("tok/s"), "Prompt speed lollipop pill must render average tok/s from finished requests, got: " + byId.get("overview-pre-pill").textContent);
  assert(preCanvas._drawStats.stroke > 0, "Prompt speed lollipop canvas must draw stems and markers");
  // Prompt speed Y-axis must never turn 10k into "1k" when trimming trailing decimal zeros.
  const preAxisLabels = preCanvas._drawStats.fillTexts.map(t => t.text);
  assert(!preAxisLabels.some((lbl, idx) => idx === 0 && lbl === "1k" && preAxisLabels.includes("7.5k")), "Prompt speed Y-axis must format 10000 as 10k, not 1k: " + preAxisLabels.join(", "));

  // Toggle Generation speed to Per Node mode and verify per-node legend reveals.
  const nodeModeBtn = bodyEl.querySelector(".seg-btn[data-gen-mode=node]");
  assert(nodeModeBtn, "expected Per Node toggle button");
  byId.get("overview-gen-mode").listeners.click[0]({ target: nodeModeBtn });
  assert(!byId.get("overview-gen-legend").hidden, "Per Node mode must reveal per-node legend");
  assert(byId.get("overview-gen-legend").textContent.includes("S1"), "Per Node legend must list active nodes, got: " + byId.get("overview-gen-legend").textContent);

  // 13) DeepSeek shortener renders DS41-1214 and an open Live preview stays open when the request finishes and moves to Recent.
  inflightOverride = [
    {
      id: "transition-req-1",
      ts_start: 995,
      age_s: 4.0,
      method: "POST",
      path: "/v1/chat/completions",
      phase: "generating",
      model: "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw",
      bytes_in: 4096,
      generated_tokens: 40,
      decode_tps: 80.0,
      group: "S1",
      client: "10.0.0.9",
      ua: "omp/19.6.1",
      key: "tr1",
      prompt_tail: "live prompt preview text",
    },
  ];
  backendS1Sessions = [];
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const trLiveRow = byId.get("overview-req-stream").querySelector(".is-live");
  assert(trLiveRow, "expected live transition row");
  assert.strictEqual(trLiveRow.querySelector(".trace-model").textContent, "DS41-1214", "DeepSeek model must shorten to DS41-1214, got: " + trLiveRow.querySelector(".trace-model").textContent);
  const trLiveDet = trLiveRow.querySelector("details[data-tail]");
  assert.strictEqual(trLiveDet.dataset.tail, "ov:transition-req-1", "live row must share ov:<id> tail key with completed rows");
  trLiveDet.open = true;
  await trLiveDet.trigger("toggle");

  // Refresh while still live -> preview stays open.
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  assert.strictEqual(byId.get("overview-req-stream").querySelector(".is-live").querySelector("details[data-tail]").open, true, "open live preview must stay open across polls");

  // 14) RGL grid initializes 5 panels, full-width toggle expands requests to 12 cols + wide mode, lock & reset work.
  const rglGrid = byId.get("overview-rgl-grid");
  const reqPanel = byId.get("overview-panel-requests");
  const wideBtn = byId.get("overview-req-wide-btn");
  const lockBtn = byId.get("overview-rgl-lock");
  const resetBtn = byId.get("overview-rgl-reset");
  assert(rglGrid && reqPanel && wideBtn && lockBtn && resetBtn, "expected RGL grid and controls");
  assert.strictEqual(rglGrid.classList.contains("is-rgl-ready"), true, "RGL grid must initialize with react-grid-layout/core");
  assert.strictEqual(reqPanel.classList.contains("is-wide-panel"), false, "default 6-col requests panel must not be wide");
  await wideBtn.trigger("click");
  assert.strictEqual(reqPanel.classList.contains("is-wide-panel"), true, "clicking wide toggle must expand requests to 12-col wide mode");
  assert.strictEqual(wideBtn.getAttribute("aria-pressed"), "true");
  await wideBtn.trigger("click");
  assert.strictEqual(reqPanel.classList.contains("is-wide-panel"), false, "second click must restore split layout");
  assert.strictEqual(wideBtn.getAttribute("aria-pressed"), "false");
  await lockBtn.trigger("click");
  assert.strictEqual(rglGrid.classList.contains("is-locked"), true, "lock button must lock RGL grid");
  await lockBtn.trigger("click");
  assert.strictEqual(rglGrid.classList.contains("is-locked"), false, "second click must unlock RGL grid");
  await resetBtn.trigger("click");
  assert.strictEqual(reqPanel.classList.contains("is-wide-panel"), false, "reset must restore default layout");

  // 15) Follow conversation tickbox closes expanded view on completion and auto-opens first continuation on fork; LIVE & RECENT headers have underlined title classes.
  const secHeads = byId.get("overview-req-stream").querySelectorAll(".req-sec-head");
  assert(secHeads.some(h => h.classList.contains("is-live-head") && h.querySelector(".req-sec-title")), "LIVE section header must have underlined title");
  assert(secHeads.some(h => h.classList.contains("is-recent-head") && h.querySelector(".req-sec-title")), "RECENT section header must have underlined title");

  inflightOverride = [
    {
      id: "follow-turn-1",
      ts_start: 1001,
      age_s: 2.0,
      method: "POST",
      path: "/v1/chat/completions",
      phase: "generating",
      model: "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw",
      bytes_in: 4096,
      generated_tokens: 20,
      decode_tps: 75.0,
      group: "S1",
      client: "10.0.0.9",
      ua: "omp/19.6.1",
      key: "conv-follow-key",
      prompt_tail: "turn 1 prompt",
    },
  ];
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const f1Row = byId.get("overview-req-stream").querySelector(".is-live");
  const f1Det = f1Row.querySelector("details[data-tail]");
  f1Det.open = true;
  await f1Det.trigger("toggle");
  const f1Cb = f1Det.querySelector("input.follow-cb");
  assert(f1Cb, "expanded request with conversation key must render Follow conversation checkbox");
  f1Cb.checked = true;
  await f1Cb.trigger("change");
  assert.strictEqual(byId.get("overview-follow-pill").hidden, false, "Follow pill must appear when following");

  // Turn 1 completes -> moves out of inflight -> its expanded view must auto-close and pill shows waiting.
  inflightOverride = [];
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  assert(byId.get("overview-follow-pill").textContent.includes("waiting"), "Follow pill must indicate waiting between turns, got: " + byId.get("overview-follow-pill").textContent);

  // Conversation forks into two concurrent continuations with the same shared-cache key -> pick the FIRST one (earliest ts_start) and auto-open it!
  inflightOverride = [
    {
      id: "follow-turn-2b",
      ts_start: 1012,
      age_s: 0.5,
      method: "POST",
      path: "/v1/chat/completions",
      phase: "generating",
      model: "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw",
      bytes_in: 4096,
      generated_tokens: 5,
      decode_tps: 70.0,
      group: "S2",
      client: "10.0.0.9",
      ua: "omp/19.6.1",
      key: "conv-follow-key",
      prompt_tail: "fork branch 2",
    },
    {
      id: "follow-turn-2a",
      ts_start: 1010,
      age_s: 1.5,
      method: "POST",
      path: "/v1/chat/completions",
      phase: "generating",
      model: "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw",
      bytes_in: 4096,
      generated_tokens: 15,
      decode_tps: 80.0,
      group: "S1",
      client: "10.0.0.9",
      ua: "omp/19.6.1",
      key: "conv-follow-key",
      prompt_tail: "fork branch 1 (earliest)",
    },
  ];
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const forkLiveDets = byId.get("overview-req-stream").querySelectorAll(".is-live").map(r => r.querySelector("details[data-tail]"));
  const det2a = forkLiveDets.find(d => d.dataset.tail === "ov:follow-turn-2a");
  const det2b = forkLiveDets.find(d => d.dataset.tail === "ov:follow-turn-2b");
  assert(det2a && det2a.open === true, "earliest forked continuation (follow-turn-2a) must auto-open");
  assert(det2b && det2b.open === false, "second forked continuation (follow-turn-2b) must remain closed");
  assert(det2a.querySelector(".trace-meta-grid").querySelector("input.follow-cb"), "Follow checkbox must sit inline inside .trace-meta-grid");
  assert(!det2a.querySelector(".follow-bar"), "Follow control must not consume a separate full-width .follow-bar row");

  // 16) Prefilling live row renders "Prefilling M/N" inside the step box from session/backend prefill progress.
  inflightOverride = [
    {
      id: "pre-1",
      ts_start: 1020,
      age_s: 1.2,
      method: "POST",
      path: "/v1/chat/completions",
      phase: "prefilling",
      model: "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw",
      bytes_in: 32768,
      group: "S1",
      client: "10.0.0.9",
      ua: "omp/19.6.1",
      key: "pre-k",
    },
  ];
  backendS1Sessions = [
    {
      id: "201",
      router_id: "pre-1",
      model: "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw",
      phase: "prefill",
      context_tokens: 60000,
      cached_tokens: 12000,
      generated_tokens: 0,
      prefill_done: 12400,
      prefill_total: 48000,
    },
  ];
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const preStepOv = byId.get("overview-req-stream").querySelector(".is-live").querySelector(".trace-step");
  assert.strictEqual(preStepOv.textContent, "Prefilling 12.4K/48.0K", "overview prefill step box must display M/N, got: " + preStepOv.textContent);
  await showTab("requests");
  const preStepAr = byId.get("req-active-table").querySelector(".ar-step-pill");
  assert.strictEqual(preStepAr.textContent, "Prefilling 12.4K/48.0K", "active requests table prefill pill must display M/N, got: " + preStepAr.textContent);

  await showTab("overview");
  // Idle cached sessions from mlx-serve (phase: "cached") must NOT hijack a prefilling request's phase;
  // when backend reports 0 active prefills and no prefill gauges, do NOT fabricate fake "0/N" from prompt_tokens_est,
  // and after >= 2s switch from "Prefilling" to "Waiting" with a muted bar instead of a solid orange bar.
  backendS1Sessions = [
    {
      id: "99",
      model: "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw",
      phase: "cached",
      context_tokens: 100000,
      cached_tokens: 100000,
      generated_tokens: 0,
    },
  ];
  inflightOverride[0].prompt_tokens_est = 8200;
  inflightOverride[0].age_s = 1.2;
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const preCachedEarlyRow = byId.get("overview-req-stream").querySelector(".is-live");
  const preCachedEarly = preCachedEarlyRow.querySelector(".trace-step");
  assert.strictEqual(preCachedEarly.textContent, "Prefilling", "early prefill without backend gauges must not fabricate 0/N, got: " + preCachedEarly.textContent);
  assert(!preCachedEarlyRow.querySelector(".tb-new"), "early prefill with unknown cached_tokens must not flash solid orange full-prefill bar");
  assert(preCachedEarlyRow.querySelector(".tb-live"), "early prefill with unknown cached_tokens must paint muted indeterminate bar");

  // Exact prompt_tokens with unknown cached_tokens (null) must still paint muted bar until cache hit/miss is known.
  inflightOverride[0].prompt_tokens_est = undefined;
  inflightOverride[0].prompt_tokens = 250000;
  inflightOverride[0].cached_tokens = undefined;
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const preUnknownExactRow = byId.get("overview-req-stream").querySelector(".is-live");
  assert(!preUnknownExactRow.querySelector(".tb-new"), "exact prompt_tokens with unknown cached_tokens must not flash solid orange bar");
  assert(preUnknownExactRow.querySelector(".tb-live"), "exact prompt_tokens with unknown cached_tokens must paint muted indeterminate bar");
  inflightOverride[0].prompt_tokens = undefined;
  inflightOverride[0].prompt_tokens_est = 8200;

  // Two concurrent inflight requests on the same node must NOT both copy the backend's aggregate prefill gauge.
  backendS1Prefilling = 1;
  backendS1PreLive = 137200;
  backendS1PreExp = 369900;
  inflightOverride = [
    { id: "multi-pre-1", ts_start: 1020, age_s: 5, method: "POST", path: "/v1/chat/completions", phase: "prefilling", group: "S1", client: "10.0.0.1", ua: "omp", key: "mk1", prompt_tokens_est: 248900 },
    { id: "multi-pre-2", ts_start: 1021, age_s: 4, method: "POST", path: "/v1/chat/completions", phase: "prefilling", group: "S1", client: "10.0.0.2", ua: "omp", key: "mk2", prompt_tokens_est: 50000 },
  ];
  backendS1Sessions = [];
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const multiSteps = byId.get("overview-req-stream").querySelectorAll(".is-live").map(r => r.querySelector(".trace-step").textContent);
  assert.deepStrictEqual(multiSteps, ["Waiting", "Waiting"], "concurrent unmatched inflight rows must not clone backend-wide prefill gauge or claim Prefilling, got: " + JSON.stringify(multiSteps));
  backendS1Prefilling = 0;
  backendS1PreLive = null;
  backendS1PreExp = null;
  inflightOverride = [
    { id: "pre-1", ts_start: 1020, age_s: 13.3, method: "POST", path: "/v1/chat/completions", phase: "prefilling", group: "S1", client: "10.0.0.1", ua: "omp", key: "pk1", prompt_tokens_est: 8200 },
  ];
  backendS1Sessions = [
    { id: "99", model: "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw", phase: "cached", context_tokens: 100000, cached_tokens: 100000, generated_tokens: 0 },
  ];

  inflightOverride[0].age_s = 13.3;
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const stalledLiveRow = byId.get("overview-req-stream").querySelector(".is-live");
  const stalledStep = stalledLiveRow.querySelector(".trace-step");
  assert.strictEqual(stalledStep.textContent, "Waiting", "stalled prefill (>=2s with 0 active prefills on backend) must show Waiting, got: " + stalledStep.textContent);
  assert(!stalledLiveRow.querySelector(".tb-new"), "stalled Waiting row with approx tokens must not paint solid orange prefill bar");
  assert(stalledLiveRow.querySelector(".tb-live"), "stalled Waiting row must paint muted indeterminate bar");

  // 17) Generating live row shows fixed-width "Generating N tok" (with monospace .step-num) and smart conversation label (repo + conv_title + turns) renders in wide mode.
  inflightOverride = [
    {
      id: "gen-label-1",
      ts_start: 1025,
      age_s: 12.0,
      method: "POST",
      path: "/v1/chat/completions",
      phase: "generating",
      model: "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw",
      bytes_in: 32768,
      generated_tokens: 2540,
      decode_tps: 98.5,
      group: "S3",
      client: "10.0.0.9",
      ua: "omp/19.6.1",
      key: "smart-k",
      repo: "mlx-router",
      conv_title: "Add smart conversation labels in full-width mode",
      turns: 14,
    },
  ];
  backendS1Sessions = [];
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const genStepOv = byId.get("overview-req-stream").querySelector(".is-live").querySelector(".trace-step");
  assert.strictEqual(genStepOv.textContent, "Generating 2.5K tok", "generating step pill must display N tok, got: " + genStepOv.textContent);
  assert(genStepOv.querySelector(".step-num"), "generating pill must render fixed-width monospace .step-num");
  const liveConvTxt = byId.get("overview-req-stream").querySelector(".is-live").querySelector(".live-conv").textContent;
  assert(liveConvTxt.includes("mlx-router") && liveConvTxt.includes("Add smart conversation labels") && liveConvTxt.includes("14t"), "live row must render repo, conv_title, and turns: " + liveConvTxt);

  // 17b) Multi-turn last_prompt renders alongside conv_title with separator, updates on newer turn, and carries into recent rows.
  inflightOverride = [
    {
      id: "gen-label-2",
      ts_start: 1030,
      age_s: 4.0,
      method: "POST",
      path: "/v1/chat/completions",
      phase: "generating",
      model: "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw",
      bytes_in: 40960,
      generated_tokens: 120,
      decode_tps: 96.0,
      group: "S3",
      client: "10.0.0.9",
      ua: "omp/19.6.1",
      key: "smart-k",
      repo: "mlx-router",
      conv_title: "Add smart conversation labels in full-width mode",
      last_prompt: "Now show the latest user prompt",
      turns: 18,
    },
  ];
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const liveRow2 = byId.get("overview-req-stream").querySelector(".is-live");
  const liveConv2 = liveRow2.querySelector(".live-conv");
  assert(liveConv2.querySelector(".conv-session").textContent.includes("Add smart conversation labels"), "multi-turn live row must show .conv-session");
  assert.strictEqual(liveConv2.querySelector(".conv-sep").textContent, "›", "multi-turn live row must show › separator");
  assert.strictEqual(liveConv2.querySelector(".conv-last-prompt").textContent, "Now show the latest user prompt", "multi-turn live row must show .conv-last-prompt");
  assert(liveConv2.getAttribute("title").includes("Session: Add smart conversation labels") && liveConv2.getAttribute("title").includes("Prompt: Now show the latest user prompt"), "tooltip must include both Session and Prompt");
  const liveMeta2 = liveRow2.querySelector(".trace-meta-grid").textContent;
  assert(liveMeta2.includes("Session") && liveMeta2.includes("Prompt"), "live meta grid must show Session and Prompt when last_prompt is present: " + liveMeta2);

  inflightOverride = [
    {
      id: "gen-label-2",
      ts_start: 1030,
      age_s: 6.0,
      method: "POST",
      path: "/v1/chat/completions",
      phase: "generating",
      model: "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw",
      bytes_in: 45056,
      generated_tokens: 240,
      decode_tps: 97.0,
      group: "S3",
      client: "10.0.0.9",
      ua: "omp/19.6.1",
      key: "smart-k",
      repo: "mlx-router",
      conv_title: "Add smart conversation labels in full-width mode",
      last_prompt: "Verify narrow and wide CSS hiding rules",
      turns: 20,
    },
  ];
  recentRequestsOverride = [
    {
      id: "rec-label-2",
      ts_start: 1020,
      ts_end: 1028,
      method: "POST",
      path: "/v1/chat/completions",
      status: 200,
      group: "S3",
      client: "10.0.0.9",
      ua: "omp/19.6.1",
      key: "smart-k",
      repo: "mlx-router",
      conv_title: "Add smart conversation labels in full-width mode",
      last_prompt: "Verify narrow and wide CSS hiding rules",
      turns: 20,
      prompt_tokens: 4000,
      completion_tokens: 120,
    },
  ];
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const liveConv3 = byId.get("overview-req-stream").querySelector(".is-live").querySelector(".live-conv");
  assert.strictEqual(liveConv3.querySelector(".conv-last-prompt").textContent, "Verify narrow and wide CSS hiding rules", "live row must update .conv-last-prompt on newer turn");
  const traceConv3 = byId.get("overview-req-stream").querySelector(".is-compact").querySelector(".trace-conv");
  assert(traceConv3 && traceConv3.querySelector(".conv-session").textContent.includes("Add smart conversation labels") && traceConv3.querySelector(".conv-last-prompt").textContent === "Verify narrow and wide CSS hiding rules", "recent row must render both conv_title and last_prompt");
  recentRequestsOverride = null;

  // 18) Studio node card aligns host memory % & GB (with breakdown tooltip) and surfaces sidecar badge + loaded model chip.
  displayEnabled = true;
  displayS1MemPct = 93;
  backendS1MemGb = 64.5;
  sidecarPayload = {
    enabled: true,
    models: ["dust-research-v1-9b-mlx"],
    primary_model: "DeepSeek-V4.1-Flash-1214-Sushi-STQ-2.7bpw",
    idle_reclaim_s: 60.0,
    boxes: {
      S1: {
        owner: "sidecar",
        sidecar_inflight: 0,
        loaded_models: ["dust-research-v1-9b-mlx"],
        idle_s: 12.4,
        last_error: null,
      },
    },
  };
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const scCard = byId.get("overview-nodes").querySelector(".node-card");
  assert(scCard, "expected S1 node card");
  const scBadge = scCard.querySelector(".st-sidecar");
  assert(scBadge && scBadge.textContent === "Sidecar", "node card must render Sidecar badge when sidecar owns/loads models; card=" + scCard.textContent);
  assert(scCard.classList.contains("is-sidecar") && !scCard.classList.contains("is-degraded"),
    "sidecar node card must wear is-sidecar accent without is-degraded");
  const scTag = scCard.querySelector(".node-sidecar-tag");
  assert(scTag && scTag.textContent.includes("dust-research-v1-9b"), "node card must render sidecar model chip, got: " + (scTag && scTag.textContent));
  const memRows = scCard.querySelectorAll(".hw-row");
  const memRow = memRows[2];
  assert(memRow && memRow.textContent.includes("93%") && memRow.textContent.includes("119G"), "M row must show consistent host RAM % and GB (93% of 128G = 119G), got: " + (memRow && memRow.textContent));
  const memTitle = memRow.getAttribute("title") || "";
  assert(memTitle.includes("Host RAM: 119 / 128 GB") && memTitle.includes("Primary engine: 65 GB") && memTitle.includes("dust-research-v1-9b-mlx"), "M row tooltip must break down host vs primary vs sidecar RAM, got: " + memTitle);

  sidecarPayload = null;
  inflightOverride = null;

  // 19) Latch lease controls appear only when cluster.lease_enabled is true and submit acquire/release payloads.
  assert(!byId.get("overview-nodes").querySelector(".node-lease-btn"), "lease button must stay hidden when lease_enabled is false");
  clusterPayload.lease_enabled = true;
  clusterPayload.layout = {};
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const leaseBtns = byId.get("overview-nodes").querySelectorAll(".node-lease-btn");
  assert(leaseBtns.length >= 1, "expected Lease button on node cards when lease_enabled is true");
  await leaseBtns[0].trigger("click");
  await new Promise(r => setTimeout(r, 15));
  const leaseForm = byId.get("overview-nodes").querySelector(".node-lease-form");
  assert(leaseForm, "clicking Lease must open inline lease form");
  assert(!leaseForm.textContent.includes("Unloads sushi & sidecar"), "verbose inline lease disclaimer must be removed");
  const leaseActions = leaseForm.querySelector(".node-lease-actions");
  assert(leaseActions && leaseActions.children.length === 2, "expected Cancel and Lease buttons in .node-lease-actions");
  assert.strictEqual(leaseActions.children[0].textContent, "Cancel", "Cancel must sit left of primary Lease button");
  assert(leaseActions.children[1].classList.contains("is-primary"), "primary Lease button must sit on the right");
  assert.strictEqual(
    leaseActions.children[1].getAttribute("title"),
    "Unloads sushi & sidecar models and holds Latch until released or expired",
    "Lease submit button title must carry RAM unload & Latch hold warning"
  );
  const ownerInput = leaseForm.querySelector(".node-lease-input");
  ownerInput.value = "sam-eval";
  await ownerInput.trigger("input");

  let durSel = leaseForm.querySelector(".node-lease-select");
  durSel.value = "custom";
  await durSel.trigger("change");
  let liveForm = byId.get("overview-nodes").querySelector(".node-lease-form");
  let hoursInput = liveForm.querySelector(".node-lease-hours");
  assert(hoursInput && hoursInput.value === "2", "selecting custom must reveal .node-lease-hours defaulting to 2h");
  assert.strictEqual(liveForm.querySelector(".node-lease-unit").textContent, "h", "custom hours unit must be concise 'h'");

  const leasePostsCount = () => posted.filter(p => p.url === "/cluster/lease" && p.body.action === "acquire").length;
  const beforeCustomPosts = leasePostsCount();

  for (const bad of ["0.01", "24.25", "   "]) {
    liveForm = byId.get("overview-nodes").querySelector(".node-lease-form");
    hoursInput = liveForm.querySelector(".node-lease-hours");
    hoursInput.value = bad;
    await hoursInput.trigger("input");
    await liveForm.querySelector(".is-primary").trigger("click");
    assert.strictEqual(leasePostsCount(), beforeCustomPosts, "invalid custom hours must not POST: " + bad);
    assert(byId.get("overview-nodes").querySelector(".node-lease-err").textContent.includes("0.02 and 24"),
      "invalid custom hours must surface bounds error: " + bad);
  }

  liveForm = byId.get("overview-nodes").querySelector(".node-lease-form");
  hoursInput = liveForm.querySelector(".node-lease-hours");
  hoursInput.value = "1.5";
  await hoursInput.trigger("input");
  await liveForm.querySelector(".is-primary").trigger("click");
  await new Promise(r => setTimeout(r, 30));
  const customAcquire = posted.filter(p => p.url === "/cluster/lease" && p.body.action === "acquire").pop();
  assert(customAcquire && customAcquire.body.duration_s === 5400, "1.5h custom lease must submit duration_s=5400");

  await byId.get("overview-nodes").querySelectorAll(".node-lease-btn")[0].trigger("click");
  await new Promise(r => setTimeout(r, 15));
  liveForm = byId.get("overview-nodes").querySelector(".node-lease-form");
  const ownerInput2 = liveForm.querySelector(".node-lease-input");
  ownerInput2.value = "sam-eval";
  await ownerInput2.trigger("input");
  durSel = liveForm.querySelector(".node-lease-select");
  durSel.value = "900";
  await durSel.trigger("change");
  const submitLease = byId.get("overview-nodes").querySelector(".node-lease-form").querySelector(".is-primary");
  await submitLease.trigger("click");
  await new Promise(r => setTimeout(r, 30));
  const leaseAcquire = posted.filter(p => p.url === "/cluster/lease" && p.body.action === "acquire").pop();
  assert(leaseAcquire, "expected POST /cluster/lease acquire");
  assert.strictEqual(leaseAcquire.body.owner, "sam-eval");
  assert.strictEqual(leaseAcquire.body.duration_s, 900);
  assert.strictEqual(leaseAcquire.body.unload_model, true);

  assert.strictEqual(byId.get("overview-rgl-lock").hidden, false, "RGL lock visible on overview");
  assert.strictEqual(byId.get("overview-rgl-reset").hidden, false, "RGL reset visible on overview");
  assert.strictEqual(byId.get("overview-telemetry-strip").classList.contains("is-skeleton"), false, "telemetry skeleton cleared");
  assert.strictEqual(byId.get("overview-nodes").classList.contains("is-skeleton"), false, "nodes skeleton cleared");

  // Healthy TP2 leader/follower cards omit steady-state "Leader" badge and follower does not duplicate leader "Q <n>".
  clusterPayload.switcher.enabled = true;
  clusterPayload.switcher.formed = [{ group: "P12", members: ["S1", "S2"], leader: "S1", N: 2 }];
  backendS1Wait = 2;
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const tpCards = byId.get("overview-nodes").querySelectorAll("article.node-card");
  assert(!byId.get("overview-nodes").textContent.includes("Leader"), "healthy node cards must omit steady-state Leader badge");
  assert(tpCards[0].textContent.includes("Q 2"), "TP leader S1 must surface Q 2 queue badge");
  assert(!tpCards[1].textContent.includes("Q 2"), "TP follower S2 must not duplicate leader Q 2 badge");
  backendS1Wait = 0;
  clusterPayload.switcher.formed = [];
  clusterPayload.switcher.enabled = false;

  groupsOverride.S1.state = "drained";
  clusterPayload.layout = { S1: { borrowed: false, drained: true } };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const drainCard = byId.get("overview-nodes").querySelector("article.node-card");
  assert(drainCard.textContent.includes("Draining"), "solo drained node must render Draining badge");
  assert(drainCard.classList.contains("is-degraded") && !drainCard.classList.contains("is-sidecar"),
    "solo drained node must wear is-degraded accent");

  sidecarPayload = {
    enabled: true, models: ["dust-research-v1-9b-mlx"],
    boxes: { S1: { owner: "sidecar", sidecar_inflight: 0, loaded_models: ["dust-research-v1-9b-mlx"] } },
  };
  clusterPayload.layout = { S1: { borrowed: true, drained: true, lessee: "sprint-lease" } };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const leasedAccentCard = byId.get("overview-nodes").querySelector("article.node-card");
  assert(leasedAccentCard.classList.contains("is-leased")
    && !leasedAccentCard.classList.contains("is-degraded")
    && !leasedAccentCard.classList.contains("is-sidecar"),
    "leased node must not wear is-degraded or is-sidecar accent");
  assert(leasedAccentCard.textContent.includes("LEASING"),
    "online borrowed node draining out of rotation must render LEASING badge, got: " + leasedAccentCard.textContent);
  groupsOverride.S1.state = "serving";
  clusterPayload.layout = {};
  sidecarPayload = null;

  // 19b) Concurrent CPU-only Latch jobs are ancillary: never hijack card frame, header badges, or inference client footer,
  // even inside a formed TP2 group or when an older agent omits `gpu` on an ordinary job.
  const prevDispEnLatch = displayEnabled;
  displayEnabled = true;
  clusterPayload.switcher.enabled = true;
  clusterPayload.switcher.formed = [{ group: "P34", members: ["S3", "S4"], leader: "S3", N: 2 }];
  groupsOverride.S2.box = "studio2";
  groupsOverride.S3.box = "studio3";
  groupsOverride.S4.box = "studio4";
  groupsOverride.S2.inflight = 1;
  displayNodesOverride = [
    {
      name: "studio2", state: "LIVE", gpu: 75, cpu: 28, mem: 84, temp: 72, watts: 280, dec: 296, pre: 0,
      latch: {
        process_latch: "shared", isolated: false, gpu_reserved: false,
        jobs: [
          { name: "cargo-build", classification: "ordinary", state: "running", gpu: false, cpu_cores: 8, memory_mib: 4096, elapsed_s: 15 },
          { name: "pytest", classification: "ordinary", state: "running", gpu: false, cpu_cores: 4, memory_mib: 512, elapsed_s: 4 },
        ],
      },
    },
    {
      name: "studio3", state: "LIVE", gpu: 0, cpu: 7, mem: 87, temp: 49, watts: 23, dec: 0, pre: 0,
      latch: {
        process_latch: "shared", isolated: false, gpu_reserved: false,
        jobs: [
          // Intentionally omit `gpu` (older agent shape) with classification="ordinary" to verify fail-safe classification.
          { name: "sh", classification: "ordinary", state: "running", cpu_cores: 1, memory_mib: 64, elapsed_s: 12 },
        ],
      },
    },
    {
      name: "studio4", state: "LIVE", gpu: 0, cpu: 2, mem: 83, temp: 49, watts: 44, dec: 0, pre: 0,
      latch: { process_latch: "free", isolated: false, gpu_reserved: false, jobs: [] },
    },
  ];
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const cardsByTag = new Map(
    byId.get("overview-nodes").querySelectorAll("article.node-card").map(c => [c.querySelector(".node-tag").textContent, c])
  );
  const s2CpuCard = cardsByTag.get("S2");
  const s3TpCpuCard = cardsByTag.get("S3");
  assert(s2CpuCard && s2CpuCard.classList.contains("is-active") && !s2CpuCard.classList.contains("is-leased"),
    "active inference studio with CPU Latch jobs must stay green is-active and never is-leased");
  assert(!s2CpuCard.querySelector(".panel-pills"),
    "CPU-only Latch jobs must not add header badges on S2");
  assert(s2CpuCard.querySelector(".hw-bg-tag") && s2CpuCard.querySelector(".hw-bg-tag").textContent === "2bg",
    "S2 CPU row must show subtle 2bg indicator for 2 concurrent CPU jobs");
  const s2CpuRow = s2CpuCard.querySelectorAll(".hw-row")[1];
  assert((s2CpuRow.getAttribute("title") || "").includes("cargo-build") && (s2CpuRow.getAttribute("title") || "").includes("inference unaffected"),
    "S2 CPU row tooltip must explain concurrent CPU jobs do not affect inference");
  assert(s3TpCpuCard && !s3TpCpuCard.classList.contains("is-leased"),
    "TP2 studio running ordinary CPU Latch job must not wear is-leased amber frame");
  assert(!s3TpCpuCard.querySelector(".panel-pills"),
    "TP2 studio running ordinary CPU Latch job must not show LATCH header badge");
  assert(!s3TpCpuCard.querySelector(".node-client").textContent.includes("sh"),
    "inference client footer must not be polluted by ancillary CPU Latch job");
  assert(s3TpCpuCard.querySelector(".hw-bg-tag") && s3TpCpuCard.querySelector(".hw-bg-tag").textContent === "bg",
    "S3 CPU row must show quiet bg indicator");
  const s3CpuRow = s3TpCpuCard.querySelectorAll(".hw-row")[1];
  assert((s3CpuRow.getAttribute("title") || "").includes("sh") && (s3CpuRow.getAttribute("title") || "").includes("64M"),
    "S3 CPU row tooltip must include job name and MiB spec");

  // Unborrowed GPU Latch job while online warns in header (GPU LATCH) without marking the serving card as out-of-rotation is-leased.
  displayNodesOverride[0].latch = {
    process_latch: "exclusive", isolated: false, gpu_reserved: true,
    jobs: [{ name: "metal-bench", classification: "ordinary", state: "running", gpu: true, elapsed_s: 30 }],
  };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const s2GpuCard = byId.get("overview-nodes").querySelectorAll("article.node-card")
    .find(c => c.querySelector(".node-tag").textContent === "S2");
  assert(s2GpuCard && s2GpuCard.classList.contains("is-active") && !s2GpuCard.classList.contains("is-leased"),
    "unborrowed GPU Latch on serving node must preserve active inference card frame");
  const s2GpuBadges = s2GpuCard.querySelector(".panel-pills");
  assert(s2GpuBadges && s2GpuBadges.textContent.includes("GPU LATCH") && !s2GpuBadges.textContent.includes("LEASED"),
    "unborrowed GPU Latch on serving node must show GPU LATCH warning pill, not LEASED");
  groupsOverride.S2.inflight = 0;
  clusterPayload.switcher.formed = [];
  clusterPayload.switcher.enabled = false;
  displayNodesOverride = null;
  displayEnabled = prevDispEnLatch;

  clusterPayload.enabled = false;
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  assert.strictEqual(clusterCard.hidden, true);
  let sawRevealingDuringLayout = false;
  const origSetAttr = rglGrid.setAttribute.bind(rglGrid);
  rglGrid.setAttribute = (k, v) => {
    if (k === "style") sawRevealingDuringLayout = rglGrid.classList.contains("is-revealing");
    return origSetAttr(k, v);
  };
  clusterPayload.enabled = true;
  clusterPayload.mode = "tp1";
  clusterPayload.state = "tp1";
  clusterPayload.switcher.mode = "tp1";
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  rglGrid.setAttribute = origSetAttr;
  assert.strictEqual(sawRevealingDuringLayout, true, "rglGrid must carry is-revealing while cluster reveal lays out");
  assert.strictEqual(rglGrid.classList.contains("is-revealing"), false, "is-revealing must be removed immediately after snap");
  const tp1ClusterBadge = byId.get("overview-cluster-badges").querySelector(".badge");
  assert(tp1ClusterBadge && tp1ClusterBadge.textContent === "TP1" && !tp1ClusterBadge.classList.contains("st-warn"),
    "steady-state TP1 cluster badge must not wear st-warn");

  await showTab("backends");
  assert.strictEqual(byId.get("overview-rgl-lock").hidden, true, "RGL lock hidden on backends tab");
  assert.strictEqual(byId.get("overview-rgl-reset").hidden, true, "RGL reset hidden on backends tab");
  backendS1FetchedAt = 999.5;
  backendsOk = true;
  backendS1Note = null;
  backendsHttpFail = false;
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  assert.strictEqual(byId.get("backends-cards").classList.contains("is-skeleton"), false, "backends skeleton cleared");
  assert.strictEqual(byId.get("backends-cards").querySelectorAll(".badge").length, 0, "known-healthy backendCard must render zero badges");

  backendsOk = false;
  backendS1Note = "";
  backendS1FetchedAt = null;
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  assert.strictEqual(byId.get("backends-cards").querySelector(".badge").textContent, "UNPOLLED",
    "real SampleHealth::Never (ok:false, note:'', fetched_at:null) must render UNPOLLED");

  backendS1Note = "http 401";
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  assert.strictEqual(byId.get("backends-cards").querySelector(".badge").textContent, "DOWN",
    "failed first sample (ok:false, note:'http 401', fetched_at:null) must render DOWN");
  backendsOk = true;
  backendS1Note = null;

  backendS1FetchedAt = 980.0;
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  assert.strictEqual(byId.get("backends-cards").querySelector(".badge").textContent, "STALE", "aged sample must render STALE");

  backendS1FetchedAt = 999.5;
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  assert.strictEqual(byId.get("backends-cards").querySelectorAll(".badge").length, 0, "fresh sample clears STALE");

  backendsHttpFail = true;
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  assert.strictEqual(byId.get("backends-cards").querySelector(".badge").textContent, "STALE", "failed /backends.json poll must mark cached card STALE");
  backendsHttpFail = false;

  backendsOk = false;
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  assert.strictEqual(byId.get("backends-cards").querySelector(".badge").textContent, "DOWN", "b.ok=false must render DOWN");
  backendsOk = true;

  // Display tab: healthy mirror omits last_ok/url; last_ok=false surfaces exception; gallery omits green "active"; LIVE node quiet.
  await showTab("display");
  assert.strictEqual(byId.get("overview-rgl-lock").hidden, true, "RGL lock hidden on display tab");
  displayLayout = "rows"; // pin 'rows'
  displayNodesOverride = [
    { name: "studio1", state: "LIVE", source: "sampler", age: 0.4, seen_at: displaySeenAt },
    { name: "studio2", state: "STALE", source: "sampler", age: 18.0, seen_at: displaySeenAt },
  ];
  mirrorOverride = { last_ok: true, last_error: null, url: "http://relay.local" };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  const mirrorMeta = byId.get("display-mirror-meta");
  assert(!mirrorMeta.textContent.includes("last_ok") && !mirrorMeta.textContent.includes("url:"),
    "healthy mirror meta must omit last_ok and url debug noise, got: " + mirrorMeta.textContent);
  assert.strictEqual(mirrorMeta.classList.contains("is-err"), false);
  const galBadges = byId.get("display-gallery").querySelectorAll(".badge").map(b => b.textContent);
  assert.deepStrictEqual(galBadges, ["pinned"], "gallery must omit steady-state 'active' pill and keep 'pinned'");
  const dispRows = byId.get("display-nodes-table").querySelectorAll("tbody")[0].children;
  assert(dispRows[0].querySelector(".node-state-quiet") && !dispRows[0].querySelector(".badge"), "LIVE display row must use quiet state text");
  assert(dispRows[1].querySelector(".badge").textContent === "STALE", "STALE display row must keep warning badge");

  mirrorOverride = { last_ok: false, last_error: null };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  assert(mirrorMeta.classList.contains("is-err") && mirrorMeta.textContent.includes("failed"),
    "mirror.last_ok === false must surface exception even without last_error, got: " + mirrorMeta.textContent);
  mirrorOverride = { last_ok: false, last_error: "relay timeout" };
  intervalCb();
  await new Promise(r => setTimeout(r, 25));
  assert(mirrorMeta.classList.contains("is-err") && mirrorMeta.textContent.includes("error: relay timeout"),
    "mirror.last_error must remain visible, got: " + mirrorMeta.textContent);
  mirrorOverride = null;
  displayNodesOverride = null;
  displayLayout = "auto";

  // Stats tab: skeleton clears and clickable model row responds to keyboard Enter.
  await showTab("stats");
  assert.strictEqual(byId.get("overview-rgl-lock").hidden, true, "RGL lock hidden on stats tab");
  await new Promise(r => setTimeout(r, 25));
  assert.strictEqual(byId.get("stats-kpis").classList.contains("is-skeleton"), false, "stats-kpis skeleton cleared");
  const modelTr = byId.get("stats-models-table").querySelector("tr.is-clickable");
  assert(modelTr && modelTr.getAttribute("tabindex") === "0", "clickable stats row must be keyboard focusable");
  await modelTr.trigger("keydown", { key: "Enter" });
  await new Promise(r => setTimeout(r, 25));
  assert(fetchCalls.some(c => c.url.includes("/stats/history.json") && c.url.includes("model=ds4.1")),
    "pressing Enter on clickable stats row must apply model filter");

  const swarmTr = byId.get("stats-entities-table").querySelector("tr.is-clickable");
  const expandBtn = swarmTr && swarmTr.querySelector(".stats-expand-btn");
  assert(swarmTr && expandBtn, "expected swarm row with nested .stats-expand-btn");
  assert.strictEqual(byId.get("stats-entities-table").querySelectorAll("tr.is-member-row").length, 0);
  const fetchesBeforeExpand = fetchCalls.length;
  let expandPrevented = false;
  await swarmTr.trigger("keydown", {
    key: "Enter",
    target: expandBtn,
    preventDefault() { expandPrevented = true; },
  });
  if (!expandPrevented) await expandBtn.trigger("click", { stopPropagation() {} });
  await new Promise(r => setTimeout(r, 15));
  assert.strictEqual(expandPrevented, false, "bubbled Enter from .stats-expand-btn must not be preventDefaulted by tr");
  assert.strictEqual(fetchCalls.length, fetchesBeforeExpand, "expanding swarm via Enter on .stats-expand-btn must not fetch swarm= filter");
  assert.strictEqual(byId.get("stats-entities-table").querySelectorAll("tr.is-member-row").length, 1,
    "Enter on .stats-expand-btn must expand member rows");

  await showTab("overview");
  assert.strictEqual(byId.get("overview-rgl-lock").hidden, false, "RGL lock restored when returning to overview");

  // External CLI borrow shows CLI lease status without a Release button.
  clusterPayload.layout = {
    S1: { borrowed: true, drained: true, ui_lease: false, phase: "stopped", lessee: "sprint-lease", start: Math.floor(Date.now() / 1000) - 30, max_s: 900 },
  };
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  assert(!byId.get("overview-nodes").querySelector(".is-release"), "external CLI borrow must not render Release button");
  assert(byId.get("overview-nodes").textContent.includes("CLI lease"), "external CLI borrow must render CLI lease label");

  // UI-managed borrowed node shows unloaded/RAM free status + Release button.
  const firstStart = Math.floor(Date.now() / 1000) - 30;
  clusterPayload.layout = {
    S1: { borrowed: true, drained: true, ui_lease: true, phase: "stopped", lessee: "sam-eval", holder: 1111, start: firstStart, cmd: "ui-lease:sam-eval /tmp/a.release 99999", max_s: 900 },
  };
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const relBtn = byId.get("overview-nodes").querySelector(".is-release");
  assert(relBtn, "borrowed node must show Release button");
  assert(byId.get("overview-nodes").textContent.includes("unloaded · RAM free"), "stopped borrow must note RAM free");
  await relBtn.trigger("click");
  await new Promise(r => setTimeout(r, 30));
  const leaseRelease = posted.filter(p => p.url === "/cluster/lease" && p.body.action === "release").pop();
  assert(leaseRelease && leaseRelease.body.node === "S1", "expected POST /cluster/lease release for S1");
  const returningBtn = byId.get("overview-nodes").querySelector(".is-release");
  assert(returningBtn && returningBtn.textContent === "Returning…" && returningBtn.getAttribute("disabled") !== null, "same lease stays Returning… while reloading");
  // Replacement lease with new holder/start/cmd must NOT inherit Returning… even if free interval wasn't polled.
  clusterPayload.layout = {
    S1: { borrowed: true, drained: true, ui_lease: true, phase: "stopped", lessee: "new-owner", holder: 2222, start: firstStart + 40, cmd: "ui-lease:new-owner /tmp/b.release 99999", max_s: 900 },
  };
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const freshBtn = byId.get("overview-nodes").querySelector(".is-release");
  assert(freshBtn && freshBtn.textContent === "Release" && freshBtn.getAttribute("disabled") === null, "replacement lease must show enabled Release button");

  // Same holder with changed start must clear Returning….
  await freshBtn.trigger("click");
  await new Promise(r => setTimeout(r, 30));
  assert(byId.get("overview-nodes").querySelector(".is-release").textContent === "Returning…", "expected Returning… before start change");
  clusterPayload.layout = {
    S1: { borrowed: true, drained: true, ui_lease: true, phase: "stopped", lessee: "new-owner", holder: 2222, start: firstStart + 41, cmd: "ui-lease:new-owner /tmp/b.release 99999", max_s: 900 },
  };
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  assert(byId.get("overview-nodes").querySelector(".is-release").textContent === "Release", "same holder with new start must clear Returning…");

  // Same holder + start with changed cmd must clear Returning….
  await byId.get("overview-nodes").querySelector(".is-release").trigger("click");
  await new Promise(r => setTimeout(r, 30));
  assert(byId.get("overview-nodes").querySelector(".is-release").textContent === "Returning…", "expected Returning… before cmd change");
  clusterPayload.layout = {
    S1: { borrowed: true, drained: true, ui_lease: true, phase: "stopped", lessee: "new-owner", holder: 2222, start: firstStart + 41, cmd: "ui-lease:new-owner /tmp/c.release 99999", max_s: 900 },
  };
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  assert(byId.get("overview-nodes").querySelector(".is-release").textContent === "Release", "same holder+start with new cmd must clear Returning…");

  // Changed holder alone with identical start and cmd must clear Returning….
  await byId.get("overview-nodes").querySelector(".is-release").trigger("click");
  await new Promise(r => setTimeout(r, 30));
  assert(byId.get("overview-nodes").querySelector(".is-release").textContent === "Returning…", "expected Returning… before holder change");
  clusterPayload.layout = {
    S1: { borrowed: true, drained: true, ui_lease: true, phase: "stopped", lessee: "new-owner", holder: 3333, start: firstStart + 41, cmd: "ui-lease:new-owner /tmp/c.release 99999", max_s: 900 },
  };
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const afterHolderChange = byId.get("overview-nodes").querySelector(".is-release");
  assert(afterHolderChange && afterHolderChange.textContent === "Release" && afterHolderChange.getAttribute("disabled") === null, "changed holder alone must clear Returning… and re-enable Release");

  // Stay Returning… at 180000 ms, then clear at 180001 ms.
  const origNow = Date.now;
  const baseNow = origNow();
  Date.now = () => baseNow;
  await byId.get("overview-nodes").querySelector(".is-release").trigger("click");
  await new Promise(r => setTimeout(r, 30));
  Date.now = () => baseNow + 180000;
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  const atLimit = byId.get("overview-nodes").querySelector(".is-release");
  assert(atLimit && atLimit.textContent === "Returning…" && atLimit.getAttribute("disabled") !== null, "Returning… must stay disabled at 180000 ms");
  Date.now = () => baseNow + 180001;
  intervalCb();
  await new Promise(r => setTimeout(r, 30));
  Date.now = origNow;
  const afterExpiry = byId.get("overview-nodes").querySelector(".is-release");
  assert(afterExpiry && afterExpiry.textContent === "Release" && afterExpiry.getAttribute("disabled") === null, "Returning… must expire at 180001 ms and re-enable Release");

  // already_released: true against stale borrowed stats must NOT stick on Returning….
  leaseAlreadyReleased = true;
  await byId.get("overview-nodes").querySelector(".is-release").trigger("click");
  await new Promise(r => setTimeout(r, 30));
  leaseAlreadyReleased = false;
  const afterAlready = byId.get("overview-nodes").querySelector(".is-release");
  assert(afterAlready && afterAlready.textContent === "Release" && afterAlready.getAttribute("disabled") === null, "already_released must leave Release enabled");
  delete clusterPayload.lease_enabled;
  delete clusterPayload.layout;

  // Perf ratchets: one render pass per tick, 304s redraw nothing, hidden pages do no work.
  const calls = sandbox.calls;
  const baseFetch = sandbox.fetch;
  let fetches = 0;
  let notModified = 0;
  sandbox.fetch = async (url, opts) => {
    fetches += 1;
    if (opts.method) return baseFetch(url, opts);
    if (opts.headers && opts.headers["If-None-Match"]) {
      notModified += 1;
      return { ok: false, status: 304, async json() { throw new Error("a 304 body must not be parsed"); } };
    }
    const res = await baseFetch(url, opts);
    res.headers = { get: () => 'W/"v1"' };
    return res;
  };
  const tick = async () => {
    Object.assign(calls, { nodes: 0, collects: 0 });
    await intervalCb();
    await new Promise(r => setTimeout(r, 20));
  };

  await tick();
  assert.strictEqual(calls.nodes, 1, "one tick must render the node cards exactly once, got " + calls.nodes);
  assert(calls.collects <= 1, "one tick must collect active requests at most once, got " + calls.collects);

  const nodesBefore = byId.get("overview-nodes").children[0];
  await tick();
  assert(notModified >= 3, "polls must send If-None-Match once an ETag is known, got " + notModified);
  assert.deepStrictEqual(calls, { nodes: 0, collects: 0 }, "304 responses must not re-render");
  assert.strictEqual(byId.get("overview-nodes").children[0], nodesBefore, "304 responses must keep the node cards");

  await showTab("display");
  const frameSrc = () => byId.get("display-gallery").querySelector("img.pixel-frame").src;
  const frameBefore = frameSrc();
  await tick();
  assert.notStrictEqual(frameSrc(), frameBefore, "display frames must refresh even when the state JSON is a 304");

  let frames = 0;
  sandbox.requestAnimationFrame = (cb) => { frames += 1; cb(); };
  sandbox.document.hidden = true;
  fetches = 0;
  await tick();
  assert.strictEqual(fetches, 0, "a hidden page must not poll");
  assert.strictEqual(frames, 0, "a hidden page must not schedule animation frames");

  // Each case below overrides one route; everything else behaves like an ETag-aware server.
  const sleep = (ms) => new Promise(r => setTimeout(r, ms));
  const sent = [];
  let override = () => undefined;
  sandbox.document.hidden = false;
  sandbox.fetch = async (url, opts) => {
    sent.push({ url, opts });
    const forced = override(url, opts);
    if (forced !== undefined) return forced;
    if (opts.method) return baseFetch(url, opts);
    if (opts.headers && opts.headers["If-None-Match"]) return { ok: false, status: 304 };
    const res = await baseFetch(url, opts);
    res.headers = { get: () => 'W/"v2"' };
    return res;
  };
  const untagged = (data) => ({ ok: true, status: 200, async json() { return data; } });
  const only = (route, respond) => (url, opts) => (!opts.method && url.startsWith(route) ? respond(url, opts) : undefined);
  const patched = (route, change) => only(route, async (url, opts) => {
    const data = await (await baseFetch(url, opts)).json();
    return untagged(change(data));
  });
  const fail = (route) => only(route, () => { throw new Error("boom"); });
  const lastGet = (route) => sent.filter(c => !c.opts.method && c.url.startsWith(route)).pop();
  const banners = () => byId.get("banners").textContent;

  // Let the delayed re-polls from the lease and mode cases above finish first.
  await sleep(1600);
  await showTab("overview");
  await tick();
  calls.collects = 0;
  await showTab("requests");
  await showTab("overview");
  assert.strictEqual(calls.collects, 0, "panels must share one collection per snapshot");

  const pixo = byId.get("overview-pixo-img");
  let pixoSrc = pixo.src;
  let pixoWrites = 0;
  Object.defineProperty(pixo, "src", { get: () => pixoSrc, set: (v) => { pixoWrites += 1; pixoSrc = v; } });
  const srcBefore = pixoSrc;
  await tick();
  assert.notStrictEqual(pixoSrc, srcBefore, "the overview frame must refresh on a 304");
  assert.strictEqual(pixoWrites, 1, "the overview frame must be written once per tick");

  override = patched("/display/state.json", (d) => Object.assign(d, { mirror: { enabled: true } }));
  await tick();
  sent.length = 0;
  await byId.get("overview-mirror-btn").trigger("click");
  await sleep(20);
  const mirrorPost = sent.find(c => c.url === "/display/mirror");
  assert.deepStrictEqual(JSON.parse(mirrorPost.opts.body), { enabled: false }, "overview toggle must invert the live state");

  override = patched("/stats.json", (d) => d);
  await tick();
  await tick();
  assert.strictEqual(lastGet("/stats.json").opts.headers["If-None-Match"], undefined,
    "a 200 without an ETag must drop the old one");

  override = () => undefined;
  await tick();
  await tick();
  assert(lastGet("/requests.json").opts.headers["If-None-Match"], "expected a conditional requests poll");
  sent.length = 0;
  byId.get("key-input").value = "other-token";
  await byId.get("key-form").trigger("submit");
  await sleep(20);
  assert.strictEqual(lastGet("/requests.json").opts.headers.Authorization, "Bearer other-token");
  assert.strictEqual(lastGet("/requests.json").opts.headers["If-None-Match"], undefined,
    "a new key must not send the old key's ETag");

  await tick();
  override = fail("/stats.json");
  await tick();
  assert(banners().includes("Failed to poll /stats.json"), "expected a stats error banner");
  override = () => undefined;
  await tick();
  assert(!banners().includes("Failed to poll /stats.json"), "a 304 must clear the stats banner");
  assert.strictEqual(calls.nodes, 1, "stats recovery on a 304 must re-render");

  await showTab("requests");
  override = fail("/requests.json");
  await tick();
  assert(byId.get("req-router-meta").textContent.includes("Request feed failed"));
  override = () => undefined;
  await tick();
  assert(!byId.get("req-router-meta").textContent.includes("failed"), "a 304 must clear the stale feed error");
  await showTab("overview");

  let release;
  const held = (route, response) => only(route, () => new Promise(r => { release = () => r(response); }));
  const stalled = held("/backends.json", { ok: false, status: 304 });
  const fresh = patched("/stats.json", (d) => d);
  override = (url, opts) => stalled(url, opts) || fresh(url, opts);
  calls.nodes = 0;
  const slowTick = intervalCb();
  await sleep(350);
  assert.strictEqual(calls.nodes, 1, "one stalled route must not block the render");
  release();
  await slowTick;

  override = held("/stats.json", untagged(await (await baseFetch("/stats.json", { headers: {} })).json()));
  const hiddenTick = intervalCb();
  sandbox.document.hidden = true;
  calls.nodes = 0;
  frames = 0;
  release();
  await hiddenTick;
  await sleep(250);
  assert.strictEqual(calls.nodes, 0, "a poll landing on a hidden page must not render");
  assert.strictEqual(frames, 0, "a poll landing on a hidden page must not schedule frames");

  override = () => undefined;
  sandbox.document.hidden = false;
  await tick();
  sandbox.document.hidden = true;
  frames = 0;
  await showTab("backends");
  assert.strictEqual(frames, 0, "switching tabs on a hidden page must not schedule frames");
  const staleCard = byId.get("backends-cards").children[0];
  sandbox.document.hidden = false;
  await tick();
  assert.notStrictEqual(byId.get("backends-cards").children[0], staleCard,
    "a tab opened while hidden must render once visible, even on 304s");

  await showTab("overview");
  const badDisplay = patched("/display/state.json", (d) => Object.assign(d, { nodes: [null] }));
  const badRequests = only("/requests.json", () => untagged({ inflight: [], recent: 5 }));
  override = (url, opts) => badDisplay(url, opts) || badRequests(url, opts);
  calls.nodes = 0;
  await byId.get("key-clear").trigger("click");
  await tick();
  assert(banners().includes("requests render: Failed to render"), "expected a render banner, got " + banners());
  assert(calls.nodes >= 1, "a malformed feed must not stop the other panels");
  await showTab("display");
  assert(!banners().includes("display render"), "null display nodes must be skipped");
  await showTab("overview");
  override = () => undefined;
  await byId.get("key-clear").trigger("click");
  await tick();
  assert(!banners().includes("requests render"), "the render banner must clear after a good payload");

  // Display-only mode (backends={}) must keep display dec/pre/mem KPIs instead of blanking them.
  const dispOnlyNodes = [
    { name: "studio1", gpu: 40, cpu: 10, mem: 60, watts: 80, temp: 45, dec: 42.5, pre: 1200, tp: null },
    { name: "studio2", gpu: 20, cpu: 5, mem: 40, watts: 45, temp: 35, dec: 12.0, pre: 300, tp: null },
  ];
  override = (url) => {
    if (url === "/backends.json") return untagged({ backends: {} });
    if (url === "/stats.json") return untagged({ groups: {}, cluster: {} });
    if (url === "/display/state.json") return untagged({ nodes: dispOnlyNodes });
    return undefined;
  };
  await byId.get("key-clear").trigger("click");
  await tick();
  const dispKpiText = byId.get("overview-cluster-kpis").textContent;
  assert(dispKpiText.includes("Decode55tok/s"), "display-only dec KPI must stay populated, got: " + dispKpiText);
  assert(dispKpiText.includes("1.5K"), "display-only pre KPI must stay populated, got: " + dispKpiText);
  assert(dispKpiText.includes("50%"), "display-only mem KPI must stay populated, got: " + dispKpiText);

  // Static TP4 (T4 + studio2..4 display peers) renders 4 cards inside one TP4 chassis with no
  // broken Lease button on synthetic peers, and duplicate display nodes are deduped.
  override = (url) => {
    if (url === "/backends.json") {
      return untagged({
        backends: {
          T4: { name: "T4", box: "studio1", chip: "M5 Ultra", cpu_cores: 30, gpu_cores: 64, mem_total_gb: 256, live: { running: 1, prefilling: 0, decode_tps: 80, prefill_tps: 0 } },
        },
      });
    }
    if (url === "/stats.json") {
      return untagged({
        groups: { T4: { box: "studio1", inflight: 1, down: false } },
        cluster: { enabled: false, mode: "tp4", leader: "T4", rdma_links: 6, lease_enabled: true },
      });
    }
    if (url === "/display/state.json") {
      return untagged({
        nodes: [
          { name: "studio1", gpu: 80, cpu: 10, mem: 70, watts: 200, temp: 55, source: "agent", mem_total_gb: 256 },
          { name: "studio2", gpu: 75, cpu: 8, mem: 68, watts: 190, temp: 50, source: "agent", mem_total_gb: 256 },
          { name: "studio2", gpu: 75, cpu: 8, mem: 68, watts: 190, temp: 50, source: "agent", mem_total_gb: 256 },
          { name: "studio3", gpu: 75, cpu: 8, mem: 68, watts: 190, temp: 50, source: "agent", mem_total_gb: 256 },
          { name: "studio4", gpu: 75, cpu: 8, mem: 68, watts: 190, temp: 50, source: "agent", mem_total_gb: 256 },
        ],
      });
    }
    return undefined;
  };
  await byId.get("key-clear").trigger("click");
  await tick();
  const tpChassisEls = byId.get("overview-nodes").querySelectorAll(".tp-group-chassis");
  assert.strictEqual(tpChassisEls.length, 1, "static T4 must render 1 TP4 chassis");
  const staticLeaseBtns = byId.get("overview-nodes").querySelectorAll(".node-lease-btn");
  assert.strictEqual(staticLeaseBtns.length, 1, "only real backend T4 (not synthetic peers S2..S4) may render a Lease button");

  // TP1 cluster with RDMA cables must NOT falsely group peers into a TP chassis.
  override = (url) => {
    if (url === "/backends.json") {
      return untagged({
        backends: {
          S1: { name: "S1", box: "studio1", live: { running: 0, prefilling: 0 } },
        },
      });
    }
    if (url === "/stats.json") {
      return untagged({
        groups: { S1: { box: "studio1", inflight: 0, down: false } },
        cluster: { enabled: true, mode: "tp1", leader: "S1", rdma_links: 6, lease_enabled: false },
      });
    }
    if (url === "/display/state.json") {
      return untagged({
        nodes: [
          { name: "studio1", gpu: 0, cpu: 2, mem: 30, watts: 20, temp: 30 },
          { name: "studio2", gpu: 0, cpu: 2, mem: 30, watts: 20, temp: 30 },
        ],
      });
    }
    return undefined;
  };
  await byId.get("key-clear").trigger("click");
  await tick();
  assert.strictEqual(
    byId.get("overview-nodes").querySelectorAll(".tp-group-chassis").length,
    0,
    "TP1 cluster with RDMA cables must not fabricate a TP chassis"
  );

  // Mobile stack mode (<= 760px): disables absolute RGL inline positioning & drag hijack, then restores desktop RGL.
  const mobGrid = byId.get("overview-rgl-grid");
  const mobGen = byId.get("overview-panel-gen");
  const origWidth = mobGrid.clientWidth;
  mobGrid.clientWidth = 366;
  await byId.get("theme-toggle").trigger("click");
  await tick();
  assert.strictEqual(mobGrid.classList.contains("is-mobile-stack"), true, "narrow viewport must activate mobile stack");
  assert.strictEqual(mobGrid.getAttribute("style"), null, "mobile stack must clear inline RGL grid height");
  assert.strictEqual(mobGen.getAttribute("style"), null, "mobile stack must clear inline RGL item positioning");
  let prevented = false;
  const dragHead = mobGen.querySelector(".rgl-drag-handle") || mobGen;
  await mobGrid.trigger("pointerdown", {
    target: dragHead,
    button: 0,
    clientX: 40,
    clientY: 40,
    preventDefault() { prevented = true; },
  });
  assert.strictEqual(prevented, false, "mobile stack must not hijack pointerdown on panel headers");
  assert.strictEqual(mobGrid.classList.contains("is-interacting"), false, "mobile stack must not enter drag state");
  mobGrid.clientWidth = origWidth;
  await byId.get("theme-toggle").trigger("click");
  await tick();
  assert.strictEqual(mobGrid.classList.contains("is-mobile-stack"), false, "desktop width must exit mobile stack");
  assert(mobGrid.getAttribute("style") && mobGrid.getAttribute("style").includes("height:"), "desktop width must restore RGL grid height");
  assert(mobGen.getAttribute("style") && mobGen.getAttribute("style").includes("translate3d"), "desktop width must restore RGL item positioning");

  // Restore baseFetch (with /auth/me & /admin/keys) for auth gate, client view, and Keys tab tests.
  sandbox.fetch = baseFetch;
  sandbox.document.hidden = false;

  // (a) Auth gate on 401: hides <main>, shows #auth-gate, pauses telemetry polling.
  authMeOverride = { status: 401, body: { error: "unauthorized" } };
  await byId.get("key-clear").trigger("click");
  await sleep(25);
  const mainEl = bodyEl.querySelector("main");
  assert.strictEqual(byId.get("auth-gate").hidden, false, "401 must show #auth-gate");
  assert.strictEqual(mainEl.hidden, true, "401 must hide <main>");
  assert.strictEqual(byId.get("auth-gate-title").textContent, "API key required");
  assert.strictEqual(byId.get("auth-gate-clear").hidden, true, "clear button hidden when no key saved");
  fetchCalls.length = 0;
  await intervalCb();
  await sleep(20);
  assert.strictEqual(fetchCalls.filter(c => c.url === "/stats.json").length, 0, "polling must pause while auth gate is shown");

  // (b) Auth gate for client key without dashboard privilege + 403.
  authMeOverride = {
    status: 200,
    body: {
      role: "client", id: "k_bot", name: "bot", prefix: "mlxr_bot",
      rights: { inference: true, dashboard: false, models: [] }, keys_enabled: false,
    },
  };
  byId.get("auth-gate-input").value = "mlxr_bot_secret";
  await byId.get("auth-gate-form").trigger("submit");
  await sleep(25);
  assert.strictEqual(byId.get("auth-gate").hidden, false, "client without dashboard right must remain gated");
  assert.strictEqual(mainEl.hidden, true, "client without dashboard right must hide <main>");
  assert.strictEqual(byId.get("auth-gate-title").textContent, "Dashboard access not enabled");
  assert(byId.get("auth-gate-desc").textContent.includes("bot"), "gate desc must name the client key");
  assert.strictEqual(byId.get("auth-gate-clear").hidden, false, "clear button visible when a key is saved");

  authMeOverride = { status: 403, body: { error: "forbidden" } };
  await byId.get("key-clear").trigger("click");
  await sleep(25);
  assert.strictEqual(byId.get("auth-gate").hidden, false, "403 must show #auth-gate");
  assert.strictEqual(byId.get("auth-gate-title").textContent, "Dashboard access not enabled");

  // (c) Scoped client view (dashboard: true): adds is-client-view, shows client pill, hides Keys tab & direct panel.
  authMeOverride = {
    status: 200,
    body: {
      role: "client", id: "k_alex", name: "alex", prefix: "mlxr_alex",
      rights: { inference: true, dashboard: true, models: ["ds4.1"] }, keys_enabled: false,
    },
  };
  byId.get("auth-gate-input").value = "mlxr_alex_secret";
  await byId.get("auth-gate-form").trigger("submit");
  await sleep(30);
  assert.strictEqual(byId.get("auth-gate").hidden, true, "dashboard-enabled client must clear auth gate");
  assert.strictEqual(mainEl.hidden, false, "dashboard-enabled client must show <main>");
  assert.strictEqual(bodyEl.classList.contains("is-client-view"), true, "body must have is-client-view class");
  assert.strictEqual(byId.get("client-key-pill").hidden, false, "client key pill must be visible");
  assert.strictEqual(byId.get("client-key-pill").textContent, "key: alex");
  assert.strictEqual(byId.get("tab-keys").hidden, true, "Keys tab must be hidden in client view");
  assert.strictEqual(byId.get("req-direct-panel").hidden, true, "direct panel must be hidden in client view");
  assert.strictEqual(byId.get("req-key-filter-wrap").hidden, true, "requests key filter must be hidden in client view");
  assert.strictEqual(byId.get("stats-key-filter-wrap").hidden, true, "stats key filter must be hidden in client view");

  // (d) Superuser Keys tab: allocate -> one-time secret -> PATCH toggle -> revoke -> delete.
  authMeOverride = null;
  adminKeysState = [];
  posted.length = 0;
  byId.get("key-input").value = "mlxr_su_secret";
  await byId.get("key-form").trigger("submit");
  await sleep(30);
  assert.strictEqual(bodyEl.classList.contains("is-client-view"), false, "su view must clear is-client-view");
  assert.strictEqual(byId.get("client-key-pill").hidden, true, "client pill hidden for su");
  assert.strictEqual(byId.get("tab-keys").hidden, false, "Keys tab visible for su when keys_enabled");

  await showTab("keys");
  await sleep(25);
  assert.strictEqual(byId.get("keys-count").textContent, "0 active · 0 total");

  byId.get("keys-name-input").value = "alex";
  byId.get("keys-right-inference").checked = true;
  byId.get("keys-right-dashboard").checked = false;
  byId.get("keys-models-input").value = "ds4.1, qwen4";
  await byId.get("keys-create-form").trigger("submit");
  await sleep(30);
  const createPost = posted.find(p => p.url === "/admin/keys" && p.method === "POST");
  assert(createPost, "expected POST /admin/keys");
  assert.deepStrictEqual(createPost.body, {
    name: "alex",
    rights: { inference: true, dashboard: false, models: ["ds4.1", "qwen4"] },
  });
  assert.strictEqual(byId.get("keys-created-banner").hidden, false, "one-time secret banner must appear");
  assert.strictEqual(byId.get("keys-created-secret").textContent, "mlxr_secret_123456");
  assert.strictEqual(byId.get("keys-count").textContent, "1 active · 1 total");
  assert(byId.get("keys-table").textContent.includes("alex"), "keys table must render created key");
  assert(byId.get("keys-table").textContent.includes("ds4.1, qwen4"), "keys table must render allowed models");

  // Dismiss secret banner
  await byId.get("keys-dismiss-btn").trigger("click");
  assert.strictEqual(byId.get("keys-created-banner").hidden, true, "dismiss must hide secret banner");

  // Toggle Dashboard right via PATCH
  const dashToggle = byId.get("keys-table").querySelectorAll(".keys-right-btn").find(b => b.textContent === "Dashboard");
  assert(dashToggle, "expected Dashboard toggle button on active key");
  await dashToggle.trigger("click");
  await sleep(30);
  const patchPost = posted.find(p => p.method === "PATCH" && p.url.startsWith("/admin/keys/"));
  assert(patchPost, "expected PATCH /admin/keys/{id}");
  assert.strictEqual(patchPost.body.rights.dashboard, true, "PATCH must enable dashboard right");
  assert.strictEqual(
    byId.get("keys-table").querySelectorAll(".keys-right-btn").find(b => b.textContent === "Dashboard").classList.contains("is-on"),
    true,
    "Dashboard toggle must reflect active state"
  );

  // Revoke key
  const revokeBtn = byId.get("keys-table").querySelector(".keys-revoke-btn");
  assert(revokeBtn, "expected Revoke button on active key");
  await revokeBtn.trigger("click");
  await sleep(30);
  const revokePost = posted.find(p => p.method === "POST" && p.url.endsWith("/revoke"));
  assert(revokePost, "expected POST /admin/keys/{id}/revoke");
  assert.strictEqual(byId.get("keys-table").querySelector(".badge").textContent, "Revoked");
  assert.strictEqual(byId.get("keys-count").textContent, "0 active · 1 total");

  // Delete revoked key
  const delBtn = byId.get("keys-table").querySelector(".keys-delete-btn");
  assert(delBtn, "expected Delete button on revoked key");
  await delBtn.trigger("click");
  await sleep(30);
  assert(posted.some(p => p.method === "DELETE" && p.url.startsWith("/admin/keys/")), "expected DELETE /admin/keys/{id}");
  assert.strictEqual(byId.get("keys-count").textContent, "0 active · 0 total");

  // (e) Stats by_key breakdown panel hides when empty, renders when populated, and filters via dropdown + row click.
  byKeyStatsOverride = [];
  filterKeyOptionsOverride = [];
  await showTab("stats");
  await sleep(30);
  assert.strictEqual(byId.get("stats-keys-panel").hidden, true, "stats-keys-panel must hide when by_key is empty");
  filterKeyOptionsOverride = [
    { id: "su", name: "Superuser / Local", requests: 4 },
    { id: "k_alex", name: "alex", requests: 12 },
  ];
  byKeyStatsOverride = [
    {
      api_key_id: "su", name: "Superuser / Local", requests: 4, errors: 0,
      prompt_tokens: 400, cached_tokens: 200, uncached_tokens: 200, completion_tokens: 100,
      total_tokens: 500, cache_hit_rate: 0.5, decode_tps: 75.0,
      attributed_active_wh: 10.0, est_usd: 0.0015, last_ts: 980,
    },
    {
      api_key_id: "k_alex", name: "alex", requests: 12, errors: 0,
      prompt_tokens: 1200, cached_tokens: 900, uncached_tokens: 300, completion_tokens: 600,
      total_tokens: 1800, cache_hit_rate: 0.75, decode_tps: 82.0,
      attributed_active_wh: 30.0, est_usd: 0.0045, last_ts: 990,
    },
  ];
  await byId.get("refresh-btn").trigger("click");
  await sleep(30);
  assert.strictEqual(byId.get("stats-keys-panel").hidden, false, "stats-keys-panel must show when by_key is populated");
  assert(byId.get("stats-keys-table").textContent.includes("alex"), "stats-keys-table must render key name");
  const statsKeySel = byId.get("stats-filter-key");
  assert(statsKeySel.children.some(o => o.value === "k_alex" && o.textContent === "alex"), "stats-filter-key must populate options");

  fetchCalls.length = 0;
  statsKeySel.value = "k_alex";
  await statsKeySel.trigger("change");
  await sleep(30);
  assert(
    fetchCalls.some(c => c.url.startsWith("/stats/history.json") && c.url.includes("api_key_id=k_alex")),
    "selecting #stats-filter-key must request api_key_id=k_alex"
  );
  assert.strictEqual(byId.get("stats-filter-clear").hidden, false, "Clear filters button must show when key filter is active");

  // Click selected row in #stats-keys-table to toggle off, then click again to filter by su
  const keyRows = byId.get("stats-keys-table").querySelectorAll("tr.is-clickable");
  assert.strictEqual(keyRows.length, 2, "by_key rows must be clickable");
  const alexRow = keyRows.find(r => r.textContent.includes("alex"));
  assert(alexRow.classList.contains("is-selected"), "matching key row must have is-selected");
  fetchCalls.length = 0;
  await alexRow.trigger("click");
  await sleep(30);
  const clearedStatsCall = fetchCalls.find(c => c.url.startsWith("/stats/history.json"));
  assert(clearedStatsCall && !clearedStatsCall.url.includes("api_key_id="), "clicking selected key row must clear api_key_id");

  const suRow = byId.get("stats-keys-table").querySelectorAll("tr.is-clickable").find(r => r.textContent.includes("Superuser"));
  fetchCalls.length = 0;
  await suRow.trigger("click");
  await sleep(30);
  assert(
    fetchCalls.some(c => c.url.startsWith("/stats/history.json") && c.url.includes("api_key_id=su")),
    "clicking key row must request api_key_id=su"
  );

  fetchCalls.length = 0;
  await byId.get("stats-filter-clear").trigger("click");
  await sleep(30);
  const afterClearStats = fetchCalls.find(c => c.url.startsWith("/stats/history.json"));
  assert(afterClearStats && !afterClearStats.url.includes("api_key_id="), "Clear filters must reset api_key_id");

  // (e2) Requests tab key filter (#req-filter-key) + Active requests isolation + Overview key pill.
  reqApiKeysOverride = [
    { id: "su", name: "Superuser / Local" },
    { id: "k_patryk", name: "Patryk" },
  ];
  inflightOverride = [
    { id: "inf-su", ts_start: 999, age_s: 1.0, method: "POST", path: "/v1/chat/completions", model: "ds4.1", group: "S1", client: "127.0.0.1", api_key_id: null, api_key_name: null },
    { id: "inf-patryk", ts_start: 999.5, age_s: 0.5, method: "POST", path: "/v1/chat/completions", model: "ds4.1", group: "S1", client: "10.0.0.5", api_key_id: "k_patryk", api_key_name: "Patryk" },
  ];
  recentRequestsOverride = [
    { id: "rec-su", ts_start: 990, ts_end: 991, status: 200, error: false, method: "POST", path: "/v1/chat/completions", model: "ds4.1", group: "S1", client: "127.0.0.1", api_key_id: null, api_key_name: null },
    { id: "rec-patryk", ts_start: 992, ts_end: 993, status: 200, error: false, method: "POST", path: "/v1/chat/completions", model: "ds4.1", group: "S1", client: "10.0.0.5", api_key_id: "k_patryk", api_key_name: "Patryk" },
  ];
  backendS1Sessions = [
    { id: "backend-only-sess", model: "direct-only-model", phase: "decode", context_tokens: 1024, cached_tokens: 512, generated_tokens: 50, client: "direct-ip" },
  ];
  await showTab("requests");
  await byId.get("refresh-btn").trigger("click");
  await sleep(30);
  const reqKeySel = byId.get("req-filter-key");
  assert(reqKeySel.children.some(o => o.value === "k_patryk" && o.textContent === "Patryk"), "req-filter-key must populate options");
  assert(byId.get("req-router-table").querySelectorAll("th").some(th => th.textContent === "Key"), "Router Requests table must show Key column when api_key_name present");
  assert(byId.get("req-router-table").textContent.includes("Patryk"), "Router Requests table must render key tag");
  assert(byId.get("req-active-table").textContent.includes("backend-only-sess"), "unfiltered Active requests includes backend-only session");

  fetchCalls.length = 0;
  reqKeySel.value = "k_patryk";
  await reqKeySel.trigger("change");
  await sleep(30);
  assert(
    fetchCalls.some(c => c.url === "/requests.json?limit=200&api_key_id=k_patryk"),
    "selecting #req-filter-key must fetch /requests.json?limit=200&api_key_id=k_patryk"
  );
  assert.strictEqual(byId.get("overview-req-key-pill").hidden, false, "key filter pill must show when filtered");
  assert(byId.get("overview-req-key-pill").textContent.includes("Patryk"), "key filter pill must name selected key");
  assert(byId.get("req-router-meta").textContent.includes("key: Patryk"), "req-router-meta must indicate active key filter");
  assert(byId.get("req-router-table").textContent.includes("Patryk"), "filtered Router Requests must include Patryk row");
  assert(!byId.get("req-router-table").textContent.includes("127.0.0.1"), "filtered Router Requests must exclude su row");
  assert(!byId.get("req-active-table").textContent.includes("backend-only-sess"), "filtered Active requests must not leak unrelated backend-only session");

  // Overview trace meta grid shows Key: Patryk
  await showTab("overview");
  await sleep(30);
  assert(byId.get("overview-req-stream").textContent.includes("Patryk"), "overview stream must show Key metadata for client key rows");

  // Clear filter via pill close button
  const pillClose = byId.get("overview-req-key-pill").querySelector(".follow-pill-x");
  assert(pillClose, "key filter pill must have removable close button");
  fetchCalls.length = 0;
  await pillClose.trigger("click");
  await sleep(30);
  assert(fetchCalls.some(c => c.url === "/requests.json?limit=200"), "closing pill must fetch unfiltered /requests.json?limit=200");
  assert.strictEqual(byId.get("overview-req-key-pill").hidden, true, "closing pill must hide it");
  reqApiKeysOverride = null;
  inflightOverride = null;
  recentRequestsOverride = null;

  // (f) Authenticated blob frame fetch when URL.createObjectURL is available.
  const revokedUrls = [];
  let blobSeq = 0;
  sandbox.URL = {
    createObjectURL() { blobSeq += 1; return "blob:frame-" + blobSeq; },
    revokeObjectURL(u) { revokedUrls.push(u); },
  };
  let lastFrameHeaders = null;
  sandbox.fetch = async (url, opts) => {
    if (url.startsWith("/display/frame.png")) {
      lastFrameHeaders = opts && opts.headers;
      return { ok: true, status: 200, async blob() { return { size: 12 }; } };
    }
    return baseFetch(url, opts);
  };
  displayEnabled = true;
  await showTab("display");
  await sleep(30);
  assert(lastFrameHeaders && lastFrameHeaders.Authorization === "Bearer mlxr_su_secret", "frame fetch must include auth header");
  const firstBlobSrc = byId.get("display-gallery").querySelector("img.pixel-frame").src;
  assert(firstBlobSrc.startsWith("blob:frame-"), "frame img must use object URL when URL.createObjectURL exists");
  await intervalCb();
  await sleep(30);
  assert(revokedUrls.includes(firstBlobSrc), "previous blob URL must be revoked on frame refresh");

  // (g) Traffic Flow Sankey renders on Overview and Stats, toggles Requests/Tokens, shows hover HUD, and filters on click.
  const ovFlowCanvas = byId.get("overview-flow-canvas");
  const stFlowCanvas = byId.get("stats-flow-canvas");
  if (ovFlowCanvas) { ovFlowCanvas.clientWidth = 1080; ovFlowCanvas.clientHeight = 280; }
  if (stFlowCanvas) { stFlowCanvas.clientWidth = 1080; stFlowCanvas.clientHeight = 330; }
  await showTab("overview");
  await sleep(40);
  assert(ovFlowCanvas && ovFlowCanvas._drawStats && ovFlowCanvas._drawStats.bezier > 0,
    "Overview Traffic Flow canvas must draw cubic Bezier ribbons");
  const ovLabels = ovFlowCanvas._drawStats.fillTexts.map(t => t.text);
  assert(ovLabels.some(t => t.startsWith("CLIENT")), "Overview Traffic Flow must draw CLIENT column header");
  assert(ovLabels.some(t => t.startsWith("SERVER")), "Overview Traffic Flow must draw SERVER column header");
  assert(ovLabels.some(t => t.includes("omp")), "Overview Traffic Flow must draw client node label");
  assert(ovLabels.some(t => t.includes("mega")), "Overview Traffic Flow must draw swarm/route node label");
  assert.strictEqual(byId.get("overview-flow-empty").hidden, true, "Overview Traffic Flow empty state must hide when data present");
  assert.strictEqual(byId.get("overview-flow-live").hidden, false, "Overview Traffic Flow live pill must show when inflight active");

  // Switch Overview flow window & metric toggle
  fetchCalls.length = 0;
  const ovWin7d = bodyEl.querySelector('.seg-btn[data-flow-win="7d"]');
  assert(ovWin7d, "expected overview flow 7d button");
  await byId.get("overview-flow-window").trigger("click", { target: ovWin7d });
  await sleep(30);
  assert(fetchCalls.some(c => c.url === "/stats/history.json?window=7d"), "Overview flow 7d button must fetch window=7d");
  const ovTokBtn = bodyEl.querySelectorAll('.seg-btn[data-flow-metric="tokens"]')[0];
  assert(ovTokBtn, "expected overview flow tokens button");
  await byId.get("overview-flow-metric").trigger("click", { target: ovTokBtn });
  assert(ovFlowCanvas._drawStats.bezier > 0, "Overview Traffic Flow must redraw ribbons in Tokens mode");

  // Switch to Stats tab and verify Stats Traffic Flow canvas + metric toggle + hover tooltip
  await showTab("stats");
  await sleep(40);
  assert(stFlowCanvas && stFlowCanvas._drawStats && stFlowCanvas._drawStats.bezier > 0,
    "Stats Traffic Flow canvas must draw cubic Bezier ribbons");
  const stLabels = stFlowCanvas._drawStats.fillTexts.map(t => t.text);
  assert(stLabels.some(t => t.includes("alex")), "Stats Traffic Flow must draw enriched API key client label");
  assert(stLabels.some(t => t.includes("M2")), "Stats Traffic Flow must draw sidecar server label");
  assert(stLabels.some(t => t === "DS41-1214"), "Stats Traffic Flow must abbreviate DeepSeek model name to DS41-1214");
  assert(stLabels.some(t => t.startsWith("Qwen4-35B")), "Stats Traffic Flow must abbreviate Qwen4 model name");
  assert(!stLabels.some(t => t.includes("Sushi-STQ")), "Stats Traffic Flow must not render raw unabbreviated quant suffix");

  // Hover near top-left client node (col 0) to trigger tooltip
  await stFlowCanvas.trigger("mousemove", { clientX: 25, clientY: 60 });
  assert.strictEqual(byId.get("stats-flow-tip").hidden, false, "Hovering a Traffic Flow node must show tooltip");
  assert(byId.get("stats-flow-tip").textContent.includes("Requests"), "Traffic Flow tooltip must show Requests metric");
  await stFlowCanvas.trigger("mouseleave");
  assert.strictEqual(byId.get("stats-flow-tip").hidden, true, "Leaving Traffic Flow canvas must hide tooltip");
})();
"""
        script_path = None
        try:
            with tempfile.NamedTemporaryFile(
                "w", suffix=".js", encoding="utf-8", delete=False
            ) as tmp:
                tmp.write(script)
                script_path = tmp.name
            proc = subprocess.run(
                [node, script_path, APP_PATH, INDEX_PATH, RGL_CORE_PATH],
                capture_output=True,
                text=True,
            )
        finally:
            if script_path:
                try:
                    os.unlink(script_path)
                except OSError:
                    pass
        self.assertEqual(
            proc.returncode,
            0,
            f"node runtime behavioral test failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}",
        )


if __name__ == "__main__":
    unittest.main()
