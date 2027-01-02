(function () {
  "use strict";

  const ROUTES = {
    authMe: "/auth/me",
    adminKeys: "/admin/keys",
    stats: "/stats.json",
    statsHistory: "/stats/history.json",
    backends: "/backends.json",
    requests: "/requests.json?limit=200",
    displayState: "/display/state.json",
    displayFrame: "/display/frame.png",
    displaySelect: "/display/select",
    displayMirror: "/display/mirror",
    clusterMode: "/cluster/mode",
    clusterLease: "/cluster/lease",
    requestsCancel: "/requests/cancel",
  };

  const VALID_TABS = ["overview", "backends", "requests", "stats", "display", "keys"];

  const POLL_MS = 3000;
  const FETCH_TIMEOUT_MS = 8000;
  const FLUSH_DEADLINE_MS = 200;
  const KEY_SLOT = "mlx-router-key";
  const THEME_SLOT = "mlx-router-theme";
  const STATS_WIN_SLOT = "mlx-router-stats-window";
  const STATS_RATE_SLOT = "mlx-router-kwh-rate";
  const RGL_LAYOUTS_SLOT = "mlx-router-rgl-layouts-v1";
  const RGL_LOCK_SLOT = "mlx-router-rgl-locked";
  const LEASE_OWNER_SLOT = "mlx-router-lease-owner";
  const DEFAULT_LAYOUTS = ["rows", "cols", "quad", "spark", "focus"];
  const STATS_WINDOWS = ["5m", "15m", "1h", "8h", "1d", "7d", "30d", "90d", "365d", "lifetime"];
  const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const CHIP_PALETTE = [
    "#00c8ff", "#00e178", "#ffbe28", "#c77dff", "#ff6452", "#95adff",
    "#38bdf8", "#f472b6", "#a3e635", "#fb923c", "#2dd4bf", "#e879f9",
  ];
  const RGL_BREAKPOINTS = { lg: 1080, sm: 0 };
  const RGL_COLS = { lg: 12, sm: 6 };
  const RGL_MOBILE_STACK_MAX_W = 760;
  const RGL_ROW_H = 28;
  const RGL_MARGIN = [18, 18];
  const RGL_PADDING = [0, 0];

  let memKey = null;
  let memTheme = "auto";
  let activeTab = "overview";
  let authState = { role: null, id: null, name: null, prefix: null, rights: null, keysEnabled: false, status: "pending" };
  let authSeq = 0;
  let lastKeysData = null;
  let keysSeq = 0;
  let keysActionError = null;
  let lastStats = null;
  let lastBackends = null;
  let lastRequests = null;
  let lastDisplay = null;
  let lastStatsHistory = null;
  let lastOverviewFlow = null;
  let overviewFlowWindow = "1h";
  let overviewFlowMetric = "requests";
  let statsFlowMetric = "requests";
  let overviewFlowSeq = 0;
  let statsWindow = "7d";
  let statsEntityTab = "swarms";
  let statsEntityTabPinned = false;
  let statsEntitySearch = "";
  let statsCustomRate = null;
  let statsHistorySeq = 0;
  let statsPollCounter = 0;
  let requestsKeyFilter = "";
  let requestsSeq = 0;
  let requestsRefetch = false;
  let statsChartState = null;
  let statsSessionOptions = [];
  let statsSessionComboOpen = false;
  let statsSessionComboIdx = -1;
  let genSpeedMode = "aggregate";
  let rglLocked = false;
  let rglLayouts = null;
  let rglActiveBp = "lg";
  let rglInteracting = false;
  let followedConv = null;
  let genChartState = null;
  let promptChartState = null;
  let promptHoverIdx = -1;
  let backendsPollOk = false;
  let statsPollOk = false;
  let requestsPollOk = false;
  let telemetryDirty = false;
  let frameTick = 0;
  let pendingClusterMode = null;
  let clusterModeErr = null;
  let leaseFormNode = null;
  let leaseOwnerDraft = "";
  let leaseDurationDraft = "3600";
  let leaseHoursDraft = "2";
  let activeCache = null;
  let drawRafId = null;
  let pollTimerId = null;
  let flushTimerId = null;

  const statsFilter = { model: "", modelMissing: false, swarm: "", member: "", memberMissing: false, session: "", apiKeyId: "" };
  const statsExpandedSwarms = new Set();
  const pendingLeaseNodes = new Map();
  const returningLeaseNodes = new Map();
  const leaseErrors = new Map();
  const openTails = new Map();
  const convLabelCache = new Map();
  const sourceErrors = new Map();
  const pendingDraws = new Map();
  const routeEtags = new Map();
  const dirty = new Set();
  const followUpTimers = new Set();
  const clusterHist = { gpu: [], cpu: [], mem: [], watts: [], dec: [], pre: [] };
  const busy = { stats: false, statsHistory: false, overviewFlow: false, backends: false, requests: false, display: false, keys: false };
  const keysPendingIds = new Set();
  const imgBlobState = typeof WeakMap === "function" ? new WeakMap() : new Map();

  function scheduleDraw(key, fn) {
    if (typeof document !== "undefined" && document.hidden) return;
    pendingDraws.set(key, fn);
    if (drawRafId != null) return;
    drawRafId = requestAnimationFrame(() => {
      drawRafId = null;
      if (typeof document !== "undefined" && document.hidden) {
        pendingDraws.clear();
        return;
      }
      const batch = Array.from(pendingDraws.values());
      pendingDraws.clear();
      for (const job of batch) job();
    });
  }

  function cancelScheduledDraws() {
    if (drawRafId != null) {
      if (typeof cancelAnimationFrame === "function") cancelAnimationFrame(drawRafId);
      drawRafId = null;
    }
    pendingDraws.clear();
  }

  function releaseCanvases(container) {
    if (!container || typeof container.querySelectorAll !== "function") return;
    for (const c of container.querySelectorAll("canvas")) {
      c.width = 0;
      c.height = 0;
    }
  }

  // ---- storage ----

  function safeGetStorage(slot) {
    try {
      if (window.localStorage) {
        const v = window.localStorage.getItem(slot);
        if (v != null) return v;
      }
    } catch (e) {
      /* localStorage unavailable; try sessionStorage */
    }
    try {
      const sv = window.sessionStorage.getItem(slot);
      if (sv != null) {
        try {
          if (window.localStorage) window.localStorage.setItem(slot, sv);
        } catch (e2) {
          /* ignore migration error */
        }
      }
      return sv;
    } catch (e) {
      return null;
    }
  }

  function safeSetStorage(slot, value) {
    const remove = value == null || value === "";
    let wroteLocal = false;
    try {
      if (window.localStorage) {
        if (remove) window.localStorage.removeItem(slot);
        else window.localStorage.setItem(slot, value);
        wroteLocal = true;
      }
    } catch (e) {
      /* localStorage unavailable; fall back to sessionStorage */
    }
    try {
      if (remove) window.sessionStorage.removeItem(slot);
      else if (!wroteLocal) window.sessionStorage.setItem(slot, value);
    } catch (e) {
      /* sessionStorage unavailable; keep tab-memory fallback */
    }
  }

  function loadPreferences() {
    memKey = safeGetStorage(KEY_SLOT);
    const theme = safeGetStorage(THEME_SLOT);
    if (["light", "dark", "auto"].includes(theme)) memTheme = theme;
    const win = safeGetStorage(STATS_WIN_SLOT);
    if (STATS_WINDOWS.includes(win)) statsWindow = win;
    const rawRate = safeGetStorage(STATS_RATE_SLOT);
    if (rawRate != null && rawRate !== "") {
      const rate = Number(rawRate);
      if (Number.isFinite(rate) && rate >= 0 && rate <= 5) statsCustomRate = rate;
    }
    rglLocked = safeGetStorage(RGL_LOCK_SLOT) === "1";
  }

  // ---- DOM helpers ----

  const $ = (id) => document.getElementById(id);

  // attrs is a class name or an attribute object; a lone string child becomes textContent.
  function el(tag, attrs, ...children) {
    const node = document.createElement(tag);
    if (typeof attrs === "string") {
      if (attrs) node.className = attrs;
    } else if (attrs) {
      for (const [k, v] of Object.entries(attrs)) {
        if (v == null || v === false) continue;
        if (k === "className") node.className = v;
        else if (k === "textContent") node.textContent = String(v);
        else if (k === "dataset") {
          for (const [dk, dv] of Object.entries(v)) node.dataset[dk] = String(dv);
        } else if (k === "open" && v === true) node.open = true;
        else node.setAttribute(k, v === true ? "" : String(v));
      }
    }
    const list = children.flat().filter((c) => c != null && c !== false);
    if (list.length === 1 && typeof list[0] !== "object") {
      node.textContent = String(list[0]);
      return node;
    }
    for (const c of list) node.appendChild(typeof c === "object" ? c : document.createTextNode(String(c)));
    return node;
  }

  const div = (attrs, ...children) => el("div", attrs, ...children);
  const span = (attrs, ...children) => el("span", attrs, ...children);
  const badge = (cls, text, title) => span({ className: "badge" + (cls ? " " + cls : ""), title }, text);
  const widthSeg = (cls, pct, digits) => div({ className: cls, style: "width:" + pct.toFixed(digits) + "%" });

  function on(node, event, handler) {
    if (node) node.addEventListener(event, handler);
  }

  const onId = (id, event, handler) => on($(id), event, handler);

  function button(attrs, onClick, ...children) {
    const btn = el("button", Object.assign({ type: "button" }, attrs), ...children);
    on(btn, "click", onClick);
    return btn;
  }

  function setText(id, text) {
    const node = $(id);
    if (node) node.textContent = text;
  }

  function setHidden(id, hidden) {
    const node = $(id);
    if (node) node.hidden = hidden;
  }

  function setLoaded(id) {
    const node = $(id);
    if (node) node.classList.remove("is-skeleton");
  }

  function setPressed(node, active) {
    if (!node) return;
    node.classList.toggle("is-active", active);
    node.setAttribute("aria-pressed", active ? "true" : "false");
  }

  function emptyRow(colSpan, text, cls) {
    return el("tr", null, el("td", { colspan: colSpan, className: cls }, text));
  }

  function buildTable(tableEl, headers, rows, emptyMsg) {
    const thead = el("thead", null, el("tr", null, headers.map((h) => el("th", null, h))));
    const body = rows.length ? rows : [emptyRow(headers.length, emptyMsg, "empty-cell")];
    tableEl.replaceChildren(thead, el("tbody", null, body));
  }

  // ---- auth, theme, banners ----

  const authHeaders = () => (memKey ? { Authorization: "Bearer " + memKey } : {});

  const isDashboardAllowed = () => {
    if (authState.status !== "ok") return false;
    if (authState.role === "open" || authState.role === "su") return true;
    return authState.role === "client" && Boolean(authState.rights && authState.rights.dashboard);
  };
  const isSuKeysAllowed = () => authState.status === "ok" && authState.role === "su" && Boolean(authState.keysEnabled);
  const isClientView = () =>
    authState.status === "ok" && authState.role === "client" && Boolean(authState.rights && authState.rights.dashboard);

  function clearTelemetryBanners() {
    for (const src of ["stats", "backends", "requests", "display", "statsHistory", "keys", "cache"]) {
      sourceErrors.delete(src);
    }
    renderBanners();
  }

  function applyAuthUI() {
    const client = isClientView();
    if (document.body && document.body.classList) {
      document.body.classList.toggle("is-client-view", client);
    }
    const pill = $("client-key-pill");
    if (pill) {
      pill.hidden = !client;
      if (client) {
        pill.textContent = "key: " + (authState.name || authState.prefix || authState.id || "client");
        pill.title = authState.prefix ? "API key " + authState.prefix : "Scoped client API key";
      }
    }
    setHidden("tab-keys", !isSuKeysAllowed());
    setHidden("req-direct-panel", client);
    setHidden("req-key-filter-wrap", client);
    setHidden("stats-key-filter-wrap", client);
    if (client) {
      requestsKeyFilter = "";
      statsFilter.apiKeyId = "";
      if ($("req-filter-key")) $("req-filter-key").value = "";
      if ($("stats-filter-key")) $("stats-filter-key").value = "";
    }
    renderRequestsKeyPill();

    const gated = authState.status === 401 || authState.status === 403 || (authState.status === "ok" && !isDashboardAllowed());
    setHidden("auth-gate", !gated);
    const mainEl = typeof document.querySelector === "function" ? document.querySelector("main") : null;
    if (mainEl) mainEl.hidden = gated;

    if (gated) {
      clearTelemetryBanners();
      const isUnauth = authState.status === 401;
      setText("auth-gate-title", isUnauth ? "API key required" : "Dashboard access not enabled");
      setText("auth-gate-desc", isUnauth
        ? (memKey
          ? "The saved API key was rejected (401). Enter a valid key to continue."
          : "Enter your mlx-router API key to view cluster telemetry.")
        : (authState.role === "client" && authState.name
          ? "Key \"" + authState.name + "\" can call inference endpoints, but dashboard access is disabled."
          : "This API key does not have dashboard access enabled."));
      setHidden("auth-gate-clear", !memKey);
      return;
    }

    if (activeTab === "keys" && !isSuKeysAllowed()) switchTab("overview");
  }

  function revokeImgBlob(img) {
    const st = imgBlobState.get(img);
    if (st && st.blobUrl && typeof URL !== "undefined" && typeof URL.revokeObjectURL === "function") {
      URL.revokeObjectURL(st.blobUrl);
      st.blobUrl = null;
    }
  }

  function setAuthImageSrc(img, url) {
    if (!img || !url) return;
    if (typeof URL === "undefined" || typeof URL.createObjectURL !== "function") {
      img.src = url;
      return;
    }
    const prev = imgBlobState.get(img) || { seq: 0, blobUrl: null };
    const seq = prev.seq + 1;
    prev.seq = seq;
    imgBlobState.set(img, prev);
    fetch(url, { headers: authHeaders(), cache: "no-store" })
      .then((res) => (res && res.ok ? res.blob() : null))
      .then((blob) => {
        if (!blob) return;
        const cur = imgBlobState.get(img);
        if (!cur || cur.seq !== seq) return;
        const nextUrl = URL.createObjectURL(blob);
        const oldUrl = cur.blobUrl;
        cur.blobUrl = nextUrl;
        img.src = nextUrl;
        if (oldUrl && typeof URL.revokeObjectURL === "function") URL.revokeObjectURL(oldUrl);
      })
      .catch(() => {});
  }

  async function fetchAuthMe() {
    const seq = ++authSeq;
    try {
      const res = await fetchJson(ROUTES.authMe, { headers: authHeaders() });
      if (seq !== authSeq) return isDashboardAllowed();
      if (res.status === 401 || res.status === 403) {
        authState = {
          role: null, id: null, name: null, prefix: null, rights: null, keysEnabled: false, status: res.status,
        };
        lastStats = null;
        lastBackends = null;
        lastRequests = null;
        lastDisplay = null;
        lastStatsHistory = null;
        lastKeysData = null;
        revokeImgBlob($("overview-pixo-img"));
        setBanner("auth", null);
        setBanner("cache", null);
        applyAuthUI();
        return false;
      }
      if (!res.ok) throw new Error("HTTP " + res.status);
      const data = await res.json();
      if (seq !== authSeq) return isDashboardAllowed();
      authState = {
        role: data.role || "open",
        id: data.id || null,
        name: data.name || null,
        prefix: data.prefix || null,
        rights: data.rights || {},
        keysEnabled: Boolean(data.keys_enabled),
        status: "ok",
      };
      setBanner("auth", null);
      applyAuthUI();
      return isDashboardAllowed();
    } catch (err) {
      if (seq !== authSeq) return isDashboardAllowed();
      setBanner("auth", "Failed to check /auth/me (" + err.message + ")");
      return false;
    }
  }

  function saveKey(value) {
    memKey = value || null;
    routeEtags.clear();
    safeSetStorage(KEY_SLOT, memKey);
    updateKeyButton();
  }

  function updateKeyButton() {
    const btn = $("key-btn");
    if (btn) btn.title = memKey ? "Router API key (set)" : "Configure router API key";
    setHidden("key-dot", !memKey);
  }

  function showKeyDrawer(show) {
    const drawer = $("key-drawer");
    if (!drawer) return;
    drawer.hidden = !show;
    if (show && $("key-input")) $("key-input").focus();
  }

  function applyTheme(mode) {
    memTheme = mode;
    safeSetStorage(THEME_SLOT, mode);
    const root = document.documentElement;
    if (mode === "light" || mode === "dark") root.setAttribute("data-theme", mode);
    else root.removeAttribute("data-theme");
    const label = "Theme: " + (mode === "light" ? "Light" : mode === "dark" ? "Dark" : "Auto");
    const btn = $("theme-toggle");
    if (btn) btn.title = label;
    setText("theme-toggle-text", label);
    redrawVisibleCanvases();
  }

  function cycleTheme() {
    const order = ["auto", "light", "dark"];
    applyTheme(order[(order.indexOf(memTheme) + 1) % order.length]);
  }

  function setBanner(source, message, level, action) {
    const prev = sourceErrors.get(source);
    if (!message) {
      if (!prev) return;
      sourceErrors.delete(source);
    } else {
      sourceErrors.set(source, { message, level: level || "error", action: action || null });
    }
    renderBanners();
  }

  const keyButtonLabel = (hasKey) => (hasKey ? "Update API key" : "Add API key");
  const makeAddKeyButton = (label) =>
    button({ className: "btn btn-primary banner-action" }, () => showKeyDrawer(true), label || "Add API key");

  function renderBanners() {
    const wrap = $("banners");
    if (!wrap) return;
    wrap.replaceChildren(...Array.from(sourceErrors, ([src, info]) =>
      div(info.level === "warn" ? "banner warn" : "banner",
        span(null, src + ": " + info.message),
        info.action === "key" ? makeAddKeyButton(keyButtonLabel(memKey)) : null)));
  }

  // ---- formatters ----

  const fin = Number.isFinite;
  const finOr = (v, fallback) => (fin(v) ? v : fallback);
  const atLeast0 = (v) => (fin(v) ? Math.max(0, v) : null);
  const positive = (v) => (fin(v) && v > 0 ? v : null);
  const dashed = (format) => (v, ...rest) => (v == null || !fin(v) ? "—" : format(v, ...rest));
  const pad2 = (n) => String(n).padStart(2, "0");
  const trimFixedZeros = (s) => (s.indexOf(".") !== -1 ? s.replace(/\.?0+$/, "") : s);

  // First [min, divisor, digits, suffix] row that v reaches, else null.
  function scaled(v, rows) {
    const row = rows.find((r) => v >= r[0]);
    return row ? (v / row[1]).toFixed(row[2]) + row[3] : null;
  }

  const fmtDur = dashed((seconds) => {
    const s = Math.max(0, Math.floor(seconds));
    const h = Math.floor(s / 3600);
    const m = Math.floor((s % 3600) / 60);
    if (h > 0) return h + "h " + m + "m";
    return m > 0 ? m + "m " + (s % 60) + "s" : (s % 60) + "s";
  });
  const fmtAge = dashed((s) => (s < 10 ? s.toFixed(1) + "s" : fmtDur(s)));
  const fmtElapsedActive = dashed((s) => {
    if (s < 0) return "—";
    return s < 60 ? s.toFixed(s < 10 ? 2 : 1) + " s" : fmtDur(s);
  });

  function fmtLeaseDur(secs) {
    if (secs == null || !fin(secs) || secs < 0) return "";
    const s = Math.floor(secs);
    if (s < 60) return s + "s";
    if (s < 3600) return Math.floor(s / 60) + "m";
    const m = Math.floor((s % 3600) / 60);
    return Math.floor(s / 3600) + "h" + (m > 0 ? m + "m" : "");
  }

  const fmtMemBinary = dashed((b) => {
    if (b < 0) return "—";
    const G = 1073741824;
    const M = 1048576;
    return scaled(b, [[G, G, 2, " GiB"], [M, M, 1, " MiB"], [1024, 1024, 0, " KiB"]]) || Math.round(b) + " B";
  });

  const fmtBytes = dashed((n) => {
    if (n === 0) return "0 B";
    const units = ["B", "KB", "MB", "GB", "TB"];
    let i = 0;
    let v = n;
    while (v >= 1024 && i < units.length - 1) {
      v /= 1024;
      i += 1;
    }
    return (i === 0 ? v : v.toFixed(1)) + " " + units[i];
  });

  function fmtTokAxis(v) {
    if (!fin(v) || v <= 0) return "0";
    const whole = (x) => Math.abs(x - Math.round(x)) < 1e-6;
    if (v >= 1e6) return trimFixedZeros((v / 1e6).toFixed(whole(v / 1e6) ? 0 : 2)) + "M";
    if (v >= 1e3) {
      const k = v / 1e3;
      return trimFixedZeros(k.toFixed(whole(k) ? 0 : whole(k * 4) ? 2 : 1)) + "k";
    }
    return Number.isInteger(v) ? String(v) : trimFixedZeros(v.toFixed(1));
  }

  function fmtModelShort(raw) {
    const s = String(raw || "").trim();
    if (!s) return "";
    const ds = s.match(/^deepseek[-_ ]v?(\d+)\.(\d+)(?:[-_ ]flash)?(?:[-_ ](\d{4}))?(?:$|[-_ ])/i);
    if (ds) return "DS" + ds[1] + ds[2] + (ds[3] ? "-" + ds[3] : "");
    const quant = /-(?:\d{4,8}-)?(?:sushi|stq|mlx|gguf|awq|gptq|exl2|fp8|bf16|q\d+[_a-z0-9]*|\d+(?:\.\d+)?bpw).*$/i;
    return s.replace(quant, "") || s;
  }

  const fmtInt = dashed((n) => Math.round(n).toLocaleString());

  function fmtContextLimit(n) {
    if (n == null || !fin(n) || n <= 0) return "";
    if (n >= 1e6) return (n / 1e6).toFixed(2) + "M";
    return n >= 1e3 ? Math.round(n / 1e3) + "k" : fmtInt(n);
  }

  function niceAxisMax(rawMax, floor) {
    const baseFloor = floor || 10;
    if (!fin(rawMax) || rawMax <= 0) return baseFloor;
    const target = Math.max(baseFloor, rawMax * 1.12);
    const exp = Math.pow(10, Math.floor(Math.log10(target)));
    return ([1, 1.25, 2, 2.5, 5].find((m) => target / exp <= m) || 10) * exp;
  }

  function fmtWindowAgoLabel(spanS) {
    if (!fin(spanS) || spanS <= 0) return "-5m";
    if (spanS < 90) return "-" + Math.max(15, Math.round(spanS)) + "s";
    if (spanS < 5400) return "-" + Math.round(spanS / 60) + "m";
    return spanS < 172800 ? "-" + Math.round(spanS / 3600) + "h" : "-" + Math.round(spanS / 86400) + "d";
  }

  const fmtMs = dashed((v) => (v >= 1000 ? (v / 1000).toFixed(2) + "s" : Math.round(v) + "ms"));

  const fmtRateCompact = dashed((v) => {
    if (v >= 10000) return Math.round(v / 1000) + "K";
    if (v >= 1000) return (v / 1000).toFixed(1) + "K";
    if (v >= 100) return Math.round(v) + "";
    if (v >= 10) return v.toFixed(0);
    return v > 0 ? v.toFixed(1) : "0";
  });

  const fmtTokCompact = dashed((n) =>
    scaled(n, [[1e9, 1e9, 2, "B"], [1e6, 1e6, 1, "M"], [1e3, 1e3, 1, "K"]]) || String(Math.round(n)));

  const fmtEnergy = dashed((wh) => {
    if (wh >= 1000) return (wh / 1000).toFixed(2) + " kWh";
    if (wh >= 0.1) return wh.toFixed(wh >= 100 ? 0 : wh >= 10 ? 1 : 2) + " Wh";
    return wh > 0 ? (wh * 1000).toFixed(1) + " mWh" : "0 Wh";
  });

  const fmtUsd = dashed((v) => {
    if (v >= 100) return "$" + v.toFixed(0);
    if (v >= 0.01) return "$" + v.toFixed(2);
    return v > 0 ? "$" + v.toFixed(4) : "$0.00";
  });

  function fmtRelTs(ts, now) {
    if (ts == null || !fin(ts) || ts <= 0) return "—";
    const diff = Math.max(0, Math.floor((now || (Date.now() / 1000)) - ts));
    if (diff < 60) return diff + "s ago";
    if (diff < 3600) return Math.floor(diff / 60) + "m ago";
    return diff < 86400 ? Math.floor(diff / 3600) + "h ago" : Math.floor(diff / 86400) + "d ago";
  }

  const monthDay = (d) => MONTHS[d.getMonth()] + " " + d.getDate();
  const fmtDateShort = (ts) => (ts == null || !fin(ts) || ts <= 0 ? "—" : monthDay(new Date(ts * 1000)));

  function fmtBucketAxisLabel(ts, win) {
    const d = new Date(ts * 1000);
    if (["5m", "15m", "1h", "8h", "1d"].includes(win)) return pad2(d.getHours()) + ":" + pad2(d.getMinutes());
    return win === "7d" ? monthDay(d) + " " + pad2(d.getHours()) + "h" : monthDay(d);
  }

  const fmtRate = dashed((v, unit) => v.toFixed(v >= 100 ? 0 : 1) + (unit ? " " + unit : ""));
  const fmtPctVal = dashed((v) => v.toFixed(1) + "%");
  const fmtRatioPct = dashed((v) => (v * 100).toFixed(1) + "%");
  const fmtTime = dashed((ts) => new Date(ts * 1000).toLocaleTimeString());
  const fmtClock = dashed((ts) => {
    const d = new Date(ts * 1000);
    return pad2(d.getHours()) + ":" + pad2(d.getMinutes()) + ":" + pad2(d.getSeconds());
  });

  function fmtTok(prompt, cached, completion) {
    if (prompt == null && completion == null) return "—";
    return (prompt == null ? "?" : String(prompt)) + (cached ? " (" + cached + " cached)" : "") +
      " → " + (completion == null ? "?" : String(completion));
  }

  function numOr(v, fallback) {
    if (v == null || v === "") return fallback;
    return finOr(Number(v), fallback);
  }

  function fmtThroughput(gbps, mbps, bps) {
    const rates = [[gbps, 1024], [mbps, 1], [bps, 1 / 1048576]];
    const hit = rates.find(([v]) => v != null && fin(Number(v)) && Number(v) > 0);
    if (!hit) return "—";
    const mb = Number(hit[0]) * hit[1];
    return mb >= 1024 ? (mb / 1024).toFixed(2) + " GB/s" : mb.toFixed(1) + " MB/s";
  }

  // ---- request speed math ----

  function computeRequestSpeeds(r) {
    const prompt = atLeast0(r.prompt_tokens);
    const comp = atLeast0(r.completion_tokens);
    const cachedKnown = prompt != null && fin(r.cached_tokens);
    const cached = cachedKnown ? Math.min(Math.max(0, r.cached_tokens), prompt) : null;
    const uncached = cachedKnown ? Math.max(0, prompt - cached) : null;
    const ttftMs = finOr(r.ttft_ms, null);
    const ttfbMs = finOr(r.ttfb_ms, null);
    const durMs = finOr(r.dur_ms, null);
    const heldMs = positive(r.held_ms) || 0;
    const wallMs = fin(r.ts_start) && fin(r.ts_end) && r.ts_end >= r.ts_start ? (r.ts_end - r.ts_start) * 1000 : null;
    let totalMs = heldMs > 0 ? heldMs : null;
    if (fin(r.total_ms)) totalMs = r.total_ms;
    else if (wallMs != null && heldMs > 0) totalMs = Math.max(wallMs, durMs != null ? durMs : 0);
    else if (durMs != null) totalMs = durMs + heldMs;
    const prefillTps = cachedKnown && uncached > 0 && ttftMs != null && ttftMs >= 5 ? uncached / (ttftMs / 1000) : null;
    const decMs = durMs != null && ttftMs != null && durMs >= ttftMs ? durMs - ttftMs : null;
    const decodeTps = comp != null && comp >= 2 && decMs != null && decMs >= 10 ? (comp - 1) / (decMs / 1000) : null;
    const cachePct = cachedKnown && prompt > 0 ? Math.round((cached / prompt) * 100) : null;
    return {
      prompt, cached, cachedKnown, comp, uncached, ttftMs, ttfbMs, durMs, heldMs, totalMs,
      prefillTps, decodeTps, cachePct,
    };
  }

  function metaItem(tag, label, value, cls) {
    if (value == null || value === "") return null;
    return el(tag, "trace-meta-item" + (cls ? " " + cls : ""),
      span("trace-meta-k", label), span("trace-meta-v", String(value)));
  }

  function buildTraceMetaGrid(r, sp) {
    const join = (parts) => parts.filter(Boolean).join(" · ") || null;
    const ts = r.ts_end || r.ts_start;
    const tokens = sp.prompt == null && sp.comp == null ? null
      : (sp.prompt != null ? fmtTokCompact(sp.prompt) : "?") +
        (sp.cachePct != null ? " (" + sp.cachePct + "% cached)" : "") +
        " → " + (sp.comp != null ? fmtTokCompact(sp.comp) : "?");
    const rows = [
      ["Time", ts != null ? fmtTime(ts) : null],
      ["Model", r.model ? String(r.model) : null],
      ["Swarm", r.swarm ? String(r.swarm) + (r.member ? " / " + String(r.member) : "") : null],
      ["Energy", r.active_wh != null && fin(r.active_wh) ? "~" + fmtEnergy(r.active_wh) : null],
      ["Timing", join([
        sp.totalMs != null && fmtMs(sp.totalMs),
        sp.ttftMs != null ? "TTFT " + fmtMs(sp.ttftMs) : sp.ttfbMs != null && "TTFB " + fmtMs(sp.ttfbMs),
        (sp.totalMs != null || sp.ttftMs != null || sp.ttfbMs != null) && sp.heldMs > 0 && "held " + fmtMs(sp.heldMs),
      ])],
      ["Speed", join([
        sp.decodeTps != null && "dec " + fmtRate(sp.decodeTps, "t/s"),
        sp.prefillTps != null && "pre " + fmtRate(sp.prefillTps, "t/s"),
      ])],
      ["Tokens", tokens],
      ["Size", r.bytes_in != null || r.bytes_out != null
        ? fmtBytes(r.bytes_in || 0) + " in / " + fmtBytes(r.bytes_out || 0) + " out" : null],
      ["Route", join([
        (r.method || "POST") + " " + String(r.path || ""),
        r.mode && String(r.mode).toUpperCase() + (r.N != null ? " N=" + r.N : ""),
      ])],
      ["Client", join([r.client && String(r.client), r.key && "key " + String(r.key).slice(0, 8)])],
      ["Key", r.api_key_name ? String(r.api_key_name) : null],
      ["KV Fetch", r.fetch && r.fetch !== "none"
        ? r.fetch + (r.fetch_ms != null ? " (" + fmtMs(r.fetch_ms) + ")" : "") : null],
      ["Reason", r.reason || null, "is-err"],
    ];
    return div("trace-meta-grid", rows.map(([label, value, cls]) => metaItem("div", label, value, cls)));
  }

  // ---- canvas primitives ----

  function pushHist(arr, val) {
    if (val == null || !fin(val)) return;
    arr.push(val);
    if (arr.length > 24) arr.shift();
  }

  function setupCanvas(canvas, cssWidth, cssHeight) {
    if (!canvas) return null;
    const width = cssWidth || canvas.clientWidth || 320;
    const height = cssHeight || canvas.clientHeight || 96;
    const dpr = Math.min((window && window.devicePixelRatio) || 1, 2);
    const pxW = Math.max(1, Math.floor(width * dpr));
    const pxH = Math.max(1, Math.floor(height * dpr));
    if (canvas.width !== pxW) canvas.width = pxW;
    if (canvas.height !== pxH) canvas.height = pxH;
    const ctx = canvas.getContext("2d");
    if (!ctx) return null;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, width, height);
    return { ctx, width, height };
  }

  function plotBox(width, height, padL, padR, padT, padB) {
    const plotW = Math.max(10, width - padL - padR);
    const plotH = Math.max(10, height - padT - padB);
    return { padL, padR, padT, padB, plotW, plotH, base: padT + plotH };
  }

  function segment(ctx, x1, y1, x2, y2) {
    ctx.beginPath();
    ctx.moveTo(x1, y1);
    ctx.lineTo(x2, y2);
    ctx.stroke();
  }

  // Appends points to the current path; a null point lifts the pen.
  function tracePath(ctx, points) {
    let penDown = false;
    for (const p of points) {
      if (p && penDown) ctx.lineTo(p[0], p[1]);
      else if (p) ctx.moveTo(p[0], p[1]);
      penDown = Boolean(p);
    }
  }

  function strokePath(ctx, points) {
    ctx.beginPath();
    tracePath(ctx, points);
    ctx.stroke();
  }

  function circle(ctx, x, y, r) {
    ctx.beginPath();
    ctx.arc(x, y, r, 0, Math.PI * 2);
  }

  function gridRows(ctx, box, bands, label) {
    for (let g = 0; g <= bands; g += 1) {
      const y = Math.round(box.padT + (box.plotH / bands) * g) + 0.5;
      segment(ctx, box.padL, y, box.padL + box.plotW, y);
      if (label) ctx.fillText(label(g), box.padL - 6, y);
    }
  }

  function axisStyle(ctx) {
    ctx.strokeStyle = "#1d221f";
    ctx.lineWidth = 1;
    ctx.font = "9.5px ui-monospace, SFMono-Regular, Menlo, monospace";
    ctx.fillStyle = "#8b958f";
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
  }

  function fillText(ctx, text, x, y, color, font) {
    ctx.fillStyle = color;
    if (font) ctx.font = font;
    ctx.textAlign = "center";
    ctx.textBaseline = "middle";
    ctx.fillText(text, x, y);
  }

  // ---- glyph canvases ----

  function drawMiniSpark(canvas, vals, color) {
    const view = setupCanvas(canvas, 46, 15);
    if (!view || !vals || vals.length < 2) return;
    const { ctx, width, height } = view;
    const min = Math.min(...vals);
    const span = Math.max(...vals) - min || 1;
    ctx.strokeStyle = color;
    ctx.lineWidth = 1.4;
    strokePath(ctx, vals.map((v, i) => [(i / (vals.length - 1)) * width, height - 2 - ((v - min) / span) * (height - 4)]));
  }

  // [color, [x, y, w, h]...] rects on a 19x13 pixel grid.
  const FACES = {
    down: [["#ff6452", [4, 3, 1, 1], [6, 3, 1, 1], [5, 4, 1, 1], [4, 5, 1, 1], [6, 5, 1, 1], [12, 3, 1, 1],
      [14, 3, 1, 1], [13, 4, 1, 1], [12, 5, 1, 1], [14, 5, 1, 1], [6, 9, 7, 1]]],
    burst: [["#ffbe28", [3, 2, 3, 1], [6, 3, 2, 1]], ["#00e178", [4, 4, 3, 2]],
      ["#ffbe28", [13, 2, 3, 1], [11, 3, 2, 1]], ["#00e178", [12, 4, 3, 2]],
      ["#00c8ff", [4, 9, 2, 1], [6, 10, 2, 1], [8, 9, 3, 1], [11, 10, 2, 1], [13, 9, 2, 1]]],
    busy: [["#00e178", [4, 4, 3, 2], [12, 4, 3, 2]], ["#f3f6f4", [6, 9, 7, 1]], ["#00c8ff", [8, 10, 3, 1]]],
    sleep: [["#9ea8a2", [3, 6, 3, 1], [10, 6, 3, 1], [7, 9, 2, 1]], ["#00c8ff", [14, 2, 3, 1], [15, 3, 1, 1], [14, 4, 3, 1]]],
  };

  function drawPixelFace(canvas, mood) {
    const view = setupCanvas(canvas, 38, 26);
    if (!view) return;
    const { ctx, width, height } = view;
    const sx = width / 19;
    const sy = height / 13;
    for (const [color, ...rects] of FACES[mood] || FACES.sleep) {
      ctx.fillStyle = color;
      for (const [x, y, w, h] of rects) {
        ctx.fillRect(Math.round(x * sx), Math.round(y * sy), Math.ceil(w * sx), Math.ceil(h * sy));
      }
    }
  }

  function drawNodeSpark(canvas, decArr, gpuArr, preArr) {
    const view = setupCanvas(canvas, 0, 40);
    if (!view) return;
    const { ctx, width, height } = view;
    const [dec, gpu, pre] = [decArr, gpuArr, preArr].map((a) => (Array.isArray(a) ? a.slice(-36) : []));
    const count = Math.max(dec.length, gpu.length, 1);
    const maxDec = Math.max(60, ...dec.filter(fin));
    const maxPre = Math.max(1000, ...pre.filter(fin));
    const slotW = width / count;
    const barW = Math.max(2, slotW - 2);
    const bar = (i, h, color) => {
      ctx.fillStyle = color;
      ctx.fillRect(i * slotW + 1, height - h.full, barW, h.drawn);
    };

    for (let i = 0; i < count; i += 1) {
      const pv = pre[i];
      if (fin(pv) && pv > 1) {
        const ph = Math.max(2, (pv / maxPre) * (height - 8));
        bar(i, { full: ph, drawn: ph }, "rgba(255, 190, 40, 0.36)");
        bar(i, { full: ph, drawn: Math.min(2, ph) }, "#ffbe28");
      }
      const v = dec[i];
      if (fin(v) && v > 0) {
        const bh = Math.max(1.5, (v / maxDec) * (height - 8));
        bar(i, { full: bh, drawn: bh }, "rgba(0, 225, 120, 0.30)");
      }
    }

    if (!gpu.length) return;
    ctx.strokeStyle = "#00c8ff";
    ctx.lineWidth = 1.6;
    strokePath(ctx, gpu.map((g, i) => (fin(g)
      ? [i * slotW + slotW / 2, height - 4 - (Math.min(100, Math.max(0, g)) / 100) * (height - 10)]
      : null)));
  }

  function drawRing(canvas, frac, color) {
    const view = setupCanvas(canvas, 14, 14);
    if (!view) return;
    const { ctx } = view;
    ctx.lineWidth = 2;
    ctx.strokeStyle = "#2b312e";
    circle(ctx, 7, 7, 5);
    ctx.stroke();
    if (!positive(frac)) return;
    ctx.strokeStyle = color || "#00e178";
    ctx.beginPath();
    ctx.arc(7, 7, 5, -Math.PI / 2, -Math.PI / 2 + Math.min(1, frac) * Math.PI * 2);
    ctx.stroke();
  }

  const LAYOUT_GLYPHS = {
    rows: [[1, 1, 10, 1.5], [1, 4, 8, 1.5], [1, 7, 6, 1.5]],
    cols: [[1, 2, 2, 7], [4, 4, 2, 5], [7, 1, 2, 8], [10, 5, 1.5, 4]],
    quad: [[1, 1, 4.5, 3.5], [6.5, 1, 4.5, 3.5], [1, 5.5, 4.5, 3.5], [6.5, 5.5, 4.5, 3.5]],
    focus: [[1, 1, 10, 4.5], [1, 7, 2.8, 2], [4.6, 7, 2.8, 2], [8.2, 7, 2.8, 2]],
  };

  function drawLayoutGlyph(canvas, layout, color) {
    const view = setupCanvas(canvas, 12, 10);
    if (!view) return;
    const { ctx } = view;
    const fill = color || "#9ba59f";
    ctx.fillStyle = fill;
    if (layout === "spark") {
      ctx.strokeStyle = fill;
      ctx.lineWidth = 1.4;
      strokePath(ctx, [[1, 7], [3.5, 4], [6, 6], [8.5, 2], [11, 4.5]]);
      return;
    }
    for (const rect of LAYOUT_GLYPHS[layout] || []) ctx.fillRect(...rect);
  }

  // ---- cartesian charts ----

  function drawSeriesBars(canvas, series, heightPx) {
    const view = setupCanvas(canvas, 0, heightPx || 140);
    if (!view) return;
    const { ctx, width, height } = view;
    const arr = (v) => (series && Array.isArray(v(series)) && v(series).length ? v(series) : new Array(60).fill(0));
    const reqs = arr((s) => s.requests);
    const errs = arr((s) => s.errors);
    const ttfbs = series && Array.isArray(series.ttfb_p90_ms) ? series.ttfb_p90_ms : null;
    const count = Math.max(reqs.length, errs.length, 1);
    const total = (i) => Math.max(reqs[i] || 0, errs[i] || 0);
    let rawPeak = 0;
    for (let i = 0; i < count; i += 1) rawPeak = Math.max(rawPeak, total(i));
    const peak = Math.max(1, rawPeak);
    const samples = ttfbs ? ttfbs.slice(0, count).filter((v) => fin(v) && v >= 0) : [];
    const hasTtfb = samples.length > 0;
    const maxTtfb = Math.max(0, ...samples);

    setHidden("overview-series-lg-ttfb", !hasTtfb);
    const box = plotBox(width, height, 42, hasTtfb ? 44 : 8, 10, 10);
    const { padL, padT, plotW, plotH, base } = box;
    const axisEl = $("overview-series-axis");
    if (axisEl && canvas && canvas.id === "overview-cluster-canvas") {
      axisEl.setAttribute("style", "padding-left:" + padL + "px;padding-right:" + box.padR + "px");
    }
    const slotW = plotW / count;
    const barW = Math.max(2, slotW - 2);

    axisStyle(ctx);
    gridRows(ctx, box, plotH < 64 ? 2 : 4);
    // Left Y-axis labels (requests/min: peak, mid, 0)
    if (rawPeak > 0) {
      ctx.fillText(`${rawPeak}/m`, padL - 6, padT + 2);
      const mid = Math.round(rawPeak / 2);
      if (plotH >= 52 && mid > 0 && mid < rawPeak) ctx.fillText(`${mid}/m`, padL - 6, base - (mid / peak) * plotH);
    }
    ctx.fillText("0", padL - 6, base);

    // Bars with stacked proportional red error segments at the base
    for (let i = 0; i < count; i += 1) {
      const e = errs[i] || 0;
      const tot = total(i);
      if (tot <= 0) continue;
      const x = padL + i * slotW + 1;
      const rh = Math.max(2, (tot / peak) * plotH);
      if (e < tot) {
        ctx.fillStyle = tot / peak > 0.78 ? "#7c8a83" : "#45504a";
        ctx.fillRect(x, base - rh, barW, rh);
      }
      if (e > 0) {
        const eh = e >= tot ? rh : Math.max(2, Math.min(rh, (e / tot) * rh));
        ctx.fillStyle = "#ff6452";
        ctx.fillRect(x, base - eh, barW, eh);
      }
    }

    // Per-minute p90 TTFB line (cyan) + right Y-axis
    if (!hasTtfb) return;
    const limit = [10, 50, 100, 200].find((v) => maxTtfb <= v);
    const scale = limit || Math.ceil(maxTtfb / 100) * 100;
    ctx.fillStyle = "rgba(0, 200, 255, 0.78)";
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    ctx.fillText(fmtMs(scale), padL + plotW + 6, padT + 2);
    if (plotH >= 52) ctx.fillText(fmtMs(Math.round(scale / 2)), padL + plotW + 6, padT + plotH / 2);

    ctx.strokeStyle = "#00c8ff";
    ctx.fillStyle = "#00c8ff";
    ctx.lineWidth = 1.6;
    let run = [];
    for (let i = 0; i <= count; i += 1) {
      const v = i < count && i < ttfbs.length ? ttfbs[i] : null;
      if (v != null && fin(v) && v >= 0) {
        run.push([padL + i * slotW + 1 + barW / 2, base - Math.min(1, v / scale) * plotH]);
        continue;
      }
      if (run.length === 1) {
        circle(ctx, run[0][0], run[0][1], 1.8);
        ctx.fill();
      } else if (run.length > 1) strokePath(ctx, run);
      run = [];
    }
  }

  function drawLineChart(canvas, seriesList, options) {
    const opts = options || {};
    const view = setupCanvas(canvas, 0, opts.height || 88);
    if (!view) return;
    const { ctx, width, height } = view;
    const { padL, padT, plotW, plotH } = plotBox(width, height, 34, 8, 8, 12);
    const data = seriesList.map((s) => (Array.isArray(s.data) ? s.data : []));
    const values = data.flat().filter(fin);
    if (opts.min != null) values.push(opts.min);
    if (opts.max != null) values.push(opts.max);
    let minVal = values.length ? Math.min(...values) : 0;
    let maxVal = values.length ? Math.max(...values) : null;
    if (maxVal == null) maxVal = opts.defaultMax != null ? opts.defaultMax : 1;
    if (opts.max != null) maxVal = Math.max(opts.max, ...data.flat().filter(fin));
    if (opts.min != null) minVal = Math.min(minVal, opts.min);
    if (!data.flat().some(fin) && opts.max == null) maxVal = opts.defaultMax != null ? opts.defaultMax : 1;
    if (maxVal <= minVal) maxVal = minVal + (opts.defaultSpan != null ? opts.defaultSpan : 1);

    ctx.strokeStyle = "#222724";
    ctx.lineWidth = 1;
    ctx.fillStyle = "#8b958f";
    ctx.font = "10px ui-monospace, monospace";
    ctx.textBaseline = "middle";
    for (let g = 0; g <= 2; g += 1) {
      const y = Math.round(padT + plotH * (1 - g / 2)) + 0.5;
      segment(ctx, padL, y, padL + plotW, y);
      const v = minVal + (maxVal - minVal) * (g / 2);
      ctx.fillText(v >= 100 ? String(Math.round(v)) : v.toFixed(1).replace(/\.0$/, ""), 4, y);
    }

    data.forEach((arr, idx) => {
      if (!arr.length) return;
      ctx.strokeStyle = seriesList[idx].color;
      ctx.lineWidth = 1.75;
      const points = arr.map((v, i) => (v == null || !fin(v) ? null : [
        padL + (arr.length === 1 ? plotW / 2 : (i / (arr.length - 1)) * plotW),
        padT + (1 - (v - minVal) / (maxVal - minVal)) * plotH,
      ]));
      ctx.beginPath();
      tracePath(ctx, points);
      if (arr.length === 1 && points[0]) ctx.arc(points[0][0], points[0][1], 2, 0, Math.PI * 2);
      ctx.stroke();
    });
  }

  // ---- RDMA mesh canvas ----

  function isLastTxSuccess(tx) {
    if (!tx || typeof tx !== "object") return false;
    if (tx.outcome == null || tx.outcome === "") return true;
    return ["imported", "ok", "success"].includes(String(tx.outcome).toLowerCase());
  }

  function meshCoords(count, width, height) {
    if (count === 1) return [[width * 0.50, height * 0.50]];
    if (count === 2) return [[width * 0.24, height * 0.50], [width * 0.76, height * 0.50]];
    if (count <= 4) {
      return [[0.20, 0.26], [0.80, 0.26], [0.20, 0.74], [0.80, 0.74]].slice(0, count).map(([x, y]) => [width * x, height * y]);
    }
    return Array.from({ length: count }, (_, i) => {
      const ang = -Math.PI / 2 + (i * Math.PI * 2) / count;
      return [width * 0.50 + Math.cos(ang) * width * 0.36, height * 0.50 + Math.sin(ang) * height * 0.34];
    });
  }

  const pairKey = (a, b) => [a, b].sort().join("<>");

  // Group parallel links between the same pair so multi-wire TB5 bundles render as offset lanes.
  function meshEdges(rdmaEdges, pos) {
    const buckets = new Map();
    for (const pair of Array.isArray(rdmaEdges) ? rdmaEdges : []) {
      if (!pair) continue;
      const a = Array.isArray(pair) ? pair[0] : pair.a;
      const b = Array.isArray(pair) ? pair[1] : pair.b;
      if (!a || !b || a === b || !pos.has(a) || !pos.has(b)) continue;
      const [lo, hi] = a < b ? [a, b] : [b, a];
      const key = lo + "<>" + hi;
      if (!buckets.has(key)) buckets.set(key, { a: pos.get(lo), b: pos.get(hi), key, links: [] });
      buckets.get(key).links.push({
        status: !Array.isArray(pair) && pair.status ? String(pair.status) : "unknown",
        preferred: Boolean(!Array.isArray(pair) && pair.preferred),
      });
    }
    return buckets;
  }

  function edgeStroke(status, preferred, active) {
    if (status === "down") return ["rgba(255, 93, 93, 0.80)", 2.0];
    if (status === "degraded") return ["rgba(255, 190, 40, 0.55)", 1.7];
    if (active) return [preferred ? "rgba(0, 240, 140, 0.78)" : "rgba(0, 225, 120, 0.58)", preferred ? 2.4 : 2.1];
    if (status === "up") return ["rgba(0, 210, 125, 0.28)", preferred ? 1.9 : 1.5];
    return ["#2f3632", 1.4];
  }

  function drawMeshEdges(ctx, buckets, isActive) {
    const lanes = [];
    for (const bucket of buckets.values()) {
      const count = bucket.links.length;
      const dx = bucket.b[0] - bucket.a[0];
      const dy = bucket.b[1] - bucket.a[1];
      const len = Math.hypot(dx, dy) || 1;
      const spacing = count > 2 ? 4.0 : 5.0;
      bucket.links.sort((x, y) => Number(y.preferred) - Number(x.preferred));
      bucket.links.forEach((link, idx) => {
        const offset = count > 1 ? (idx - (count - 1) / 2) * spacing : 0;
        const shift = (p) => [p[0] + (-dy / len) * offset, p[1] + (dx / len) * offset];
        lanes.push({ a: shift(bucket.a), b: shift(bucket.b), key: bucket.key, status: link.status, preferred: link.preferred });
      });
    }
    // Healthy links underneath, then active TP/degraded, then down (red) on top so a broken diagonal is never hidden.
    const rank = (l) => (l.status === "down" ? 3 : l.status === "degraded" ? 2 : isActive(l.key) ? 1 : 0);
    lanes.sort((x, y) => rank(x) - rank(y));
    for (const lane of lanes) {
      [ctx.strokeStyle, ctx.lineWidth] = edgeStroke(lane.status, lane.preferred, isActive(lane.key));
      segment(ctx, lane.a[0], lane.a[1], lane.b[0], lane.b[1]);
    }
  }

  function boxedLabel(ctx, x, y, w, h, fill, stroke) {
    ctx.fillStyle = fill;
    ctx.fillRect(x - w / 2, y - h / 2, w, h);
    ctx.strokeStyle = stroke;
    ctx.lineWidth = 1;
    if (ctx.strokeRect) ctx.strokeRect(x - w / 2, y - h / 2, w, h);
  }

  function drawMeshBadge(ctx, bucket, active) {
    const has = (status) => bucket.links.some((l) => l.status === status);
    const mx = (bucket.a[0] + bucket.b[0]) / 2;
    const my = (bucket.a[1] + bucket.b[1]) / 2;
    let stroke = active ? "rgba(0, 225, 120, 0.80)" : "rgba(0, 210, 125, 0.45)";
    let ink = "#6ff5b3";
    if (has("down")) [stroke, ink] = ["rgba(255, 93, 93, 0.85)", "#ff8b8b"];
    else if (has("degraded")) [stroke, ink] = ["rgba(255, 190, 40, 0.75)", "#ffd266"];
    boxedLabel(ctx, mx, my, 22, 14, "#0e1513", stroke);
    fillText(ctx, bucket.links.length + "×", mx, my + 0.5, ink, "600 9px ui-monospace, monospace");
  }

  function drawMeshTransfer(ctx, a, b, tx, width) {
    ctx.strokeStyle = "#00c8ff";
    ctx.lineWidth = 2.6;
    if (ctx.setLineDash) ctx.setLineDash([6, 3]);
    segment(ctx, a[0], a[1], b[0], b[1]);
    if (ctx.setLineDash) ctx.setLineDash([]);
    const mx = (a[0] + b[0]) / 2;
    const my = (a[1] + b[1]) / 2;
    const dx = b[0] - a[0];
    const dy = b[1] - a[1];
    let flow = tx.src + "→" + tx.dst;
    if (dx < -1) flow = tx.dst + "←" + tx.src;
    else if (dx <= 1 && dy > 1) flow = tx.src + "↓" + tx.dst;
    else if (dx <= 1 && dy < -1) flow = tx.src + "↑" + tx.dst;
    const rate = fmtThroughput(tx.gb_per_s, tx.mb_per_s, tx.bytes_per_s);
    const text = flow + (rate !== "—" ? " · " + rate : "");
    boxedLabel(ctx, mx, my, Math.min(width - 20, Math.max(96, text.length * 6.8 + 16)), 22, "#0e1a20", "#00c8ff");
    fillText(ctx, text, mx, my, "#7be5ff", "600 10px ui-monospace, monospace");
  }

  function drawMeshNode(ctx, name, [cx, cy], mesh) {
    const { formed, leader, tx, warn, tp4 } = mesh;
    const info = formed.get(name) || null;
    const isLeader = info ? info.isLeader : (leader && String(leader) === name);
    const isTx = tx && (tx.src === name || tx.dst === name);
    const isWarn = warn(name);
    circle(ctx, cx, cy, 22);
    ctx.fillStyle = isLeader ? "#111b15" : isTx ? "#101a20" : "#151816";
    if (ctx.fill) ctx.fill();
    ctx.lineWidth = 1.8;
    ctx.strokeStyle = isWarn ? "#ffbe28" : isLeader ? "#00e178" : isTx ? "#00c8ff" : info ? "rgba(0, 225, 120, 0.55)" : "#444d47";
    ctx.stroke();
    fillText(ctx, name, cx, cy - 3, "#ffffff", "600 11px ui-monospace, monospace");

    let sub = tp4 ? "TP4" : "OK";
    if (isWarn) sub = "DRAIN";
    else if (info) sub = info.isLeader ? (info.size >= 4 ? "LEADER" : "TP" + info.size + " LDR") : "TP" + info.size;
    else if (isLeader) sub = "LEADER";
    else if (isTx) sub = tx.src === name ? "TX" : "RX";
    const ink = isWarn ? "#ffbe28" : isLeader ? "#00e178" : isTx ? "#7be5ff" : info ? "#7fe8b0" : "#8e9791";
    fillText(ctx, sub, cx, cy + 9, ink, "500 8px ui-monospace, monospace");
  }

  function drawMeshCanvas(canvas, mesh) {
    const view = setupCanvas(canvas, 0, 170);
    if (!view) return;
    const { ctx, width, height } = view;
    const names = mesh.names;
    if (!names.length) {
      fillText(ctx, "no cluster nodes", width / 2, height / 2, "#859089", "11px ui-monospace, monospace");
      return;
    }
    const coords = meshCoords(names.length, width, height);
    const pos = new Map(names.map((n, i) => [n, coords[i]]));

    // Formed TP groups light up their links.
    const formedEdges = new Set();
    const formed = new Map();
    for (const fg of mesh.formedGroups) {
      if (!fg || !Array.isArray(fg.members) || fg.members.length < 2) continue;
      const members = fg.members.map(String);
      const lead = fg.leader != null ? String(fg.leader) : members[0];
      members.forEach((m, i) => {
        formed.set(m, { size: members.length, isLeader: m === lead });
        for (const other of members.slice(i + 1)) formedEdges.add(pairKey(m, other));
      });
    }
    const isActive = (key) => mesh.tp4 || formedEdges.has(key);
    const buckets = meshEdges(mesh.edges, pos);
    drawMeshEdges(ctx, buckets, isActive);

    // Highlight the last successful transfer only along a configured RDMA edge.
    const tx = isLastTxSuccess(mesh.lastTx) ? mesh.lastTx : null;
    const txKey = tx && tx.src && tx.dst ? pairKey(tx.src, tx.dst) : null;
    const isRdmaTx = tx && String(tx.transport || "rdma").toLowerCase() !== "relay";
    for (const bucket of buckets.values()) {
      if (bucket.links.length < 2 || (txKey && isRdmaTx && txKey === bucket.key)) continue;
      drawMeshBadge(ctx, bucket, isActive(bucket.key));
    }
    if (txKey && isRdmaTx && buckets.has(txKey)) drawMeshTransfer(ctx, pos.get(tx.src), pos.get(tx.dst), tx, width);

    const nodeInfo = { formed, tx, leader: mesh.leader, warn: mesh.warn, tp4: mesh.tp4 };
    names.forEach((name, i) => drawMeshNode(ctx, name, coords[i], nodeInfo));
  }

  // ---- shared widgets ----

  function sessionChip(key) {
    if (!key) return span({ className: "sess-chip", title: "No session key" });
    const s = String(key);
    let h1 = 5381;
    let h2 = 33;
    for (let i = 0; i < s.length; i += 1) {
      h1 = ((h1 << 5) + h1 + s.charCodeAt(i)) >>> 0;
      h2 = ((h2 << 3) + h2 + s.charCodeAt(i) * 7) >>> 0;
    }
    const c1 = CHIP_PALETTE[h1 % CHIP_PALETTE.length];
    const c2 = CHIP_PALETTE[h2 % CHIP_PALETTE.length];
    return span({ className: "sess-chip", title: "sticky " + s },
      [c1, c2, c2, c1].map((c) => span({ style: "background:" + c })));
  }

  function makeCell(label, value, sub) {
    return div("cell", div("tile-label", label), div("tile-val", value), div("tile-sub", sub || ""));
  }

  function buildSegmentedMeter(pctVal, color, activeSegs, total) {
    const active = Math.max(1, Math.min(total, activeSegs || total));
    const pct = pctVal != null && fin(pctVal) ? Math.min(100, Math.max(0, pctVal)) : 0;
    const filled = (pct / 100) * active;
    return div("seg-meter", Array.from({ length: total }, (_, i) => {
      if (i >= active) return span("seg-cell is-stop");
      const frac = Math.min(1, Math.max(0, filled - i));
      const style = "width:" + (frac * 100).toFixed(0) + "%;background:" + color;
      return span("seg-cell", frac > 0.02 ? span({ className: "seg-cell-fill", style }) : null);
    }));
  }

  // ---- cluster facts ----

  const obj = (v) => (v && typeof v === "object" ? v : {});
  const switcherOf = (cl) => obj(cl.switcher && typeof cl.switcher === "object" ? cl.switcher : cl.switch);
  const formedOf = (sw) => (Array.isArray(sw.formed) ? sw.formed : []);

  const displayNodes = (state) => (state && Array.isArray(state.nodes) ? state.nodes.filter(Boolean) : []);

  function findDisplayNode(name, boxName) {
    return displayNodes(lastDisplay).find((n) => (boxName && n.name === boxName) || n.name === name) || null;
  }

  // ---- telemetry strip ----

  const numOf = (o, key) => (o && o[key] != null && fin(o[key]) ? o[key] : null);

  function newHost(name, b) {
    const dn = findDisplayNode(name, b.box);
    const dispMemPct = numOf(dn, "mem");
    return {
      dn, gpu: numOf(dn, "gpu"), cpu: numOf(dn, "cpu"), watts: numOf(dn, "watts"), temp: numOf(dn, "temp"), dispMemPct,
      dispMemFromAgent: Boolean(dn && dn.source === "agent" && dispMemPct != null),
      memUsed: null, memCap: null, cpuCores: null, gpuCores: null, chip: null,
    };
  }

  function addBackendToHost(h, b, liveSampler) {
    const l = b.latest || {};
    const dn = h.dn;
    if (liveSampler && h.gpu == null) h.gpu = numOf(l, "gpu_pct");
    if (liveSampler && numOf(l, "memory_gb") != null) h.memUsed = (h.memUsed || 0) + l.memory_gb;
    if (h.memCap == null) h.memCap = positive(b.mem_total_gb) || positive(dn && dn.mem_total_gb);
    h.cpuCores = h.cpuCores || b.cpu_cores || (dn && dn.cpu_cores) || null;
    h.gpuCores = h.gpuCores || b.gpu_cores || (dn && dn.gpu_cores) || null;
    h.chip = h.chip || b.chip || (dn && dn.chip) || null;
  }

  // Host-level measurements are deduplicated by box so several backends on one host are never multiplied.
  function aggregateTelemetry() {
    const hasDisplay = Boolean(lastDisplay && Array.isArray(lastDisplay.nodes));
    const backends = (lastBackends && lastBackends.backends) || {};
    const dispNodes = displayNodes(lastDisplay);
    const hosts = new Map();
    const countedDispHosts = new Set();
    const dec = [];
    const pre = [];
    let preBurstSum = 0;
    let preLast = null;
    let activeNodes = 0;
    let prefillNodes = 0;

    for (const name of Object.keys(backends).sort()) {
      const b = backends[name] || {};
      const l = b.latest || {};
      const liveSampler = Boolean(backendsPollOk && b.ok === true);
      const hostKey = b.box || name;
      if (!hosts.has(hostKey)) hosts.set(hostKey, newHost(name, b));
      const h = hosts.get(hostKey);
      addBackendToHost(h, b, liveSampler);
      const dn = h.dn;
      let decRate = liveSampler ? numOf(l, "decode_tps") : null;
      let preRate = liveSampler ? numOf(l, "prefill_tps") : null;
      if ((decRate == null || preRate == null) && dn && !countedDispHosts.has(hostKey)) {
        countedDispHosts.add(hostKey);
        if (decRate == null) decRate = numOf(dn, "dec");
        if (preRate == null) preRate = numOf(dn, "pre");
      }
      if (!(dn && dn.tp != null)) {
        if (decRate != null) dec.push(decRate);
        if (preRate != null) pre.push(preRate);
        const last = liveSampler ? positive(l.prefill_last) : null;
        if (last != null) {
          const age = atLeast0(l.prefill_last_age) || 0;
          if (age <= 30 && (!preLast || age < preLast.age)) preLast = { val: last, age };
          if ((preRate == null || preRate <= 0) && age <= 2.5) preBurstSum += last;
        }
      }
      if ((liveSampler && l.running > 0) || (decRate || 0) > 0.5) activeNodes += 1;
      if ((liveSampler && l.prefilling > 0) || (preRate || 0) > 50) prefillNodes += 1;
    }

    if (hosts.size) {
      for (const dn of dispNodes) {
        const hostKey = dn.name ? String(dn.name) : "";
        if (!hostKey || hosts.has(hostKey)) continue;
        const h = newHost(hostKey, {});
        addBackendToHost(h, {}, false);
        hosts.set(hostKey, h);
      }
    }

    const list = hosts.size ? Array.from(hosts.values()) : dispNodes.map((dn) => ({
      gpu: dn.gpu, cpu: dn.cpu, watts: dn.watts, temp: dn.temp,
      cpuCores: dn.cpu_cores, gpuCores: dn.gpu_cores, chip: dn.chip,
    }));
    if (!hosts.size) {
      for (const dn of dispNodes) {
        if (!dn.tp && numOf(dn, "dec") != null) dec.push(dn.dec);
        if (!dn.tp && numOf(dn, "pre") != null) pre.push(dn.pre);
      }
    }

    const sum = (a) => (a.length ? a.reduce((x, y) => x + y, 0) : null);
    const avg = (a) => (a.length ? sum(a) / a.length : null);
    const column = (key) => list.map((h) => h[key]).filter((v) => v != null);
    const chipCounts = new Map();
    for (const chip of list.map((h) => h.chip).filter(Boolean)) chipCounts.set(chip, (chipCounts.get(chip) || 0) + 1);

    // Memory numerator and denominator must come from the same hosts; display % is only for display-only mode.
    let matchedUsed = 0;
    let matchedCap = 0;
    let anyUsed = 0;
    for (const h of hosts.values()) {
      const used = h.dispMemFromAgent && h.memCap > 0 ? (h.memCap * h.dispMemPct) / 100 : h.memUsed;
      if (used == null) continue;
      anyUsed += used;
      if (h.memCap != null) {
        matchedUsed += used;
        matchedCap += h.memCap;
      }
    }
    const hostMem = matchedCap > 0 ? Math.min(100, (100 * matchedUsed) / matchedCap) : null;
    const preTotal = sum(pre);
    return {
      hasDisplay,
      hostCount: hosts.size || dispNodes.length,
      gpu: avg(column("gpu")), cpu: avg(column("cpu")), watts: sum(column("watts")), temp: avg(column("temp")),
      mem: hosts.size ? hostMem : avg(dispNodes.map((n) => n.mem).filter((v) => v != null)),
      cpuSamples: column("cpu").length,
      cpuCores: sum(column("cpuCores").filter(Boolean)) || 0,
      gpuCores: sum(column("gpuCores").filter(Boolean)) || 0,
      chips: Array.from(chipCounts, ([chip, cnt]) => cnt + "× " + chip).join(" + "),
      matchedUsed, matchedCap, anyUsed,
      dec: sum(dec), pre: preTotal,
      preSample: preTotal != null ? Math.max(preTotal, preBurstSum) : (preBurstSum > 0 ? preBurstSum : null),
      preLast, activeNodes, prefillNodes,
    };
  }

  function recordTelemetry() {
    const t = aggregateTelemetry();
    for (const key of ["gpu", "cpu", "mem", "watts", "dec"]) pushHist(clusterHist[key], t[key]);
    pushHist(clusterHist.pre, t.preSample);
  }

  function prefillKpi(t) {
    const live = t.pre != null && t.pre > 0;
    const last = t.preLast;
    let val = "—";
    if (live) val = fmtRateCompact(t.pre);
    else if (last) val = fmtRateCompact(last.val);
    else if (t.pre != null) val = fmtRateCompact(t.pre);
    let sub = t.pre != null ? "quiet" : "no sample";
    if (live) sub = t.prefillNodes ? t.prefillNodes + " burst" : "live";
    else if (last) sub = "last " + (last.age < 1 ? "now" : Math.round(last.age) + "s ago");
    const valColor = !live && last ? "rgba(255, 190, 40, 0.72)" : "#ffbe28";
    return ["Prefill", val, t.pre != null || last ? "tok/s" : "", sub, "#ffbe28", clusterHist.pre, valColor];
  }

  // [label, value, unit, sub, color, history, valueColor]
  function telemetrySpecs(t) {
    const rounded = (label, v, unit, sub, color, hist) =>
      [label, v != null ? Math.round(v) : "—", v != null ? unit : "", sub, color, hist];
    const chipSub = t.chips || (t.hostCount ? t.hostCount + " nodes" : "—");
    const coreSub = t.cpuCores || t.gpuCores
      ? t.cpuCores + "c / " + t.gpuCores + "g"
      : (t.cpuSamples ? "host avg" : "agent off");
    let memSub = t.anyUsed > 0 ? Math.round(t.anyUsed) + " GB" : "—";
    if (t.matchedCap > 0) memSub = Math.round(t.matchedUsed) + " / " + Math.round(t.matchedCap) + " GB";
    const pwrSub = t.temp != null ? "avg " + t.temp.toFixed(1) + "°C" : "agent off";
    return [
      rounded("GPU", t.gpu, "%", chipSub, "#00c8ff", clusterHist.gpu),
      rounded("CPU", t.cpu, "%", coreSub, "#95adff", clusterHist.cpu),
      rounded("Memory", t.mem, "%", memSub, "#c77dff", clusterHist.mem),
      rounded("Power", t.watts, "W", pwrSub, "#cfd6e0", clusterHist.watts),
      ["Decode", t.dec != null ? fmtRateCompact(t.dec) : "—", t.dec != null ? "tok/s" : "",
        t.dec != null ? t.activeNodes + " active" : "no sample", "#00e178", clusterHist.dec, "#00e178"],
      prefillKpi(t),
    ];
  }

  const displayLayouts = (state) =>
    (Array.isArray(state.layouts) && state.layouts.length ? state.layouts : DEFAULT_LAYOUTS);
  const frameUrl = (layout) => ROUTES.displayFrame + "?layout=" + encodeURIComponent(layout) + "&t=" + frameTick;

  // Inline Pixoticker control strip inside the telemetry strip.
  function renderPixoStrip() {
    const enabled = Boolean(obj(lastDisplay.mirror).enabled);
    const mirrorBtn = $("overview-mirror-btn");
    if (mirrorBtn) {
      mirrorBtn.classList.toggle("is-on", enabled);
      mirrorBtn.textContent = enabled ? "● Mirror" : "○ Off";
      mirrorBtn.dataset.enabled = enabled ? "1" : "0";
    }
    const layouts = displayLayouts(lastDisplay);
    const pinned = lastDisplay.layout || "auto";
    const current = lastDisplay.current || layouts[0];
    const modesWrap = $("overview-pixo-modes");
    if (modesWrap) {
      const glyphs = [];
      const glyphButton = (cls, title, layout, content) => el("button",
        { type: "button", className: "pixo-glyph-btn" + cls, title, dataset: { layout } }, content);
      const btns = [glyphButton(pinned === "auto" ? " is-active" : "", "Auto rotate layouts", "auto", "A")];
      for (const name of layouts) {
        const isPinned = pinned === name;
        const isAutoCur = pinned === "auto" && current === name;
        const gc = el("canvas", { width: "12", height: "10" });
        glyphs.push([gc, name, isPinned ? "#070908" : isAutoCur ? "#00c8ff" : "#9ba59f"]);
        const cls = isPinned ? " is-active" : isAutoCur ? " is-current" : "";
        btns.push(glyphButton(cls, "Layout: " + name + (isAutoCur ? " (auto active)" : ""), name, gc));
      }
      releaseCanvases(modesWrap);
      modesWrap.replaceChildren(...btns);
      scheduleDraw("glyphs", () => {
        for (const args of glyphs) drawLayoutGlyph(...args);
      });
    }
    refreshOverviewFrame();
  }

  function renderTelemetryStrip() {
    const kpisWrap = $("overview-cluster-kpis");
    if (!kpisWrap) return;
    if (!lastBackends && !sourceErrors.has("backends")) return;
    setLoaded("overview-telemetry-strip");
    const t = aggregateTelemetry();
    const strip = $("overview-telemetry-strip");
    if (strip) strip.classList.toggle("no-pixoticker", !t.hasDisplay);
    const sparks = [];
    const items = telemetrySpecs(t).map(([label, val, unit, sub, color, hist, valColor]) => {
      const canvas = el("canvas", { className: "ckpi-spark", width: "46", height: "15" });
      sparks.push([canvas, hist, color]);
      return div("ckpi",
        span("ckpi-label", span({ className: "ckpi-dot", style: "background:" + color }), label),
        span({ className: "ckpi-val", style: valColor ? "color:" + valColor : null },
          String(val), unit ? span("unit", unit) : null),
        div("ckpi-spark-row", span("ckpi-sub", sub), canvas));
    });
    releaseCanvases(kpisWrap);
    kpisWrap.replaceChildren(...items);
    if (activeTab === "overview") {
      scheduleDraw("telemetry", () => {
        for (const args of sparks) drawMiniSpark(...args);
      });
    }
    if (t.hasDisplay) renderPixoStrip();
  }

  // ---- overview node cards ----

  const statsLayoutMap = () => {
    const cl = obj(lastStats && lastStats.cluster);
    const top = lastStats && lastStats.layout;
    return top && typeof top === "object" ? top : obj(cl.layout);
  };

  function formatModelCounts(countsMap, limit) {
    const entries = Array.from(countsMap.entries()).sort((a, b) => b[1] - a[1]);
    if (!entries.length) return "";
    if (entries.length === 1) return entries[0][0];
    const shown = limit ? entries.slice(0, limit) : entries;
    const text = shown.map(([m, n]) => (n > 1 ? m + " ×" + n : m)).join(", ");
    return limit && entries.length > limit ? text + ", …" : text;
  }

  const countInto = (map, value) => {
    if (value) map.set(String(value), (map.get(String(value)) || 0) + 1);
  };

  function collectNodeRequestActivity(node) {
    const reqModels = new Map();
    const reqClients = new Map();
    const req = obj(lastRequests);
    for (const r of Array.isArray(req.inflight) ? req.inflight : []) {
      if (!r || r.group !== node) continue;
      countInto(reqModels, r.model);
      countInto(reqClients, r.ua || r.client);
    }
    const hit = (Array.isArray(req.recent) ? req.recent : []).find((r) => r && r.group === node && r.model);
    return { reqModels, reqClients, recentModel: hit ? String(hit.model) : null };
  }

  function isExclusiveLatchJob(j) {
    return Boolean(
      j && (
        j.gpu === true
        || j.classification === "exclusive"
        || j.classification === "benchmark"
        || j.mode === "isolated"
        || j.mode === "exclusive"
      )
    );
  }

  function formatLatchJobSpec(job) {
    const label = (job && (job.owner || job.name)) || "latch";
    const res = [
      job.gpu === true ? "GPU" : job.gpu === false ? "CPU" : null,
      fin(job.cpu_cores) ? job.cpu_cores + "c" : null,
      positive(job.memory_mib)
        ? (job.memory_mib >= 1024 ? Math.round(job.memory_mib / 1024) + "G" : Math.round(job.memory_mib) + "M")
        : null,
      fin(job.elapsed_s) ? fmtLeaseDur(Math.max(0, Math.floor(job.elapsed_s))) : null,
    ].filter((v) => v != null);
    return res.length ? label + " (" + res.join(" · ") + ")" : label;
  }

  function latchState(g, lay, dn) {
    const latch = dn && dn.latch && typeof dn.latch === "object" ? dn.latch : null;
    const jobs = Array.isArray(latch && latch.jobs) ? latch.jobs.filter((j) => j && j.state !== "complete") : [];
    const running = jobs.filter((j) => j.state === "running");
    const gpuJob = running.find((j) => j.gpu === true) || null;
    const exclusiveJob = gpuJob || running.find(isExclusiveLatchJob) || null;
    const cpuJobs = running.filter((j) => !isExclusiveLatchJob(j));
    const queuedCpuJobs = jobs.filter((j) => j.state !== "running" && !isExclusiveLatchJob(j));
    const isBorrowed = Boolean((lay && lay.borrowed) || g.borrowed || g.state === "borrowed");
    const gpuReserved = Boolean(latch && latch.gpu_reserved);
    const isExclusiveLatch = !isBorrowed && (
      Boolean(latch && (latch.isolated || latch.gpu_reserved)) || Boolean(exclusiveJob)
    );
    const gpuLease = Boolean(gpuJob) || gpuReserved;
    const primaryJob = exclusiveJob || null;
    const hasRotationLease = isBorrowed || isExclusiveLatch;
    const who = (lay && (lay.owner || lay.lessee))
      || (primaryJob && (primaryJob.owner || primaryJob.name))
      || (lay && lay.hold)
      || (lay && lay.holder != null ? "pid " + lay.holder : null)
      || (hasRotationLease ? "latch" : null);
    const state = {
      isBorrowed, isExclusiveLatch, gpuLease, leaseWho: who, lay,
      cpuJobCount: cpuJobs.length,
      queuedCpuJobCount: queuedCpuJobs.length,
      cpuJobsTooltip: cpuJobs.length
        ? cpuJobs.slice(0, 3).map(formatLatchJobSpec).join(", ")
          + (cpuJobs.length > 3 ? " +" + (cpuJobs.length - 3) + " more" : "")
        : queuedCpuJobs.length
          ? queuedCpuJobs.slice(0, 3).map(formatLatchJobSpec).join(", ")
          : "",
    };
    state.leaseDurText = leaseDuration(lay, primaryJob);
    state.leaseTooltip = leaseTooltip(state, primaryJob);
    return state;
  }

  function leaseDuration(lay, job) {
    const elapsedSince = (s) => fmtLeaseDur(Math.max(0, Math.floor(s)));
    if (lay && fin(lay.start)) {
      const elapsed = elapsedSince(Date.now() / 1000 - lay.start);
      return positive(lay.max_s) ? elapsed + " / " + fmtLeaseDur(lay.max_s) : elapsed;
    }
    return job && fin(job.elapsed_s) ? elapsedSince(job.elapsed_s) : "";
  }

  function leaseTooltip(s, job) {
    const { lay, leaseWho: who } = s;
    const parts = [];
    if (s.isBorrowed) {
      parts.push("Out of inference rotation — leased by: " + (who || "latch"));
    } else if (s.isExclusiveLatch) {
      parts.push(
        (s.gpuLease ? "GPU" : "Exclusive")
        + " Latch job running while still in rotation: " + (who || "latch")
      );
    }
    if (lay && lay.hold && lay.hold !== who) parts.push("hold: " + lay.hold);
    if (lay && lay.phase) parts.push("phase: " + lay.phase);
    if (lay && lay.holder != null) parts.push("pid: " + lay.holder);
    if (s.leaseDurText) parts.push("elapsed: " + s.leaseDurText);
    if (job) {
      const res = [
        job.gpu === true ? "GPU" : job.gpu === false ? "CPU-only" : null,
        fin(job.cpu_cores) ? job.cpu_cores + "c" : null,
        positive(job.memory_mib) ? Math.round(job.memory_mib / 1024) + "G" : null,
        job.mode || null,
      ].filter((v) => v != null);
      if (res.length) parts.push(res.join(" · "));
      if (job.blocked_by) parts.push("blocked: " + job.blocked_by);
      if (job.name && job.name !== who) parts.push("latch job: " + job.name + " (" + job.state + ")");
    }
    if (lay && lay.cmd) parts.push("cmd: " + lay.cmd);
    return parts.join(" · ");
  }

  function sidecarState(name) {
    const sc = lastStats && lastStats.sidecar;
    const box = sc && sc.enabled && sc.boxes ? sc.boxes[name] || null : null;
    const scOwner = box && box.owner ? String(box.owner) : "primary";
    const scLoaded = box && Array.isArray(box.loaded_models) ? box.loaded_models.filter(Boolean).map(String) : [];
    const scInflight = finOr(box && box.sidecar_inflight, 0);
    return {
      scOwner, scLoaded, scInflight,
      scIdleS: finOr(box && box.idle_s, null),
      hasSidecar: Boolean(box && (scOwner !== "primary" || scLoaded.length > 0 || scInflight > 0)),
    };
  }

  function sleepState(name) {
    const sl = lastStats && lastStats.cluster && lastStats.cluster.idle_sleep;
    const node = sl && sl.enabled && sl.nodes && Object.prototype.hasOwnProperty.call(sl.nodes, name)
      ? sl.nodes[name] || null
      : null;
    const sleepPhase = node && node.state ? String(node.state) : null;
    const sleepSince = finOr(node && node.since, null);
    const sleepError = node && node.last_error ? String(node.last_error) : null;
    const isSleeping = sleepPhase === "sleeping" || sleepPhase === "dispatching";
    const isWaking = sleepPhase === "waking";
    const isWakeFailed = sleepPhase === "wake_failed";
    const sleepDurText = sleepSince != null ? fmtDur(Math.max(0, Date.now() / 1000 - sleepSince)) : null;
    return {
      sleepError, sleepDurText,
      isSleeping, isWaking, isWakeFailed,
      hasIdleSleep: isSleeping || isWaking || isWakeFailed,
    };
  }

  function hardwareFacts(b, dn) {
    const pick = (key) => b[key] || (dn && dn[key]) || null;
    return { chip: pick("chip"), cpuCores: pick("cpu_cores"), gpuCores: pick("gpu_cores"), memTotal: pick("mem_total_gb") };
  }

  function nodeMetrics(name, groups, backends, layoutMap, boxOverride) {
    const g = groups[name] || {};
    const b = backends[name] || {};
    const l = b.latest || {};
    const boxName = boxOverride || b.box || g.box || name;
    const dn = findDisplayNode(name, boxName);
    const latch = latchState(g, layoutMap[name] || layoutMap[boxName] || null, dn);
    const sl = sleepState(name);
    const isDown = Boolean(g.down || g.state === "down");
    const isLeaseHeld = latch.isBorrowed || (isDown && latch.isExclusiveLatch);
    const isSleepOffline = !isLeaseHeld && (sl.isSleeping || sl.isWaking);
    const isWakeFailOffline = !isLeaseHeld && sl.isWakeFailed;
    const liveSampler = Boolean(backendsPollOk && b.ok === true);
    const live = (key) => (liveSampler ? l[key] : null);
    const shared = (key, sampled) => (dn && dn[key] != null ? dn[key] : sampled);
    const dec = shared("dec", live("decode_tps"));
    const pre = shared("pre", live("prefill_tps"));
    const preLastAge = liveSampler ? atLeast0(l.prefill_last_age) : null;
    const preLast = liveSampler && (preLastAge == null || preLastAge <= 30) ? positive(l.prefill_last) : null;
    const running = liveSampler && l.running != null ? l.running : (g.inflight || 0);
    const waiting = liveSampler ? finOr(l.waiting, null) : null;
    const prefilling = liveSampler ? (l.prefilling || 0) : 0;
    const isBurst = !isDown && (prefilling > 0 || (pre != null && pre > 100));
    const isActive = !isDown && (running > 0 || (waiting != null && waiting > 0) || isBurst || (dec != null && dec > 0.5));
    let mood = isBurst ? "burst" : isActive ? "busy" : "sleep";
    if (isWakeFailOffline) mood = "down";
    else if (isDown) mood = isLeaseHeld || isSleepOffline ? "sleep" : "down";
    const hw = hardwareFacts(b, dn);
    const memGb = liveSampler ? l.memory_gb : null;
    const hostMemPct = numOf(dn, "mem");
    const hostMemGb = hostMemPct != null && hw.memTotal > 0 ? (hw.memTotal * hostMemPct) / 100 : null;
    let memPct = hostMemPct;
    if (memPct == null && memGb != null && hw.memTotal) memPct = Math.min(100, (100 * memGb) / hw.memTotal);
    const sessions = Array.isArray(b.sessions) ? b.sessions : [];
    const isLeasedOffline = isDown && isLeaseHeld;
    const isLeasingOnline = !isDown && latch.isBorrowed;
    const isOutOfRotationLease = isLeasedOffline || isLeasingOnline;
    const isGpuContention = !isDown && latch.isExclusiveLatch;
    return Object.assign({
      g, b, series: b.series || {}, boxName, isDown,
      isSleepOffline, isWakeFailOffline,
      isHardDown: isDown && !isLeaseHeld && !isSleepOffline && !isWakeFailOffline,
      isLeasedOffline, isLeasingOnline, isOutOfRotationLease, isGpuContention,
      isDraining: !isOutOfRotationLease && !sl.hasIdleSleep && Boolean(
        g.drained || g.draining || g.state === "drained" || g.state === "draining"
        || (latch.lay && (latch.lay.drained || latch.lay.draining))
      ),
      samplerDown: Boolean(!isDown && !sl.hasIdleSleep && lastBackends && Object.prototype.hasOwnProperty.call(backends, name) && b.ok === false),
      dec, pre, preLast, preLastAge, running, waiting, prefilling, isActive, mood, hw,
      gpuPct: shared("gpu", live("gpu_pct")),
      cpuPct: shared("cpu", null),
      memGb, hostMemGb, hostMemPct, memPct,
      dispMemGb: hostMemGb != null ? hostMemGb : memGb,
      temp: shared("temp", null),
      watts: shared("watts", null),
      hitRate: obj(b.window_5m).cache_hit_rate != null ? b.window_5m.cache_hit_rate : null,
      sessions,
      stickyCount: g.sessions || sessions.length || 0,
    }, latch, sl, sidecarState(name));
  }

  // Formed TP2/TP4 groups render as one chassis and followers inherit their leader's activity.
  function tpUnits(names, groups, cl, staticPeers) {
    const sw = switcherOf(cl);
    const memberToGroup = new Map();
    const add = (groupName, members) => {
      const info = { groupName, width: members.length, leaderName: members[0], members };
      for (const m of members) memberToGroup.set(m, info);
    };
    for (const fg of formedOf(sw)) {
      const members = Array.isArray(fg && fg.members) ? fg.members.filter((m) => names.includes(m)) : [];
      if (members.length >= 2) add(String((fg && (fg.group || fg.name)) || ("TP" + members.length)), members);
    }
    const leader = cl.leader || sw.leader || null;
    const mode = String(cl.mode || sw.mode || "tp1").toLowerCase();
    if (!memberToGroup.size && mode === "tp4" && leader && names.includes(String(leader))) {
      const live = names.filter((n) => !obj(groups[n]).down && obj(groups[n]).state !== "down");
      if (live.length >= 2) add("TP4", [String(leader), ...live.filter((n) => n !== String(leader))]);
    }
    if (!memberToGroup.size && staticPeers.length) {
      const configured = names.filter((n) => !staticPeers.includes(n));
      const staticLeader = configured.length === 1
        ? configured[0]
        : (leader && configured.includes(String(leader)) ? String(leader) : null);
      const nameWidthMatch = staticLeader ? /^T([248])$/i.exec(staticLeader) : null;
      const modeWidthMatch = /^tp([248])$/i.exec(mode);
      const declaredWidth = nameWidthMatch
        ? Number(nameWidthMatch[1])
        : (modeWidthMatch ? Number(modeWidthMatch[1]) : 0);
      if (staticLeader && declaredWidth >= 2) {
        const peerSlice = staticPeers.slice(0, declaredWidth - 1);
        if (peerSlice.length) add(staticLeader, [staticLeader, ...peerSlice]);
      }
    }
    return memberToGroup;
  }

  // Requested inflight > active session > loaded backend > recent requested.
  function modelSummary(rm, activity, sessions, loadedModel, isActive) {
    const sessModels = new Map();
    for (const s of sessions) countInto(sessModels, s.model);
    const loaded = loadedModel ? String(loadedModel) : null;
    const { reqModels, recentModel } = activity;
    if (!rm.isDown && reqModels.size > 0) {
      const other = loaded && (reqModels.size > 1 || !reqModels.has(loaded)) ? " · Loaded: " + loaded : "";
      return ["active", formatModelCounts(reqModels, 2), "Requested: " + formatModelCounts(reqModels, 0) + other];
    }
    if (!rm.isDown && sessModels.size > 0) {
      return ["active", formatModelCounts(sessModels, 2), "Active: " + formatModelCounts(sessModels, 0)];
    }
    if (loaded) {
      const last = recentModel && recentModel !== loaded ? " · Last requested: " + recentModel : "";
      return [!rm.isDown && isActive ? "active" : "idle", loaded, "Loaded: " + loaded + last];
    }
    return recentModel ? ["idle", recentModel, "Last requested: " + recentModel] : ["empty", "", ""];
  }

  function clientSummary(rm, tp, activity, sessions) {
    const who = (prefix, name) => prefix + name + (rm.leaseDurText ? " · " + rm.leaseDurText : "");
    if (rm.isLeasedOffline) return who("latch: ", rm.leaseWho || "latch");
    if (rm.isSleepOffline) return rm.isWaking ? "waking via WoL…" : "idle sleep";
    if (rm.isWakeFailOffline) return rm.sleepError || "wake failed";
    if (rm.isDown) return rm.g.last_error || rm.b.note || "offline";
    if (tp.isFollower) return "TP" + tp.info.width + " linked → " + tp.info.leaderName;
    const counts = new Map();
    for (const s of sessions) countInto(counts, s.client);
    const clients = counts.size > 0 ? counts : activity.reqClients;
    if (clients.size > 0) {
      return Array.from(clients, ([c, n]) => (n > 1 ? c + " ×" + n : c)).slice(0, 2).join(", ");
    }
    if (rm.isLeasingOnline && rm.leaseWho) return who("leasing: ", rm.leaseWho);
    return "";
  }

  function slotPips(running, waiting, prefilling, sticky) {
    const count = Math.max(4, Math.min(8, Math.max(running + prefilling + waiting, sticky)));
    const kinds = [
      [waiting, "pip wait", "Queued (waiting)"],
      [prefilling, "pip pre", "Prefilling"],
      [Math.max(0, running - prefilling), "pip dec", "Decoding"],
      [Math.max(0, sticky - running), "pip warm", "Warm sticky prefix"],
    ];
    const filled = kinds.flatMap(([n, cls, title]) => Array(Math.max(0, Math.ceil(n))).fill([cls, title]));
    return Array.from({ length: count }, (_, i) => {
      const [cls, title] = filled[i] || ["pip", "Free slot"];
      return span({ className: cls, title });
    });
  }

  const shortWho = (who) => (who && who.length > 18 ? who.slice(0, 16) + "…" : who);

  function headBadges(rm, tp, live) {
    const { waiting, running, prefilling, samplerDown } = live;
    const list = [];
    if (!tp.isFollower && waiting != null && waiting > 0) {
      list.push(badge(waiting >= 3 ? "st-err" : "st-warn", "Q " + waiting,
        waiting + " queued · " + running + " running · " + prefilling + " prefilling"));
    }
    if (rm.isLeasedOffline) return list.concat(badge("st-lease", "LEASED", rm.leaseTooltip || "Node leased via Latch"));
    if (rm.isSleepOffline) {
      const tip = rm.isWaking
        ? "Waking via Wake-on-LAN"
        : ("Idle sleep" + (rm.sleepDurText ? " · " + rm.sleepDurText : ""));
      return list.concat(badge(rm.isWaking ? "st-waking" : "st-sleep", rm.isWaking ? "WAKING" : "SLEEPING", tip));
    }
    if (rm.isWakeFailOffline) {
      return list.concat(badge("st-err", "WAKE FAILED", rm.sleepError || "Wake-on-LAN did not complete"));
    }
    if (rm.isHardDown) return list.concat(badge("st-err", "DOWN"));
    const who = shortWho(rm.leaseWho);
    const labelled = (prefix, fallback) => (who ? prefix + " · " + who : fallback);
    if (rm.isLeasingOnline) {
      list.push(badge("st-lease", labelled("LEASING", "LEASING"), rm.leaseTooltip || "Draining node out of rotation for Latch lease"));
    } else if (rm.isGpuContention) {
      const prefix = rm.gpuLease ? "GPU LATCH" : "EXCL LATCH";
      list.push(badge("st-warn", labelled(prefix, prefix), rm.leaseTooltip || "GPU/exclusive Latch job running while node is still in rotation"));
    }
    if (!tp.info && rm.isDraining) list.push(badge("st-warn", "Draining", "Draining active requests on this node"));
    if (rm.hasSidecar) {
      let label = rm.scInflight > 0 ? "Sidecar · " + rm.scInflight + "r" : "Sidecar";
      if (rm.scOwner === "switching_to_sidecar" || rm.scOwner === "switching_to_primary") label = "Switching";
      const tips = ["Sidecar (" + rm.scOwner + ")"];
      if (rm.scLoaded.length) tips.push("Loaded: " + rm.scLoaded.join(", "));
      if (rm.scIdleS != null) tips.push("idle " + Math.round(rm.scIdleS) + "s");
      list.push(badge("st-sidecar", label, tips.join(" · ")));
    }
    if (samplerDown) list.push(badge("st-warn", "metrics off", rm.b.note || "Metrics sampler unavailable"));
    return list;
  }

  function cpuRowTitle(rm) {
    if (rm.isOutOfRotationLease) return "CPU utilization";
    if (rm.cpuJobCount > 0) {
      const noun = rm.cpuJobCount > 1 ? "Concurrent CPU jobs" : "Concurrent CPU job";
      return "CPU utilization · " + noun + " (inference unaffected): " + rm.cpuJobsTooltip;
    }
    if (rm.queuedCpuJobCount > 0) {
      return "CPU utilization · Queued CPU job (inference unaffected): " + rm.cpuJobsTooltip;
    }
    return "CPU utilization";
  }

  function cpuRowValue(rm, pctText) {
    const pct = pctText(rm.cpuPct);
    if (!rm.isOutOfRotationLease && rm.cpuJobCount > 0) {
      return [pct, " ", span("hw-bg-tag", rm.cpuJobCount > 1 ? rm.cpuJobCount + "bg" : "bg")];
    }
    return pct;
  }

  function memoryRowTitle(rm) {
    const { memGb, hostMemGb, hostMemPct, scLoaded, hw: { memTotal } } = rm;
    if (hostMemGb != null && memTotal != null) {
      const parts = [
        "Host RAM: " + Math.round(hostMemGb) + " / " + Math.round(memTotal) + " GB (" + Math.round(hostMemPct) + "%)",
      ];
      if (memGb != null) {
        parts.push("Primary engine: " + Math.round(memGb) + " GB");
        const other = Math.round(hostMemGb - memGb);
        if (other >= 2) {
          const models = scLoaded.length ? " (" + scLoaded.join(", ") + ")" : "";
          parts.push((scLoaded.length ? "Sidecar + OS" : "Other / OS") + ": ~" + other + " GB" + models);
        }
      }
      return parts.join(" · ");
    }
    if (memGb == null) return "Unified memory";
    return "Primary engine: " + Math.round(memGb) + (memTotal ? " / " + Math.round(memTotal) + " GB" : " GB");
  }

  const leaseKey = (lay) => ({
    holder: lay && lay.holder != null ? lay.holder : null,
    start: lay && lay.start != null ? lay.start : null,
    cmd: lay && lay.cmd != null ? lay.cmd : null,
  });

  // "Returning…" sticks only to the exact lease that was released, for at most 180 s.
  function isReturningLease(name, rm) {
    const entry = returningLeaseNodes.get(name);
    if (!entry) return false;
    const key = leaseKey(rm.lay);
    const same = ["holder", "start", "cmd"].every((k) => entry[k] === key[k]);
    const returning = rm.isBorrowed && Date.now() - entry.since <= 180000 && same;
    if (!returning) returningLeaseNodes.delete(name);
    return returning;
  }

  function borrowedLeaseRow(name, lay, pending, returning) {
    const uiLease = Boolean(lay && lay.ui_lease);
    const phase = lay && lay.phase ? String(lay.phase) : "leased";
    const phaseText = { stopped: "unloaded · RAM free", drain: "draining…", hold: "holding Latch…" };
    let status = phaseText[phase] || "leased";
    if (!uiLease) status = "CLI lease (" + phase + ")";
    if (returning) status = "returning to service…";
    if (pending === "release") status = "releasing…";
    const release = uiLease ? button({
      className: "node-lease-btn is-release",
      disabled: pending !== null || returning,
      title: returning
        ? "Reloading model and returning " + name + " to service"
        : "Release Latch lease and return " + name + " to service",
    }, () => { releaseNodeLease(name, lay); },
    pending === "release" ? "Releasing…" : returning ? "Returning…" : "Release") : null;
    return div("node-lease-row", span("node-lease-state mono", status), release);
  }

  function leaseForm(name, pending) {
    const owner = el("input", {
      type: "text", className: "node-lease-input mono", placeholder: "owner (optional)", maxlength: "48",
      "aria-label": "Lease owner label", value: leaseOwnerDraft,
    });
    owner.value = leaseOwnerDraft;
    const submitLease = () => {
      const custom = leaseDurationDraft === "custom";
      const hrs = Number(leaseHoursDraft);
      const validCustom = Number.isFinite(hrs) && hrs >= 0.02 && hrs <= 24;
      const secs = custom ? Math.round(hrs * 3600) : Number(leaseDurationDraft);
      if (custom ? !validCustom : !(secs >= 0 && secs <= 86400)) {
        leaseErrors.set(name, custom ? "Enter hours between 0.02 and 24." : "Select a valid lease duration.");
        renderOverviewNodes(true);
        return;
      }
      acquireNodeLease(name, leaseOwnerDraft, secs);
    };
    const onEnterSubmit = (ev) => {
      if (ev.key === "Enter" && pending === null) {
        ev.preventDefault();
        submitLease();
      }
    };
    on(owner, "input", () => { leaseOwnerDraft = owner.value; });
    on(owner, "keydown", onEnterSubmit);
    const durations = [["900", "15m"], ["3600", "1h"], ["14400", "4h"], ["custom", "Custom (h)"], ["0", "Manual"]];
    const duration = el("select", { className: "node-lease-select mono", "aria-label": "Lease duration" },
      durations.map(([value, label]) => el("option", { value }, label)));
    duration.value = leaseDurationDraft;
    on(duration, "change", () => {
      leaseDurationDraft = duration.value;
      leaseErrors.delete(name);
      renderOverviewNodes(true);
      if (leaseDurationDraft === "custom") {
        const input = $("overview-nodes") && $("overview-nodes").querySelector(".node-lease-hours");
        if (input && typeof input.focus === "function") input.focus();
      }
    });
    let hoursRow = null;
    if (leaseDurationDraft === "custom") {
      const hours = el("input", {
        type: "number", className: "node-lease-hours mono", placeholder: "hours",
        min: "0.02", max: "24", step: "any", "aria-label": "Lease duration in hours",
        value: leaseHoursDraft,
      });
      hours.value = leaseHoursDraft;
      on(hours, "input", () => { leaseHoursDraft = hours.value; });
      on(hours, "keydown", onEnterSubmit);
      hoursRow = div("node-lease-custom", hours, span("node-lease-unit mono", "h"));
    }
    const disabled = pending !== null;
    const submit = button({
      className: "node-lease-btn is-primary", disabled,
      title: "Unloads sushi & sidecar models and holds Latch until released or expired",
    }, submitLease, pending === "acquire" ? "Leasing…" : "Lease node");
    const cancel = button({ className: "node-lease-btn", disabled }, () => {
      leaseFormNode = null;
      leaseErrors.delete(name);
      renderOverviewNodes(true);
    }, "Cancel");
    return div("node-lease-form",
      div("node-lease-fields", owner, duration),
      hoursRow,
      div("node-lease-actions", cancel, submit));
  }

  function leaseBar(name, rm, leaseEnabled) {
    const pending = pendingLeaseNodes.get(name) || null;
    const returning = isReturningLease(name, rm);
    const error = leaseErrors.get(name) || null;
    const children = [];
    if (leaseEnabled && rm.isBorrowed) children.push(borrowedLeaseRow(name, rm.lay, pending, returning));
    else if (leaseEnabled && leaseFormNode === name) children.push(leaseForm(name, pending));
    else if (leaseEnabled) {
      const open = () => {
        leaseFormNode = name;
        leaseOwnerDraft = safeGetStorage(LEASE_OWNER_SLOT) || "";
        leaseErrors.delete(name);
        renderOverviewNodes(true);
      };
      const attrs = {
        className: "node-lease-btn", disabled: pending !== null,
        title: "Unload model to free RAM and hold Latch on " + name,
      };
      children.push(div("node-lease-row is-idle", button(attrs, open, pending === "acquire" ? "Leasing…" : "Lease")));
    }
    if (error) children.push(div({ className: "node-lease-err", role: "alert" }, error));
    return children.length ? div("node-lease-bar", children) : null;
  }

  function hwRow(title, key, letter, pct, color, segs, value) {
    return div({ className: "hw-row", title },
      span("hw-key " + key, letter), buildSegmentedMeter(pct, color, segs, 8), span("hw-val", value));
  }

  function rateBlock(title, labelCls, label, numCls, ...value) {
    return div({ className: "rate-block", title },
      span("rate-label" + labelCls, label), span("rate-num" + numCls, ...value));
  }

  function leasedRates(rm) {
    const tip = rm.leaseTooltip;
    return [
      rateBlock(tip || "Node leased via Latch", " pre", "Latch Lease", " is-lease", shortWho(rm.leaseWho) || "held"),
      rateBlock(tip || "", "", rm.lay && rm.lay.phase ? rm.lay.phase : "Elapsed", " is-lease", rm.leaseDurText || "active"),
    ];
  }

  function sleepRates(rm) {
    const label = rm.isWaking ? "Waking…" : rm.isWakeFailed ? "Wake Failed" : "Sleeping";
    const cls = rm.isWakeFailed ? "" : " is-sleep";
    const tip = rm.sleepError || (rm.isWaking ? "Waking node via WoL" : "Node is in coordinated idle sleep");
    return [
      rateBlock(tip, "", "Idle Sleep", cls, label),
      rateBlock(tip, "", "Elapsed", cls, rm.sleepDurText || "—"),
    ];
  }

  function liveRates(isDown, live, isFollower) {
    const { dec, pre, preLast, preLastAge } = live;
    const useLast = !isDown && !(pre != null && pre > 0) && preLast != null;
    const unit = (show) => (!isDown && show ? span("rate-unit", "t/s") : null);
    const lastTip = useLast
      ? "Last prefill: " + fmtInt(Math.round(preLast)) + " tok/s (" +
        (preLastAge != null && preLastAge >= 1 ? Math.round(preLastAge) + "s ago" : "just now") + ")"
      : "";
    const preText = pre != null && pre > 0 ? pre : preLast != null ? preLast : pre;
    return [
      rateBlock(null, " dec", isFollower ? "TP Decode" : "Decode", "",
        isDown ? "OFF" : fmtRateCompact(dec), unit(dec != null)),
      rateBlock(lastTip, " pre", isFollower ? "TP Prefill" : "Prefill", useLast ? " is-last" : "",
        isDown ? "—" : fmtRateCompact(preText), unit(pre != null || preLast != null)),
    ];
  }

  function nodeHead(name, rm, model, badges) {
    const { hw, boxName, b, g } = rm;
    const { chip, cpuCores, gpuCores, memTotal } = hw;
    const at = b.at || g.at;
    const cores = cpuCores || gpuCores ? (cpuCores ? cpuCores + "c" : "?") + "/" + (gpuCores ? gpuCores + "g" : "?") : null;
    const spec = [chip, cores, memTotal ? Math.round(memTotal) + "G" : null].filter(Boolean);
    const specTitle = [
      chip, cpuCores ? cpuCores + " CPU cores" : null, gpuCores ? gpuCores + " GPU cores" : null,
      memTotal ? Math.round(memTotal) + " GB unified" : null, at,
    ].filter(Boolean).join(" · ");
    const [state, label, title] = model;
    const loaded = rm.scLoaded.join(", ");
    const primaryUnloaded = rm.scOwner === "sidecar" && rm.memGb != null && rm.memGb < 32;
    const useSidecar = primaryUnloaded && rm.scLoaded.length;
    const shownState = useSidecar ? (rm.scInflight > 0 ? "active" : "idle") : state;
    return div({ className: "node-head", title: specTitle },
      div("node-head-top",
        div("node-ident", span("node-tag", name), span("node-host", boxName)),
        badges.length ? div("panel-pills", badges) : null),
      div("node-spec", spec.length ? spec.join(" · ") : (at || "—")),
      div("node-model-row",
        div({
          className: "node-model" + (shownState === "empty" ? " is-empty" : shownState === "idle" ? " is-idle" : ""),
          title: useSidecar ? "Sidecar loaded: " + loaded : (title || label || ""),
        }, useSidecar ? rm.scLoaded.join(" + ") : (label || "—")),
        rm.scLoaded.length && !primaryUnloaded
          ? span({ className: "node-sidecar-tag", title: "Sidecar loaded: " + loaded },
            "+ " + rm.scLoaded.map(fmtModelShort).join(", "))
          : null));
  }

  function nodeFoot(rm, tp, live, clientLabel) {
    const { running, waiting, prefilling, stickyCount } = live;
    const { isDown, isOutOfRotationLease } = rm;
    const queued = waiting != null ? " · " + waiting + " queued" : "";
    const clientCls = isOutOfRotationLease ? " is-leased" : tp.isFollower ? " is-tp-link" : "";
    let stat = null;
    if (!isDown && (running > 0 || (waiting != null && waiting > 0))) {
      const heat = waiting != null && waiting >= 3 ? " is-hot" : waiting != null && waiting > 0 ? " is-warm" : "";
      stat = span({ className: "node-q-stat" + heat, title: running + " running" + queued },
        waiting != null && waiting > 0 ? running + "r · " + waiting + "q" : running + "r");
    }
    return div("node-chassis-foot",
      span({
        className: "node-client" + (clientLabel ? "" : " is-empty") + clientCls,
        title: isOutOfRotationLease && rm.leaseTooltip ? rm.leaseTooltip : (clientLabel || ""),
      }, clientLabel || "—"),
      div("node-slots-wrap", stat,
        div({ className: "slot-pips", title: running + " active" + queued + " · " + stickyCount + " sticky" },
          slotPips(running, waiting != null ? waiting : 0, prefilling, stickyCount))));
  }

  function buildNodeCard(name, view) {
    const rm = view.metrics.get(name);
    const info = view.memberToGroup.get(name) || null;
    const tp = {
      info,
      isFollower: Boolean(info && info.leaderName !== name && !rm.isDown),
    };
    const lead = tp.isFollower ? view.metrics.get(info.leaderName) : null;
    const live = Object.assign({}, lead || rm);
    live.samplerDown = tp.isFollower ? false : rm.samplerDown;
    if (lead) live.mood = lead.isDown ? "sleep" : lead.mood;
    const series = lead
      ? { decode_tps: lead.series.decode_tps, prefill_tps: lead.series.prefill_tps, gpu_pct: rm.series.gpu_pct }
      : rm.series;

    const faceCanvas = el("canvas", { className: "pixel-face-canvas", width: "38", height: "26" });
    const sparkCanvas = el("canvas", { className: "node-spark-canvas", height: "40" });
    const ringCanvas = el("canvas", { className: "ring-canvas", width: "14", height: "14" });
    view.draws.push(() => {
      drawPixelFace(faceCanvas, live.mood);
      drawNodeSpark(sparkCanvas, series.decode_tps, series.gpu_pct, series.prefill_tps);
      drawRing(ringCanvas, live.hitRate, "#00e178");
    });

    const activity = collectNodeRequestActivity(tp.isFollower ? info.leaderName : name);
    const model = modelSummary(rm, activity, live.sessions, (lead && lead.b.model) || rm.b.model || null, live.isActive);
    const clientLabel = clientSummary(rm, tp, activity, live.sessions);
    const badges = headBadges(rm, tp, live);

    const { hw, temp, watts, isDown, isOutOfRotationLease, isLeasedOffline, isSleepOffline, isWakeFailOffline, isHardDown, gpuPct, cpuPct, memPct } = rm;
    const segs = (mine, max) => (max && mine ? Math.max(2, Math.round((mine / max) * 8)) : 8);
    const pctText = (v) => (v != null ? Math.round(v) + "%" : "—");
    const isDegraded = live.samplerDown || (!tp.isFollower && live.waiting >= 3) || (!info && rm.isDraining);
    const accent = isHardDown || isOutOfRotationLease || isSleepOffline || isWakeFailOffline ? "" : isDegraded ? " is-degraded" : rm.hasSidecar ? " is-sidecar" : "";
    const cardCls = "node-card"
      + (isOutOfRotationLease ? " is-leased" : isSleepOffline ? " is-sleeping" : (isHardDown || isWakeFailOffline) ? " is-down" : !live.isActive ? " is-idle" : (!info && !accent ? " is-active" : ""))
      + accent
      + (info ? " is-tp-member" : "")
      + (tp.isFollower ? " is-tp-follower" : "");

    return el("article", cardCls,
      nodeHead(name, rm, model, badges),
      div("node-oled",
        div("oled-hero",
          div("oled-rates", isLeasedOffline ? leasedRates(rm) : (isSleepOffline || isWakeFailOffline) ? sleepRates(rm) : liveRates(isDown, live, tp.isFollower)),
          div({ className: "pixel-face-box " + live.mood, title: live.mood }, faceCanvas)),
        div("node-spark-wrap", sparkCanvas),
        div("hw-bars",
          hwRow("GPU utilization", "gpu", "G", gpuPct, "#00c8ff", segs(hw.gpuCores, view.max.gpu), pctText(gpuPct)),
          hwRow(cpuRowTitle(rm), "cpu", "C", cpuPct, "#95adff", segs(hw.cpuCores, view.max.cpu), cpuRowValue(rm, pctText)),
          hwRow(memoryRowTitle(rm), "mem", "M", memPct, memPct != null && memPct > 90 ? "#ff6452" : "#c77dff",
            segs(hw.memTotal, view.max.mem), [
              memPct != null ? Math.round(memPct) + "% " : "",
              span("dim", rm.dispMemGb != null ? Math.round(rm.dispMemGb) + "G" : "—"),
            ])),
        div("oled-foot",
          div("oled-env",
            span(temp != null ? (temp >= 85 ? "temp-hot" : temp >= 70 ? "temp-warm" : "") : "",
              temp != null ? Math.round(temp) + "°C" : "—"),
            span(null, watts != null ? Math.round(watts) + "W" : "—")),
          div({ className: "cache-ring-wrap", title: "5m prefix cache hit rate" },
            ringCanvas, span(null, live.hitRate != null ? (live.hitRate * 100).toFixed(1) + "%" : "—")))),
      nodeFoot(rm, tp, live, clientLabel),
      leaseBar(name, rm, view.leaseEnabled && !(view.syntheticPeers && view.syntheticPeers.has(name))));
  }

  function tpChassis(grp, view) {
    const lead = view.metrics.get(grp.leaderName);
    const members = grp.members.map((m) => view.metrics.get(m)).filter(Boolean);
    const watts = members.filter((rm) => rm.watts != null).map((rm) => rm.watts);
    const gpu = members.filter((rm) => rm.gpuPct != null).map((rm) => rm.gpuPct);
    const sum = (a) => a.reduce((x, y) => x + y, 0);
    const meta = [];
    if (lead && lead.dec != null && lead.dec > 0.5) meta.push(fmtRateCompact(lead.dec) + " t/s");
    else if (lead && lead.pre != null && lead.pre > 10) meta.push("prefill " + fmtRateCompact(lead.pre) + " t/s");
    if (gpu.length) meta.push(Math.round(sum(gpu) / gpu.length) + "% GPU");
    if (watts.length) meta.push(Math.round(sum(watts)) + "W");
    if (lead && lead.running > 0) meta.push(lead.running + " active");
    const tag = "TP" + grp.width;
    const title = tag + " LINKED" + (grp.groupName && grp.groupName !== tag ? " · " + grp.groupName : "")
      + " · " + grp.members.join(" + ");
    return div({
      className: "tp-group-chassis is-tp" + grp.width + (lead && lead.isActive ? " is-active" : " is-quiet"),
      dataset: { tpGroup: grp.groupName },
    },
    div("tp-group-rail mono",
      span("tp-group-rail-left", span("tp-link-dot"), span(null, title)),
      span("tp-group-rail-right", meta.length ? meta.join(" · ") : "formed · ready")),
    div("tp-group-cards is-cols-" + grp.members.length, grp.members.map((m) => buildNodeCard(m, view))));
  }

  const nodeNamesOf = (groups, backends) => Array.from(new Set([...Object.keys(groups), ...Object.keys(backends)])).sort();

  function cacheAnomalyGroups(stats) {
    const ca = stats && stats.cache_anomaly;
    if (!ca || !ca.active || !ca.groups || typeof ca.groups !== "object") return [];
    return Object.keys(ca.groups).sort();
  }

  function syncCacheAnomalyBanner(stats) {
    const groups = cacheAnomalyGroups(stats);
    if (!groups.length) {
      setBanner("cache", null);
      return;
    }
    const detail = groups.map((g) => {
      const info = obj(stats.cache_anomaly.groups[g]);
      const n = Number(info.consecutive_misses) || 0;
      return n ? g + " (" + n + " repeat misses)" : g;
    }).join(", ");
    setBanner("cache", "0% prefix cache hit rate on repeat sessions — " + detail, "warn");
  }

  // Router health only; sampler failures never raise the header pill.
  function renderAnomalyPill() {
    const pill = $("header-anomaly");
    const groups = (lastStats && lastStats.groups) || {};
    const names = nodeNamesOf(groups, (lastBackends && lastBackends.backends) || {});
    if (!pill) return;
    const down = names.filter((n) => obj(groups[n]).down || obj(groups[n]).state === "down");
    const cacheGroups = cacheAnomalyGroups(lastStats);
    const parts = [];
    if (down.length) parts.push((names.length - down.length) + "/" + names.length + " · " + down.join(", ") + " down");
    if (cacheGroups.length) parts.push("0% cache · " + cacheGroups.join(", "));
    if (parts.length) pill.textContent = parts.join(" · ");
    pill.hidden = !parts.length;
  }

  // Returns true when an open lease form must keep the current cards.
  function leaseFormHolds(names, groups, backends) {
    if (leaseFormNode === null) return false;
    const g = groups[leaseFormNode] || {};
    const b = backends[leaseFormNode] || {};
    const map = statsLayoutMap();
    const lay = map[leaseFormNode] || map[b.box || g.box || leaseFormNode] || null;
    const borrowed = Boolean((lay && lay.borrowed) || g.borrowed || g.state === "borrowed");
    if (names.includes(leaseFormNode) && !borrowed) return true;
    leaseFormNode = null;
    return false;
  }

  function renderOverviewNodes(force) {
    const wrap = $("overview-nodes");
    if (!wrap) return;
    renderAnomalyPill();
    if (!force && !lastStats && !lastBackends && !sourceErrors.has("stats") && !sourceErrors.has("backends")) return;
    setLoaded("overview-nodes");
    const groups = (lastStats && lastStats.groups) || {};
    const backends = (lastBackends && lastBackends.backends) || {};
    const baseNames = nodeNamesOf(groups, backends);
    const coveredBoxes = new Set();
    let hasExplicitBox = false;
    for (const n of baseNames) {
      coveredBoxes.add(n);
      const box = obj(backends[n]).box || obj(groups[n]).box;
      if (box) {
        coveredBoxes.add(String(box));
        hasExplicitBox = true;
      }
    }
    const peerBoxMap = new Map();
    const staticPeers = [];
    const dispList = displayNodes(lastDisplay);
    // When a single static TP backend omits `box`, treat the first display node as its host so
    // it is not duplicated as a fifth card.
    if (!hasExplicitBox && baseNames.length === 1 && dispList.length && dispList[0].name) {
      coveredBoxes.add(String(dispList[0].name));
    }
    for (const dn of dispList) {
      const box = dn.name ? String(dn.name) : "";
      if (!box || coveredBoxes.has(box)) continue;
      coveredBoxes.add(box);
      const m = /^studio(\d+)$/i.exec(box);
      const shortTag = m ? "S" + m[1] : box;
      const cardName = baseNames.includes(shortTag) || peerBoxMap.has(shortTag) ? box : shortTag;
      peerBoxMap.set(cardName, box);
      staticPeers.push(cardName);
    }
    staticPeers.sort();
    const names = [...baseNames, ...staticPeers];
    if (leaseFormHolds(names, groups, backends) && !force) return;
    if (!names.length) {
      wrap.replaceChildren(div("panel empty-state", "No backends configured"));
      return;
    }
    const cl = obj(lastStats && lastStats.cluster);
    const layoutMap = statsLayoutMap();
    const metrics = new Map(names.map((n) => [n, nodeMetrics(n, groups, backends, layoutMap, peerBoxMap.get(n))]));
    // Max capacities across nodes scale the segmented meters.
    const maxOf = (key) => Math.max(0, ...names.map((n) => metrics.get(n).hw[key] || 0));
    const memberToGroup = tpUnits(names, groups, cl, staticPeers);
    const view = {
      metrics, memberToGroup, draws: [],
      leaseEnabled: Boolean(cl.lease_enabled),
      syntheticPeers: new Set(staticPeers),
      max: { gpu: maxOf("gpuCores"), cpu: maxOf("cpuCores"), mem: maxOf("memTotal") },
    };
    const emitted = new Set();
    const items = [];
    for (const name of names) {
      const grp = memberToGroup.get(name);
      if (!grp) items.push(buildNodeCard(name, view));
      else if (!emitted.has(grp)) {
        emitted.add(grp);
        items.push(tpChassis(grp, view));
      }
    }
    releaseCanvases(wrap);
    wrap.replaceChildren(...items);
    if (activeTab === "overview") {
      scheduleDraw("nodes", () => {
        for (const draw of view.draws) draw();
      });
    }
  }

  // ---- cluster card ----

  const clusterBadgeCls = (val) => {
    const s = String(val || "").toLowerCase();
    if (s === "tp4" || s === "tp2") return "st-tp4";
    if (s === "tp1") return "";
    if (["rdma", "serving", "ok", "active"].includes(s)) return "st-ok";
    return ["failed", "stalled", "down", "err", "error"].includes(s) ? "st-err" : "st-warn";
  };

  const formatTpModeLabel = (mode) => {
    const m = String(mode || "").toLowerCase();
    return m === "auto" ? "Auto" : m.toUpperCase();
  };

  const isMultiGroup = (fg) => Boolean(fg && Array.isArray(fg.members) && fg.members.length > 1);

  function formatLiveAllocation(modeRaw, formedGroups, liveSoloCount) {
    const counts = new Map();
    for (const fg of formedGroups.filter(isMultiGroup)) {
      counts.set(fg.members.length, (counts.get(fg.members.length) || 0) + 1);
    }
    const solo = Math.max(0, liveSoloCount);
    if (!counts.size) return modeRaw === "tp1" ? "TP1×" + solo : modeRaw.toUpperCase();
    const parts = Array.from(counts.keys()).sort((a, b) => b - a)
      .map((sz) => "TP" + sz + (counts.get(sz) > 1 ? "×" + counts.get(sz) : ""));
    if (solo > 0) parts.push("TP1×" + solo);
    return parts.join(" + ");
  }

  function evaluatePinState(manualMode, modeRaw, formedGroups, sw) {
    if (!manualMode || manualMode === "auto") return "reached";
    const matches = modeRaw === manualMode ? "reached" : "switching";
    if (manualMode === "tp1") return modeRaw === "tp1" && !formedGroups.some(isMultiGroup) ? "reached" : "switching";
    const width = parseInt(manualMode.slice(2), 10);
    if (!fin(width) || width < 2) return matches;
    const groups = sw.groups && typeof sw.groups === "object" ? sw.groups : null;
    const desired = Array.isArray(sw.desired) ? sw.desired : null;
    if (!groups || !desired) return matches;
    const atWidth = desired.filter((nm) => groups[nm] && groups[nm].size === width);
    if (!atWidth.length) return "degraded";
    const formed = atWidth.filter((nm) => groups[nm].formed === true);
    if (formed.length < atWidth.length) return "switching";
    // A disjoint pair that was blocked or omitted from desired leaves the allocation partial.
    const covered = new Set(formed.flatMap((nm) => (groups[nm].members || []).map(String)));
    const blocked = Object.values(groups).some((g) => {
      if (!g || g.size !== width || g.formed === true) return false;
      const members = Array.isArray(g.members) ? g.members : [];
      return members.length > 0 && members.every((m) => !covered.has(String(m)));
    });
    return blocked ? "partial" : "reached";
  }

  function collectLayoutBoxes(lay) {
    const borrowed = new Set();
    const draining = new Set();
    if (lay && typeof lay === "object") {
      const addAll = (set, list) => {
        if (Array.isArray(list)) for (const b of list) if (b) set.add(String(b));
      };
      addAll(borrowed, lay.borrowed);
      addAll(draining, lay.draining);
      addAll(draining, lay.drained);
      const boxes = lay.boxes && typeof lay.boxes === "object" && !Array.isArray(lay.boxes) ? lay.boxes : lay;
      for (const [k, v] of Object.entries(boxes)) {
        if (!v || typeof v !== "object" || Array.isArray(v)) continue;
        if (v.borrowed) borrowed.add(k);
        if (v.drained || v.draining) draining.add(k);
      }
    }
    return { borrowed: Array.from(borrowed).sort(), draining: Array.from(draining).sort() };
  }

  const firstDefined = (...values) => values.find((v) => v != null);

  function watchdogCounts(wd, sw) {
    return {
      stalled: numOr(firstDefined(wd.stalled, wd.stalls, wd.stall_count), 0),
      restarted: numOr(firstDefined(wd.restarted, wd.restarts, wd.restarts_ordered, sw.restarts_ordered), 0),
    };
  }

  function lastTransfer(pf) {
    if (pf.last && typeof pf.last === "object") return pf.last;
    if (pf.last_transfer && typeof pf.last_transfer === "object") return pf.last_transfer;
    return Array.isArray(pf.recent) && pf.recent.length && typeof pf.recent[0] === "object" ? pf.recent[0] : null;
  }

  const segPart = (width, background, title) =>
    div({ className: "seg-part", style: "width:" + width + ";background:" + background, title });

  // Proportional offer/transfer/attach bar for the last KV transfer.
  function transferBlock(tx) {
    if (!tx) return null;
    const stages = tx.stage_ms && typeof tx.stage_ms === "object" ? tx.stage_ms : null;
    const off = stages ? numOr(stages.offer, null) : null;
    const xfer = stages ? numOr(stages.transfer, null) : null;
    const att = stages ? numOr(stages.attach, null) : null;
    const flat = tx.stage_ms != null ? tx.stage_ms : tx.total_ms;
    const total = numOr(stages ? firstDefined(stages.total, tx.total_ms) : flat, null);
    const rate = fmtThroughput(tx.gb_per_s, tx.mb_per_s, tx.bytes_per_s);
    const stageStr = [off, xfer, att].some((v) => v != null)
      ? "off " + fmtMs(off) + "/xfer " + fmtMs(xfer) + "/att " + fmtMs(att)
      : "";
    const summary = [
      (tx.src || "?") + "→" + (tx.dst || "?"),
      tx.bytes != null ? fmtBytes(numOr(tx.bytes, 0)) : "",
      rate !== "—" ? rate : null,
      total != null ? fmtMs(total) : null,
      tx.outcome || null,
    ].filter(Boolean).join(" · ");

    const sum = (off || 0) + (xfer || 0) + (att || 0);
    let bar = [segPart("100%", "#00c8ff", "transfer " + fmtMs(total))];
    if (!isLastTxSuccess(tx)) bar = [segPart("100%", "rgba(255,93,93,0.55)", String(tx.outcome || "failed"))];
    else if (sum > 0) {
      const wOff = Math.max(4, ((off || 0) / sum) * 100);
      const wAtt = Math.max(4, ((att || 0) / sum) * 100);
      bar = [
        segPart(wOff.toFixed(1) + "%", "#ffbe28", "offer " + fmtMs(off)),
        segPart(Math.max(10, 100 - wOff - wAtt).toFixed(1) + "%", "#00c8ff", "transfer " + fmtMs(xfer)),
        segPart(wAtt.toFixed(1) + "%", "#00e178", "attach " + fmtMs(att)),
      ];
    }
    return div({ className: "phase-block", title: stageStr || String(tx.outcome || "") },
      div("micro-head", span(null, "Last KV"), el("strong", { title: summary }, summary)),
      div("seg-bar", bar),
      stageStr ? div("cluster-inline-stats", span(null, stageStr)) : null);
  }

  function portsByNode(boxToNode) {
    const ports = new Map();
    for (const dn of displayNodes(lastDisplay)) {
      if (!dn || !dn.name || !dn.rdma_ports || typeof dn.rdma_ports !== "object") continue;
      if (!["live", "idle"].includes(String(dn.state || "").toLowerCase())) continue;
      const box = String(dn.name);
      ports.set(box, dn.rdma_ports);
      if (boxToNode.get(box)) ports.set(boxToNode.get(box), dn.rdma_ports);
    }
    return ports;
  }

  function parseLinkSpec(item) {
    if (Array.isArray(item) && item.length >= 2) return { aBox: String(item[0]), bBox: String(item[1]) };
    if (!item || typeof item !== "object" || !item.a || !item.b) return null;
    return {
      aBox: String(item.a), bBox: String(item.b), preferred: Boolean(item.preferred),
      aDev: item.a_dev ? String(item.a_dev) : null, bDev: item.b_dev ? String(item.b_dev) : null,
      noIp: !item.a_ip || !item.b_ip,
    };
  }

  function linkStatus(aState, bState) {
    if (aState === "down" || bState === "down") return "down";
    if (aState === "active" && bState === "active") return "up";
    return (aState && aState !== "active") || (bState && bState !== "active") ? "degraded" : "unknown";
  }

  // Resolves configured links to node names with per-wire port health and tooltip lines.
  function resolveRdmaLinks(specs, boxToNode, discovered) {
    const links = { edges: null, known: 0, up: 0, down: 0, tooltip: "" };
    if (!specs) return links;
    links.edges = [];
    const ports = portsByNode(boxToNode);
    const downLines = [];
    const otherLines = [];
    for (const spec of specs.map(parseLinkSpec).filter(Boolean)) {
      const { aBox, bBox, aDev, bDev, preferred = false } = spec;
      const a = boxToNode.get(aBox) || aBox;
      const b = boxToNode.get(bBox) || bBox;
      const portState = (box, node, dev) => {
        const p = ports.get(box) || ports.get(node);
        return p && typeof p[dev] === "string" ? p[dev].toLowerCase() : null;
      };
      const aState = aDev && bDev ? portState(aBox, a, aDev) : null;
      const bState = aDev && bDev ? portState(bBox, b, bDev) : null;
      const status = linkStatus(aState, bState);
      links.edges.push({ a, b, status, preferred });
      if (status === "unknown") continue;
      links.known += 1;
      if (status === "up") links.up += 1;
      const prefTag = preferred ? " [preferred]" : "";
      if (status === "down") {
        links.down += 1;
        downLines.push(a + "↔" + b + prefTag + ": DOWN (" + aBox + ":" + aDev + "=" + (aState || "?") + ", " +
          bBox + ":" + bDev + "=" + (bState || "?") + ")");
      } else {
        const devs = aDev && bDev ? " (" + aDev + "↔" + bDev + ")" : "";
        const noIp = discovered && spec.noIp ? " [no IPv4]" : "";
        otherLines.push(a + "↔" + b + devs + prefTag + noIp + ": " + status);
      }
    }
    if (otherLines.length) downLines.push(otherLines.join(" · "));
    links.tooltip = downLines.join("\n");
    return links;
  }

  function liveSoloCount(nodeNames, groups, covered, boxes) {
    if (!nodeNames.length) return Math.max(0, 4 - covered.size);
    const borrowed = new Set(boxes.borrowed);
    const draining = new Set(boxes.draining);
    return nodeNames.filter((nm) => {
      if (covered.has(nm)) return false;
      const g = groups[nm] || {};
      const bx = g.box ? String(g.box) : null;
      const isDown = g.down || g.state === "down";
      const isBorrowed = g.borrowed || g.state === "borrowed" || borrowed.has(nm) || (bx && borrowed.has(bx));
      const isDrained = g.drained || g.draining || g.state === "drained" || g.state === "draining"
        || draining.has(nm) || (bx && draining.has(bx));
      return !isDown && !isBorrowed && !isDrained;
    }).length;
  }

  // Interactive TP allocation selector when the switcher supports modes, else a read-only rocker.
  function modeControl(f) {
    if (!f.canControl) {
      const side = (on, text) => span("tp-side" + (on ? " is-on" : ""), text);
      return div("tp-rocker",
        side(!f.isTp4, "TP1 ×" + f.nodeCount),
        div("tp-track", div("tp-knob" + (f.isTp4 ? " is-tp4" : ""))),
        side(f.isTp4, "TP4 ×1"));
    }
    const { manualMode, modeRaw } = f;
    const pinState = pendingClusterMode ? "requesting" : evaluatePinState(manualMode, modeRaw, f.formed, f.sw);
    const pending = pinState === "requesting" || pinState === "switching";
    const target = formatTpModeLabel(manualMode);
    let status = "Live " + f.liveLabel;
    if (pinState === "requesting") status = "Requesting " + formatTpModeLabel(pendingClusterMode) + "…";
    else if (pinState === "switching") status += " → " + target;
    else if (pinState === "partial") status += " (partial " + target + ")";
    else if (pinState === "degraded") status += " (" + target + " unavailable)";
    const selected = pendingClusterMode || manualMode || "auto";
    const buttons = f.availModes.map((m) => {
      const isSelected = selected === m;
      return button({
        className: "tp-seg-btn" + (isSelected ? " is-selected" : "") + (isSelected && pending ? " is-pending" : ""),
        disabled: pendingClusterMode !== null,
        title: m === "auto"
          ? "Return to automatic demand-driven TP switching"
          : "Reallocate cluster to " + formatTpModeLabel(m) + " (resets to Auto on router restart)",
        "aria-pressed": isSelected ? "true" : "false",
      }, () => setClusterMode(m),
      span(null, formatTpModeLabel(m)),
      m !== "auto" && m === modeRaw ? el("i", { className: "tp-live-dot", title: "Currently active on cluster" }) : null);
    });
    const liveCls = pending || pinState === "degraded" || pinState === "partial" ? " is-pending" : "";
    return div("tp-mode-block",
      div("tp-mode-head",
        span("tp-mode-label", manualMode === "auto" ? "Allocation · Auto" : "Allocation · Manual"),
        span("tp-mode-live" + liveCls, status)),
      div({ className: "tp-seg-group", role: "group", "aria-label": "Cluster TP mode" }, buttons));
  }

  function clusterFacts(d, cl) {
    const sw = switcherOf(cl);
    const pf = obj(cl.peer_fetch);
    const mv = obj(cl.mover);
    const wd = obj(cl.watchdog);
    const lay = cl.layout && typeof cl.layout === "object" ? cl.layout : obj(d.layout);
    const modeRaw = String(cl.mode || sw.mode || "tp1").toLowerCase();
    const availModes = Array.isArray(sw.available_modes)
      ? sw.available_modes.map((m) => String(m).toLowerCase()).filter(Boolean)
      : [];
    return {
      d, cl, sw, pf, mv, wd, modeRaw, availModes,
      manualMode: String(sw.manual_mode || "auto").toLowerCase(),
      formed: formedOf(sw),
      isTp4: modeRaw === "tp4",
      canControl: sw.enabled !== false && availModes.length > 1,
      leader: cl.leader != null ? cl.leader : sw.leader,
      swState: String(cl.state || sw.state || "idle"),
      layBoxes: collectLayoutBoxes(lay),
      lastTx: lastTransfer(pf),
      watchdog: watchdogCounts(wd, sw),
    };
  }

  function renderClusterHead(f) {
    const { cl, sw, mv, wd, modeRaw, manualMode, swState, leader } = f;
    const { stalled, restarted } = f.watchdog;
    const dot = $("overview-wd-dot");
    if (dot) {
      const off = mv.enabled === false && wd.enabled === false;
      dot.className = "wd-dot" + (stalled > 0 ? " is-err" : off ? " is-warn" : "");
      dot.title = "Watchdog: " + stalled + " stalled · " + restarted + " restarted";
    }
    const n = firstDefined(cl.N, sw.N, cl.n, sw.n);
    setText("overview-cluster-meta", "N=" + (n != null ? n : 0) + (leader ? " · leader " + String(leader) : ""));
    const badges = $("overview-cluster-badges");
    if (!badges) return;
    const swLower = swState.toLowerCase();
    const showSwState = !["idle", "ok", "serving", modeRaw].includes(swLower);
    badges.replaceChildren(...[
      badge(clusterBadgeCls(modeRaw), modeRaw.toUpperCase()),
      manualMode !== "auto" ? badge("st-warn", "PIN " + manualMode.toUpperCase()) : null,
      showSwState ? badge(clusterBadgeCls(swState), swState) : null,
      stalled > 0 ? badge("st-err", stalled + " stalled") : null,
    ].filter(Boolean));
  }

  function admissionText(adm) {
    if (!adm) return "Admission Queue: —";
    const holding = adm.holding === true || adm.holding === "yes" || adm.holding === "true";
    return "Admission Queue: holding " + (holding ? (adm.down_draining ? "yes (draining)" : "yes") : "no") +
      " · " + numOr(adm.waiters, 0) + " waiters · " + numOr(adm.recovery_waiters, 0) + " recovery";
  }

  function transferStats(f, rdmaLinks, links) {
    const { cl, pf } = f;
    const rdma = numOr(pf.rdma, 0);
    const relay = numOr(pf.relay, 0);
    const fallback = numOr(pf.fallback, 0);
    const bytes = numOr(firstDefined(pf.bytes_total, pf.bytes), 0);
    const active = numOr(firstDefined(pf.active, pf.inflight, pf.in_flight), 0);
    const rate = fmtThroughput(pf.gb_per_s, pf.mb_per_s, firstDefined(pf.bytes_per_s, pf.throughput_bps));
    let head = "";
    if (rdmaLinks != null) {
      const auto = cl.rdma_topology_source === "discovered" ? " (auto)" : "";
      const count = links.known > 0 ? links.up + "/" + rdmaLinks : rdmaLinks;
      const down = links.known > 0 && links.down > 0 ? " (" + links.down + " down)" : "";
      head = count + " RDMA links" + auto + down + " · ";
    }
    const pct = rdma + relay > 0 ? Math.round((rdma / (rdma + relay)) * 100) : 100;
    return head + pct + "% (rdma " + rdma + " · relay " + relay + (fallback ? " · fb " + fallback : "") + ")" +
      (bytes > 0 ? " · " + fmtBytes(bytes) : "") + (rate !== "—" ? " · " + rate : "") +
      (active ? " · " + active + " active" : "");
  }

  function moverStats(f) {
    const { mv, pf, watchdog } = f;
    const evac = numOr(mv.evacuations, 0);
    const failed = numOr(firstDefined(pf.failed, pf.failures), 0);
    return numOr(firstDefined(mv.active, mv.queued), 0) + " queued · " +
      numOr(firstDefined(mv.moved, mv.completed), 0) + " moved" + (evac ? " · " + evac + " evac" : "") +
      " · " + watchdog.stalled + " stalled · " + watchdog.restarted + " restarted" + (failed ? " · " + failed + " fail" : "");
  }

  function renderClusterBody(f) {
    const { d, cl, sw, pf, formed, layBoxes } = f;
    const linksRaw = pf.rdma_links != null ? pf.rdma_links : cl.rdma_links;
    const rdmaLinks = Array.isArray(linksRaw) ? linksRaw.length : (linksRaw != null ? numOr(linksRaw, null) : null);
    const groups = (d && d.groups) || {};
    const nodeNames = Object.keys(groups).sort();
    const boxToNode = new Map();
    for (const nm of nodeNames) {
      boxToNode.set(nm, nm);
      if (groups[nm] && groups[nm].box) boxToNode.set(String(groups[nm].box), nm);
    }
    const toNode = (m) => boxToNode.get(String(m)) || String(m);
    const specs = [cl.rdma_link_specs, cl.rdma_pairs, linksRaw].find((s, i) => Array.isArray(s) && (i > 0 || s.length > 0));
    const links = resolveRdmaLinks(specs || null, boxToNode, cl.rdma_topology_source === "discovered");
    const meshCanvas = el("canvas", { className: "mesh-canvas", height: "170" });
    if (links.known > 0) meshCanvas.title = links.tooltip;

    const covered = new Set(formed.filter(isMultiGroup).flatMap((fg) => fg.members.map(toNode)));
    const solo = liveSoloCount(nodeNames, groups, covered, layBoxes);
    const upBlocker = cl.up_blocker != null ? cl.up_blocker : sw.up_blocker;
    const count = (key) => numOr(firstDefined(sw[key], cl[key]), 0);
    const adm = cl.admission && typeof cl.admission === "object" ? cl.admission : null;
    const control = modeControl(Object.assign({
      nodeCount: nodeNames.length || 4, liveLabel: formatLiveAllocation(f.modeRaw, formed, solo),
    }, f));
    const controls = div("mesh-controls",
      div("tp-rocker-wrap",
        control,
        clusterModeErr ? div("cluster-mode-err", clusterModeErr) : null,
        div("tp-meta-line",
          span(null, "up " + count("switches_up") + " · down " + count("switches_down") + " · abort " + count("aborts")),
          span(null, admissionText(adm))),
        upBlocker ? div("cluster-blocker", String(upBlocker)) : null),
      transferBlock(f.lastTx),
      div("cluster-inline-stats", span(null, transferStats(f, rdmaLinks, links)), span(null, moverStats(f))));

    const body = $("overview-cluster-body");
    if (!body) return;
    releaseCanvases(body);
    body.replaceChildren(div("mesh-split", div("mesh-stage", meshCanvas), controls));
    if (activeTab !== "overview") return;
    const warn = new Set([...layBoxes.borrowed, ...layBoxes.draining]);
    const mesh = {
      names: nodeNames, leader: f.leader, lastTx: f.lastTx, warn: (n) => warn.has(n), tp4: f.isTp4, edges: links.edges,
      formedGroups: formed.map((fg) => (!fg || !Array.isArray(fg.members) ? fg : {
        members: fg.members.map(toNode),
        leader: fg.leader != null ? toNode(fg.leader) : null,
      })),
    };
    scheduleDraw("mesh", () => drawMeshCanvas(meshCanvas, mesh));
  }

  function renderClusterFoot(f) {
    const foot = $("overview-cluster-foot");
    if (!foot) return;
    const { sw, cl, layBoxes } = f;
    const boxes = sw.boxes && typeof sw.boxes === "object" ? sw.boxes : obj(cl.boxes);
    const entries = Object.entries(boxes).sort((a, b) => a[0].localeCompare(b[0]));
    foot.hidden = !entries.length;
    if (!entries.length) {
      foot.replaceChildren();
      return;
    }
    const summaries = entries.map(([name, info]) => {
      const b = obj(info);
      return name + ": " + (b.mode || "?") + "/" + (b.state || (b.poll_ok === false ? "unreachable" : "?"));
    });
    const extra = ["borrowed", "draining"].filter((k) => layBoxes[k].length)
      .map((k) => (k === "borrowed" ? "Borrowed: " : "Draining: ") + layBoxes[k].join(", "));
    foot.replaceChildren(...[summaries, extra].filter((p) => p.length).map((p) => span(null, p.join(" · "))));
  }

  function renderClusterStrip(d) {
    const card = $("overview-cluster-card");
    if (!card) return;
    const grid = $("overview-rgl-grid");
    const wasHidden = card.hidden;
    const cl = d && typeof d.cluster === "object" ? d.cluster : null;
    const show = Boolean(cl && cl.enabled);
    const snapLayout = (nextHidden) => {
      if (grid) grid.classList.add("is-revealing");
      card.hidden = nextHidden;
      layoutOverviewGrid(false);
      if (grid) {
        void grid.offsetHeight;
        grid.classList.remove("is-revealing");
      }
    };
    if (!show) {
      if (!wasHidden) snapLayout(true);
      return;
    }
    const facts = clusterFacts(d, cl);
    renderClusterHead(facts);
    renderClusterBody(facts);
    renderClusterFoot(facts);
    if (wasHidden) snapLayout(false);
  }

  // ---- traffic summary and whiskers ----

  function renderWhiskers(wins) {
    const wrap = $("overview-whiskers");
    if (!wrap) return;
    const labels = ["1m", "5m", "1h"];
    const percentiles = ["p50", "p90", "p99"];
    const ttfb = (k) => (wins[k] || {}).ttfb_ms || {};
    const maxMs = Math.max(200, ...labels.flatMap((k) => percentiles.map((p) => ttfb(k)[p])).filter(fin));
    const scaleMax = maxMs <= 200 ? 200 : maxMs <= 500 ? 500 : Math.ceil(maxMs / 250) * 250;
    const ticks = scaleMax === 200 ? [50, 100, 200] : [0.25, 0.5, 1].map((f) => Math.round(scaleMax * f));
    const pos = (v, cap) => Math.min(cap, (v / scaleMax) * 100);
    const at = (cls, pct) => span({ className: cls, style: "left:" + pct.toFixed(1) + "%" });

    const rows = labels.map((k) => {
      const [p50, p90, p99] = percentiles.map((p) => numOf(ttfb(k), p));
      const tip = k + ": " + ((wins[k] || {}).requests || 0) + " req · p50 " + fmtMs(p50) + " · p90 " + fmtMs(p90) +
        " · p99 " + fmtMs(p99);
      const track = ticks.map((t) => at("w-grid-tick", (t / scaleMax) * 100));
      if (p50 != null && (p99 != null || p90 != null)) {
        const left = pos(p50, 98);
        const width = Math.max(1, Math.min(99 - left, (((p99 != null ? p99 : p90) - p50) / scaleMax) * 100));
        const style = "left:" + left.toFixed(1) + "%;width:" + width.toFixed(1) + "%";
        track.push(span({ className: "w-range", style }));
      }
      if (p50 != null) track.push(at("w-p50", pos(p50, 97)));
      if (p90 != null) track.push(at("w-p90", pos(p90, 97)));
      if (p99 != null) track.push(at("w-p99", pos(p99, 98)));
      return div({ className: "whisker-row", title: tip },
        span("w-win", k), div("w-track", track), span("w-p90-val", fmtMs(p90)));
    });

    const legend = percentiles.map((p) => span("whisker-lg-item", el("i", "w-lg-dot w-lg-" + p), p));
    wrap.replaceChildren(
      div("whisker-legend-row", span(null, "TTFB percentiles"), span("whisker-legend-items", legend)),
      div("whisker-axis-row",
        span(null, "TTFB"),
        div("whisker-axis-ticks", ticks.map((t) =>
          span({ className: "whisker-tick-label", style: "left:" + pos(t, 98).toFixed(1) + "%" }, fmtMs(t)))),
        span({ style: "text-align:right" }, "p90")),
      ...rows);
  }

  function renderHeader(d) {
    const title = d.title || "mlx-router";
    document.title = title;
    setText("router-title", title);
    setHidden("router-sub", title.toLowerCase() === "mlx-router");
    setText("header-meta", "Up " + fmtDur(d.uptime_s));
  }

  function drawTrafficChart() {
    const canvas = $("overview-cluster-canvas");
    drawSeriesBars(canvas, (lastStats.total || {}).series_1h, measureGrowCanvasHeight(canvas, 140));
  }

  function renderTrafficPanel(d) {
    const t = d.total || {};
    const series = t.series_1h || {};
    const sum = (a) => (a || []).reduce((x, y) => x + (y || 0), 0);
    const reqs = sum(series.requests);
    const errs = sum(series.errors);
    const peak = Math.max(0, ...(series.requests || [0]));
    const errPct = reqs > 0 ? ((errs / reqs) * 100).toFixed(1) + "%" : "0.0%";
    setText("overview-series-meta", reqs + " req (↑" + peak + "/m) · " + errs + " err (" + errPct + ") · " +
      "↑" + fmtBytes(t.bytes_out || 0) + " ↓" + fmtBytes(t.bytes_in || 0));
    drawTrafficChart();
    renderWhiskers(t.windows || {});
  }

  // ---- active requests ----

  const STEPS = [
    [["generating", "decode", "decoding", "streaming"], { label: "Generating", short: "Gen", cls: "is-gen" }],
    [["prefilling", "prefill", "prompt"], { label: "Prefilling", short: "Pre", cls: "is-pre" }],
    [["queued", "waiting", "hold"], { label: "Queued", short: "Q", cls: "is-queued" }],
  ];

  function normalizeActiveStep(phase) {
    const p = String(phase || "").trim().toLowerCase();
    const hit = STEPS.find(([names]) => names.includes(p));
    return hit ? hit[1] : { label: "Routing", short: "Rte", cls: "is-route" };
  }

  function shortReqId(raw) {
    const s = String(raw || "").trim();
    if (!s) return "—";
    return s.length <= 8 ? s : s.slice(0, 6);
  }

  const idText = (v) => (v != null ? String(v) : "");

  // Live backend sessions indexed by router id / session id, so matching stays linear.
  function sessionPool(backendsData) {
    const backends = backendsPollOk && backendsData && backendsData.backends && typeof backendsData.backends === "object"
      ? backendsData.backends
      : {};
    const pool = { backends, all: [], byBackend: new Map(), byId: new Map() };
    for (const [backendName, backend] of Object.entries(backends)) {
      if (!backend || backend.ok !== true || !Array.isArray(backend.sessions)) continue;
      backend.sessions.forEach((sess, idx) => {
        // Idle cached KV entries reported by mlx-serve are not in-flight requests.
        if (!sess || typeof sess !== "object" || String(sess.phase || "").trim().toLowerCase() === "cached") return;
        const entry = { backendName, backend, sess, used: false, idx };
        pool.all.push(entry);
        if (!pool.byBackend.has(backendName)) pool.byBackend.set(backendName, []);
        pool.byBackend.get(backendName).push(entry);
        for (const id of new Set([idText(sess.router_id), idText(sess.id)])) {
          if (!id) continue;
          if (!pool.byId.has(id)) pool.byId.set(id, []);
          pool.byId.get(id).push(entry);
        }
      });
    }
    return pool;
  }

  function matchSession(pool, r, exactOnly) {
    const rid = r && r.id != null ? String(r.id) : "";
    const grp = r && r.group ? String(r.group) : "";
    const take = (entry) => {
      if (entry) entry.used = true;
      return entry || null;
    };
    const exact = rid && (pool.byId.get(rid) || []).find((c) => !c.used && (!grp || c.backendName === grp));
    if (exact) return take(exact);
    if (exactOnly || !grp) return null;
    // Same backend, scored by matching phase, model, then client.
    const model = r.model ? String(r.model) : "";
    const clients = [r.ua, r.client].filter(Boolean).map(String);
    const stepCls = normalizeActiveStep(r.phase || "").cls;
    let best = null;
    let bestScore = -1;
    for (const c of pool.byBackend.get(grp) || []) {
      if (c.used) continue;
      let score = 0;
      if (stepCls !== "is-route" && normalizeActiveStep(c.sess.phase || "").cls === stepCls) score += 3;
      if (model && c.sess.model && String(c.sess.model) === model) score += 2;
      if (c.sess.client && clients.includes(String(c.sess.client))) score += 1;
      if (score > bestScore) [best, bestScore] = [c, score];
    }
    return take(best);
  }

  function prefillGauges(latest) {
    return {
      live: latest && latest.prefill_tokens_live >= 0 ? finOr(latest.prefill_tokens_live, null) : null,
      expected: latest ? positive(latest.prefill_tokens_expected) : null,
    };
  }

  function sessionPrefill(sess) {
    return {
      done: sess && fin(sess.prefill_done) && sess.prefill_done >= 0 ? sess.prefill_done : null,
      total: positive(sess && sess.prefill_total),
    };
  }

  function contextCounts(sess, r) {
    let contextTokens = positive(sess && sess.context_tokens);
    const fromSession = contextTokens != null;
    let contextApprox = false;
    if (contextTokens == null) contextTokens = positive(r.prompt_tokens);
    if (contextTokens == null) {
      contextTokens = positive(r.prompt_tokens_est);
      contextApprox = contextTokens != null;
    }
    let reusedTokens = null;
    if (fromSession && fin(sess.cached_tokens)) {
      reusedTokens = Math.max(0, Math.min(sess.cached_tokens, contextTokens));
    } else if (fin(r.cached_tokens) && r.cached_tokens >= 0) {
      reusedTokens = contextTokens != null ? Math.min(r.cached_tokens, contextTokens) : r.cached_tokens;
    }
    const newTokens = contextTokens != null && reusedTokens != null ? Math.max(0, contextTokens - reusedTokens) : null;
    return { contextTokens, contextApprox, reusedTokens, newTokens };
  }

  function routedRow(r, pool, inflightByNode, exactOnly) {
    const matched = matchSession(pool, r, exactOnly);
    const sess = matched ? matched.sess : null;
    const b = matched ? matched.backend : (r.group ? pool.backends[r.group] : null);
    const requestedModel = r.model ? String(r.model) : "";
    const loadedModel = sess && sess.model ? String(sess.model) : (b && b.model ? String(b.model) : "");
    const rPhase = r.phase ? String(r.phase) : "";
    const sPhase = sess && sess.phase ? String(sess.phase) : "";
    const phase = rPhase === "generating" || !sPhase ? (rPhase || (r.group ? "prefilling" : "routing")) : sPhase;
    let step = normalizeActiveStep(phase);
    let stepNote = "";
    let elapsedS = fin(r.age_s) ? Math.max(0, r.age_s) : null;
    if (elapsedS == null && sess) elapsedS = atLeast0(sess.elapsed_s);

    const latest = backendsPollOk && b && b.ok === true && b.latest ? b.latest : null;
    const gauge = prefillGauges(latest);
    const soleOnNode = !r.group || (inflightByNode.get(r.group) || 0) <= 1;
    const activelyPrefilling = Boolean(
      (sess && normalizeActiveStep(sPhase).cls === "is-pre")
      || (soleOnNode && latest && ((latest.prefilling || 0) > 0 || gauge.live > 0 || gauge.expected != null)));
    const backendName = r.group || "backend";
    if (step.cls === "is-pre" && latest && !activelyPrefilling) {
      if ((latest.waiting || 0) > 0) {
        step = { label: "Queued", short: "Q", cls: "is-queued" };
        stepNote = "Queued on " + backendName + " (" + latest.waiting + " waiting)";
      } else if (elapsedS != null && elapsedS >= 2.0) {
        step = { label: "Waiting", short: "Wait", cls: "is-route" };
        stepNote = "Waiting on " + backendName +
          " — backend reports 0 active prefills (loading model, restoring cache, or stalled)";
      }
    }

    const counts = contextCounts(sess, r);
    const { contextTokens, contextApprox, newTokens } = counts;
    const sGen = sess ? atLeast0(sess.generated_tokens) || 0 : 0;
    const generatedTokens = sGen > 0 ? sGen : atLeast0(r.generated_tokens) || 0;
    let speedTps = positive(sess && sess.speed_tps) || positive(r.decode_tps);
    if (speedTps == null && generatedTokens >= 2 && elapsedS != null && fin(r.ttft_ms)) {
      const decS = elapsedS - (r.ttft_ms / 1000);
      if (decS >= 0.1) speedTps = Math.round((generatedTokens / decS) * 10) / 10;
    }

    let { done, total } = sessionPrefill(sess);
    if (step.cls === "is-pre") {
      if (soleOnNode) {
        if (total == null) total = gauge.expected;
        if (done == null) done = gauge.live;
      }
      // Never fabricate "0/N" from a byte-estimated prompt before prefill starts or cache reuse is reported.
      let fallback = newTokens > 0 ? newTokens : null;
      if (fallback == null && !contextApprox && activelyPrefilling) fallback = contextTokens;
      if (total == null && fallback != null) {
        total = fallback;
        if (done == null) done = soleOnNode && gauge.live != null ? gauge.live : 0;
      }
    }

    return Object.assign({
      id: sess && sess.id ? String(sess.id) : shortReqId(r.id),
      fullId: r.id != null ? String(r.id) : (sess && sess.id ? String(sess.id) : ""),
      node: r.group || (matched ? matched.backendName : "…"),
      requestedModel, loadedModel, displayModel: requestedModel || loadedModel,
      step, stepNote, prefillDone: done, prefillTotal: total, generatedTokens, elapsedS, speedTps,
      maxContext: positive(sess && sess.max_context) || positive(b && b.max_context),
      maxTokens: positive(sess && sess.max_tokens) || positive(r.max_tokens),
      memoryBytes: positive(sess && sess.memory_bytes),
      client: r.ua || r.client || (sess && sess.client) || "client",
      key: r.key || null, apiKeyId: r.api_key_id || null, apiKeyName: r.api_key_name || null,
      swarm: r.swarm || null, member: r.member || null, repo: r.repo || null,
      convTitle: r.conv_title || null, lastPrompt: r.last_prompt || null, turns: positive(r.turns),
      bytesIn: finOr(r.bytes_in, 0), method: r.method || "POST", path: r.path || "",
      tsStart: r.ts_start, promptTail: r.prompt_tail || null, isDirect: false,
    }, counts);
  }

  // A backend session with no router request: direct-to-mlx-serve traffic.
  function directSessionRow(c) {
    const { sess: s, backend: b } = c;
    const loadedModel = (s.model ? String(s.model) : "") || (b && b.model ? String(b.model) : "");
    const counts = contextCounts(s, {});
    const { contextTokens: ctx, newTokens } = counts;
    const step = normalizeActiveStep(s.phase || "generating");
    let { done, total } = sessionPrefill(s);
    if (step.cls === "is-pre") {
      const gauge = prefillGauges(b && b.latest ? b.latest : null);
      if (total == null) total = gauge.expected;
      if (done == null) done = gauge.live;
      const fallback = newTokens > 0 ? newTokens : ctx;
      if (total == null && fallback != null) {
        total = fallback;
        if (done == null) done = gauge.live != null ? gauge.live : 0;
      }
    }
    return Object.assign({
      id: s.id ? String(s.id) : "s" + (c.idx + 1),
      fullId: s.id ? String(s.id) : c.backendName + ":session-" + (c.idx + 1),
      node: c.backendName, requestedModel: "", loadedModel, displayModel: loadedModel,
      step, prefillDone: done, prefillTotal: total,
      generatedTokens: positive(s.generated_tokens) || 0,
      maxContext: positive(s.max_context) || positive(b && b.max_context),
      maxTokens: positive(s.max_tokens),
      elapsedS: fin(s.elapsed_s) && s.elapsed_s >= 0 ? s.elapsed_s : null,
      speedTps: positive(s.speed_tps),
      memoryBytes: positive(s.memory_bytes),
      client: s.client || "direct", key: null, bytesIn: 0, method: "POST", path: "", tsStart: null,
      promptTail: null, isDirect: true,
    }, counts);
  }

  function rowMatchesKeyFilter(r, filterId) {
    if (!filterId) return true;
    const id = r && r.api_key_id != null ? String(r.api_key_id) : "";
    return filterId === "su" ? (!id || id === "su") : id === filterId;
  }

  function normalizeKeyOptions(list) {
    const out = [];
    const seen = new Set();
    for (const item of Array.isArray(list) ? list : []) {
      const rawId = item && (item.id != null ? item.id : item.api_key_id);
      const id = rawId != null ? String(rawId) : "";
      if (!id || seen.has(id)) continue;
      seen.add(id);
      out.push({ value: id, label: item.name ? String(item.name) : id });
    }
    return out;
  }

  function knownKeyOptions(primaryList) {
    const primary = normalizeKeyOptions(primaryList);
    if (primary.length) return primary;
    const fallback = [
      lastRequests && lastRequests.api_keys,
      lastStatsHistory && lastStatsHistory.filter_options && lastStatsHistory.filter_options.api_keys,
      lastStatsHistory && lastStatsHistory.by_key,
      lastKeysData && lastKeysData.keys,
    ].flatMap((arr) => (Array.isArray(arr) ? arr : []));
    return normalizeKeyOptions(fallback);
  }

  function lookupKeyName(id) {
    if (!id) return "";
    const match = knownKeyOptions(lastRequests && lastRequests.api_keys).find((o) => o.value === id)
      || normalizeKeyOptions(lastStatsHistory && lastStatsHistory.filter_options && lastStatsHistory.filter_options.api_keys)
        .find((o) => o.value === id)
      || normalizeKeyOptions(lastStatsHistory && lastStatsHistory.by_key).find((o) => o.value === id)
      || normalizeKeyOptions(lastKeysData && lastKeysData.keys).find((o) => o.value === id);
    return match ? match.label : id;
  }

  function buildRequestsUrl() {
    return requestsKeyFilter
      ? ROUTES.requests + "&api_key_id=" + encodeURIComponent(requestsKeyFilter)
      : ROUTES.requests;
  }

  function clearRequestEtags() {
    for (const k of Array.from(routeEtags.keys())) {
      if (k.startsWith(ROUTES.requests)) routeEtags.delete(k);
    }
  }

  function renderRequestsKeyFilter(primaryList) {
    populateStatsSelect($("req-filter-key"), "All keys", knownKeyOptions(primaryList),
      requestsKeyFilter, lookupKeyName(requestsKeyFilter));
  }

  function renderRequestsKeyPill() {
    const pill = $("overview-req-key-pill");
    if (!pill) return;
    pill.hidden = !requestsKeyFilter || isClientView();
    if (pill.hidden) {
      pill.replaceChildren();
      return;
    }
    const close = button({
      className: "follow-pill-x",
      title: "Clear API key filter",
      "aria-label": "Clear API key filter",
    }, (ev) => {
      ev.stopPropagation();
      setRequestsKeyFilter("");
    }, "×");
    pill.replaceChildren(span(null, "key: " + lookupKeyName(requestsKeyFilter)), close);
  }

  function setRequestsKeyFilter(nextId) {
    requestsKeyFilter = String(nextId || "");
    const sel = $("req-filter-key");
    if (sel) sel.value = requestsKeyFilter;
    activeCache = null;
    clearRequestEtags();
    renderRequestsKeyPill();
    if (lastRequests) {
      if (activeTab === "overview") renderOverviewRequests(lastRequests);
      if (activeTab === "requests") {
        renderActiveRequests();
        renderRequests(lastRequests);
      }
    }
    requestsSeq += 1;
    if (busy.requests) {
      requestsRefetch = true;
      return;
    }
    pollRequests();
  }

  function collectActiveRequests(reqData, backendsData) {
    const inflightRaw = reqData && Array.isArray(reqData.inflight) ? reqData.inflight : [];
    const inflightByNode = new Map();
    for (const r of inflightRaw) {
      if (r.group) inflightByNode.set(r.group, (inflightByNode.get(r.group) || 0) + 1);
    }
    const inflight = requestsKeyFilter && (!reqData || reqData.api_key_id !== requestsKeyFilter)
      ? inflightRaw.filter((r) => rowMatchesKeyFilter(r, requestsKeyFilter))
      : inflightRaw;
    const pool = sessionPool(backendsData);
    const routed = inflight.map((r) => routedRow(r, pool, inflightByNode, Boolean(requestsKeyFilter)));
    if (requestsKeyFilter) return routed;
    return routed.concat(pool.all.filter((c) => !c.used).map(directSessionRow));
  }

  // Computed once per (requests, backends) snapshot and shared by every panel.
  function activeRequests() {
    const key = [lastRequests, lastBackends, backendsPollOk, requestsKeyFilter];
    if (!activeCache || activeCache.key.some((v, i) => v !== key[i])) {
      activeCache = { key, rows: collectActiveRequests(lastRequests, lastBackends) };
    }
    return activeCache.rows;
  }

  function buildActiveContextBar(item, barClass, segPrefix) {
    const ctx = item.contextTokens || 0;
    const gen = item.generatedTokens || 0;
    const cls = item.step.cls;
    const unconfirmed = ["is-route", "is-queued", "is-pre"].includes(cls) && item.reusedTokens == null && gen === 0;
    if (!(ctx > 0 || gen > 0) || unconfirmed) {
      const title = item.stepNote || (unconfirmed ? "Checking cache…" : item.step.label);
      return div({ className: barClass, title },
        div({ className: "tb-live", style: "width:" + (cls === "is-queued" ? 18 : 28) + "%" }));
    }
    const denom = item.maxContext ? Math.max(item.maxContext, ctx + gen) : Math.max(1, ctx + gen);
    const split = item.reusedTokens != null && item.newTokens != null;
    const parts = split
      ? [["reused", item.reusedTokens], ["new", item.newTokens], ["gen", gen]]
      : [["new", ctx], ["gen", gen]];
    const title = [
      item.reusedTokens != null ? "reused " + fmtInt(item.reusedTokens) : null,
      item.newTokens != null
        ? "new " + fmtInt(item.newTokens)
        : (ctx > 0 ? (item.contextApprox ? "~" : "") + fmtInt(ctx) + " prompt" : null),
      gen > 0 ? "generated " + fmtInt(gen) : null,
      item.maxContext ? "max " + fmtContextLimit(item.maxContext) : null,
    ].filter(Boolean).join(" · ");
    return div({ className: barClass, title },
      parts.filter(([, n]) => n > 0).map(([name, n]) => widthSeg(segPrefix + name, (n / denom) * 100, 2)));
  }

  const prefillProgress = (item) =>
    (item.step.cls === "is-pre" && item.prefillDone != null && item.prefillTotal > 0
      ? Math.min(item.prefillDone, item.prefillTotal)
      : null);

  function fmtStepBoxLabel(item) {
    const done = prefillProgress(item);
    if (done != null) return "Prefilling " + fmtTokCompact(done) + "/" + fmtTokCompact(item.prefillTotal);
    if (item.step.cls !== "is-gen") return item.step.label;
    return "Generating " + (item.generatedTokens > 0 ? fmtTokCompact(item.generatedTokens) : "—");
  }

  function fmtStepBoxTitle(item) {
    if (item.stepNote) return item.stepNote;
    const done = prefillProgress(item);
    if (done != null) {
      const pct = Math.round((done / item.prefillTotal) * 100);
      return "Prefilling " + fmtInt(done) + " / " + fmtInt(item.prefillTotal) + " tokens (" + pct + "%)";
    }
    if (item.step.cls === "is-gen" && item.generatedTokens > 0) {
      return "Generating (" + fmtInt(item.generatedTokens) + " tokens)";
    }
    return item.step.label;
  }

  function buildStepPillNode(item, baseCls) {
    const cls = baseCls + " " + item.step.cls;
    const title = fmtStepBoxTitle(item);
    const numbered = (label, numCls, text) => span({ className: cls + " has-num", title },
      span("step-lbl", label), " ", span("step-num " + numCls, text));
    const done = prefillProgress(item);
    if (done != null) {
      return numbered("Prefilling", "is-pre-num", fmtTokCompact(done) + "/" + fmtTokCompact(item.prefillTotal));
    }
    if (item.step.cls !== "is-gen") return span({ className: cls, title }, item.step.label);
    const n = item.generatedTokens > 0 ? fmtTokCompact(item.generatedTokens) : "—";
    return numbered("Generating", "is-gen-num", n + " tok");
  }

  // ---- conversation labels ----

  function resolveConvLabel(key, src) {
    const cached = (key && convLabelCache.get(key)) || {};
    const convTitle = src.convTitle || src.conv_title || cached.convTitle || null;
    const rawLastPrompt = src.lastPrompt || src.last_prompt || cached.lastPrompt || null;
    const lastPrompt = rawLastPrompt && rawLastPrompt !== convTitle ? rawLastPrompt : null;
    return {
      swarm: src.swarm || cached.swarm || null,
      member: src.member || cached.member || null,
      repo: src.repo || cached.repo || null,
      convTitle,
      lastPrompt,
      turns: positive(src.turns),
    };
  }

  function recordConvLabel(key, src) {
    if (!key || !src) return;
    const { swarm, member, repo, convTitle, lastPrompt } = resolveConvLabel(key, src);
    if (!(swarm || member || repo || convTitle || lastPrompt)) return;
    convLabelCache.set(key, { swarm, member, repo, convTitle, lastPrompt });
    if (convLabelCache.size > 512) convLabelCache.delete(convLabelCache.keys().next().value);
  }

  function buildConvSummaryNode(info, clsName) {
    const swarmTag = info.swarm && info.member ? info.swarm + "/" + info.member : (info.swarm || info.member || null);
    const turns = info.turns != null ? info.turns : null;
    const hasPrompt = Boolean(info.lastPrompt && info.lastPrompt !== info.convTitle);
    const parts = [
      swarmTag ? span({ className: "conv-tag is-swarm", title: "Swarm: " + swarmTag }, swarmTag) : null,
      info.repo ? span({ className: "conv-tag is-repo", title: "Repo: " + info.repo }, info.repo) : null,
      hasPrompt
        ? [
          info.convTitle ? span({ className: "conv-title conv-session", title: "Session: " + info.convTitle }, info.convTitle) : null,
          info.convTitle ? span({ className: "conv-sep", "aria-hidden": "true" }, "›") : null,
          span({ className: "conv-last-prompt", title: "Prompt: " + info.lastPrompt }, info.lastPrompt),
        ]
        : (info.convTitle ? span({ className: "conv-title", title: info.convTitle }, info.convTitle) : null),
      turns != null ? span({ className: "conv-turns", title: turns + " messages in conversation" }, turns + "t") : null,
    ].flat();
    const title = [
      swarmTag,
      info.repo,
      hasPrompt && info.convTitle ? "Session: " + info.convTitle : info.convTitle,
      hasPrompt ? "Prompt: " + info.lastPrompt : null,
      turns != null ? turns + " turns" : null,
    ].filter(Boolean).join(" · ");
    return span({ className: clsName, title }, parts);
  }

  // ---- requests tab: active table ----

  function activeRequestRow(item, showMemory) {
    const modelTitle = item.requestedModel && item.loadedModel && item.requestedModel !== item.loadedModel
      ? item.requestedModel + " (Loaded: " + item.loadedModel + ")"
      : (item.displayModel || "");
    let ctxText = item.bytesIn > 0 ? fmtBytes(item.bytesIn) : "—";
    if (item.contextTokens != null) ctxText = (item.contextApprox ? "~" : "") + fmtInt(item.contextTokens);
    const denom = (text) => span("ar-denom", " / " + text);
    const reused = item.reusedTokens != null ? fmtInt(item.reusedTokens) : "—";
    const pct = item.reusedTokens != null && item.contextTokens > 0
      ? Math.round((item.reusedTokens / item.contextTokens) * 100)
      : null;
    const td = (attrs, ...children) => el("td", attrs, ...children);
    return el("tr", "ar-row",
      td(null, span({ className: "ar-id-pill", title: item.fullId }, item.id)),
      td(null, span("ar-node-wrap",
        span("trace-node", item.node),
        item.isDirect ? span("ar-direct-tag", "direct") : null,
        item.apiKeyName ? span({
          className: "req-key-tag",
          title: item.apiKeyId ? "API key " + item.apiKeyId : "API key",
        }, item.apiKeyName) : null)),
      td({ className: "ar-model-cell" + (item.displayModel ? "" : " is-empty"), title: modelTitle },
        fmtModelShort(item.displayModel) || "—"),
      td(null, buildStepPillNode(item, "ar-step-pill")),
      td(null, div("ar-ctx-cell",
        span("ar-ctx-nums", ctxText, item.maxContext ? denom(fmtContextLimit(item.maxContext)) : null),
        buildActiveContextBar(item, "ar-ctx-bar", "ar-seg-"))),
      td({ title: pct != null ? reused + " cached (" + pct + "%)" : "" }, reused),
      td(null, el("span", null,
        item.generatedTokens > 0 || item.step.cls === "is-gen" ? fmtInt(item.generatedTokens) : "—",
        item.maxTokens ? denom(fmtInt(item.maxTokens)) : null)),
      td(null, fmtElapsedActive(item.elapsedS)),
      td("ar-speed" + (item.speedTps != null ? "" : " is-empty"),
        item.speedTps != null ? item.speedTps.toFixed(1) + " tok/s" : "—"),
      showMemory ? td("ar-mem", fmtMemBinary(item.memoryBytes)) : null);
  }

  function renderActiveRequests() {
    const table = $("req-active-table");
    if (!table) return;
    const active = activeRequests();
    const pill = $("req-active-pill");
    if (pill) {
      pill.textContent = active.length + " running";
      pill.classList.toggle("is-idle", active.length === 0);
    }
    const routed = lastStats && lastStats.total ? finOr(lastStats.total.routed, null) : null;
    setText("req-active-served", routed != null ? fmtInt(routed) + " served" : "");
    const showMemory = active.some((item) => item.memoryBytes != null);
    const headers = ["ID", "Node", "Model", "Step", "Context", "Reused", "Generated", "Elapsed", "Speed"];
    if (showMemory) headers.push("Memory");
    buildTable(table, headers, active.map((item) => activeRequestRow(item, showMemory)), "Idle — no active requests");
  }

  // ---- overview speed charts ----

  function measureGrowCanvasHeight(canvas, fallback) {
    if (!canvas) return fallback;
    const grid = $("overview-rgl-grid");
    if (grid && grid.classList.contains("is-mobile-stack")) return fallback;
    const parent = canvas.parentNode;
    const slot = parent && parent.classList && parent.classList.contains("rgl-canvas-slot") ? parent : null;
    if (grid && grid.classList.contains("is-rgl-ready") && slot && slot.clientHeight >= 40) {
      return Math.max(44, Math.min(520, Math.round(slot.clientHeight)));
    }
    return fallback;
  }

  function setSpanAxis(axis, spanS) {
    if (axis) axis.replaceChildren(span(null, fmtWindowAgoLabel(spanS)), span(null, "now"));
  }

  // Shared frame for the two speed charts: canvas, axis padding, gridlines and Y labels.
  function speedChartFrame(canvas, axis, rawMax, floor, plotStart, spanS) {
    const view = setupCanvas(canvas, 0, measureGrowCanvasHeight(canvas, 146));
    if (!view) return null;
    const { ctx, width, height } = view;
    const box = plotBox(width, height, 42, 10, 10, 10);
    if (axis) axis.setAttribute("style", "padding-left:" + box.padL + "px;padding-right:" + box.padR + "px");
    const yMax = niceAxisMax(rawMax, floor);
    axisStyle(ctx);
    const bands = box.plotH < 72 ? 2 : 4;
    gridRows(ctx, box, bands, (g) => fmtTokAxis(yMax * (1 - g / bands)));
    const clamp = (v) => Math.max(0, Math.min(1, v));
    return Object.assign({
      ctx,
      toX: (t) => box.padL + clamp((t - plotStart) / spanS) * box.plotW,
      toY: (v) => box.base - clamp(v / yMax) * box.plotH,
    }, box);
  }

  function formedFollowers() {
    const leaderOf = new Map();
    const groups = [];
    const cl = lastStats && lastStats.cluster;
    const formed = cl && cl.switcher && Array.isArray(cl.switcher.formed) ? cl.switcher.formed : [];
    for (const fg of formed.filter(isMultiGroup)) {
      const leader = String(fg.leader || fg.members[0]);
      groups.push(leader + "×" + fg.members.length);
      for (const m of fg.members) {
        if (m && String(m) !== leader) leaderOf.set(String(m), leader);
      }
    }
    return { leaderOf, groups };
  }

  const NODE_COLORS = ["#f59e78", "#60a5fa", "#00e178", "#c77dff", "#ffbe28", "#38bdf8"];

  // Per-node timestamped decode series inside the trailing window. Followers keep their history so TP
  // transitions do not erase past curves, but are excluded from the live total to avoid double counting.
  function decodeSeries(tStart, tEnd) {
    const backends = (lastBackends && lastBackends.backends) || {};
    const { leaderOf, groups } = formedFollowers();
    const out = { nodes: [], tpGroups: groups, liveTotal: 0, liveAny: false, minSampleTs: tEnd };
    Object.keys(backends).sort().forEach((name, idx) => {
      const b = backends[name] || {};
      const dn = findDisplayNode(name, b.box);
      const tpLeader = leaderOf.get(name) || null;
      const isFollower = Boolean(tpLeader || (dn && dn.tp != null));
      const sampled = !isFollower && backendsPollOk && b.ok === true;
      const liveDec = sampled ? finOr((b.latest || {}).decode_tps, null) : null;
      if (liveDec != null) {
        out.liveTotal += liveDec;
        out.liveAny = true;
      }
      const s = b.series || {};
      const ts = Array.isArray(s.t) ? s.t : [];
      const dec = Array.isArray(s.decode_tps) ? s.decode_tps : [];
      const pts = [];
      for (let i = 0; i < Math.min(ts.length, dec.length); i += 1) {
        if (!fin(ts[i]) || ts[i] < tStart - 15) continue;
        out.minSampleTs = Math.min(out.minSampleTs, ts[i]);
        pts.push({ t: ts[i], v: fin(dec[i]) && dec[i] >= 0 ? dec[i] : null });
      }
      if (isFollower && !pts.some((p) => p.v != null && p.t >= tStart)) return;
      const match = /^S(\d+)$/i.exec(name);
      const color = NODE_COLORS[(match ? Math.max(0, Number(match[1]) - 1) : idx) % NODE_COLORS.length];
      out.nodes.push({ name, color, liveDec, isFollower, tpLeader, pts });
    });
    return out;
  }

  // Per-node samples are averaged inside each bucket before summing, so 1 Hz samples never double count.
  function aggregateDecode(nodes, tStart, tEnd, stepS) {
    const buckets = new Map();
    for (const node of nodes) {
      for (const p of node.pts) {
        if (p.t < tStart || p.v == null) continue;
        const t = Math.round(p.t / stepS) * stepS;
        if (!buckets.has(t)) buckets.set(t, new Map());
        const sums = buckets.get(t);
        const acc = sums.get(node.name) || [0, 0];
        sums.set(node.name, [acc[0] + p.v, acc[1] + 1]);
      }
    }
    const round1 = (v) => Math.round(v * 10) / 10;
    const points = Array.from(buckets).sort((a, b) => a[0] - b[0]).map(([t, sums]) => {
      let total = 0;
      const byNode = {};
      for (const [name, [s, n]] of sums) {
        byNode[name] = round1(s / n);
        total += s / n;
      }
      return { t, v: round1(total), byNode };
    });
    if (points.length) return points;
    const hist = clusterHist.dec;
    return hist.map((v, i) => ({ t: tEnd - (hist.length - 1 - i) * (POLL_MS / 1000), v, byNode: {} }));
  }

  function renderGenHeader(series) {
    const isLive = series.liveAny && series.liveTotal > 0.1;
    const pill = $("overview-gen-pill");
    if (pill) {
      pill.textContent = series.liveAny ? series.liveTotal.toFixed(1) + " tok/s" : "—";
      pill.classList.toggle("is-live", isLive);
    }
    const base = isLive ? "cluster total" : "idle";
    setText("overview-gen-sub", series.tpGroups.length ? base + " · TP " + series.tpGroups.join(",") : base);
    const legend = $("overview-gen-legend");
    if (!legend) return;
    legend.hidden = !(genSpeedMode === "node" && series.nodes.length);
    if (legend.hidden) return;
    legend.replaceChildren(...series.nodes.map((n) => {
      let suffix = n.liveDec != null ? " " + n.liveDec.toFixed(0) : "";
      if (n.isFollower) suffix = n.tpLeader ? " (TP→" + n.tpLeader + ")" : " (TP)";
      const style = "background:" + n.color + (n.isFollower ? ";opacity:0.5" : "");
      return span("hist-lg-item", el("i", { className: "lg-sq", style }), n.name + suffix);
    }));
  }

  function splitByGap(pts, gapS) {
    const segs = [];
    for (const p of pts) {
      const cur = segs[segs.length - 1];
      if (cur && p.t - cur[cur.length - 1].t <= gapS) cur.push(p);
      else segs.push([p]);
    }
    return segs;
  }

  function dotAt(frame, p, r) {
    circle(frame.ctx, frame.toX(p.t), frame.toY(p.v), r);
    frame.ctx.fill();
  }

  function drawNodeCurves(frame, nodes, gapS, plotStart) {
    const { ctx } = frame;
    const dash = (pattern) => {
      if (typeof ctx.setLineDash === "function") ctx.setLineDash(pattern);
    };
    for (const n of nodes) {
      const pts = n.pts.filter((p) => p.t >= plotStart && p.v != null);
      if (!pts.length) continue;
      ctx.strokeStyle = n.color;
      ctx.fillStyle = n.color;
      ctx.lineWidth = 1.6;
      if (n.isFollower) dash([4, 3]);
      for (const seg of splitByGap(pts, gapS)) {
        if (seg.length === 1) dotAt(frame, seg[0], 2.5);
        else strokePath(ctx, seg.map((p) => [frame.toX(p.t), frame.toY(p.v)]));
      }
      if (n.isFollower) dash([]);
    }
  }

  function areaFill(ctx, top, bottom) {
    if (typeof ctx.createLinearGradient !== "function") return "rgba(245, 158, 120, 0.14)";
    const g = ctx.createLinearGradient(0, top, 0, bottom);
    g.addColorStop(0, "rgba(245, 158, 120, 0.24)");
    g.addColorStop(1, "rgba(245, 158, 120, 0.01)");
    return g;
  }

  function drawAggregateArea(frame, pts, gapS) {
    const { ctx, toX, toY, padT, base } = frame;
    const fill = areaFill(ctx, padT, base);
    for (const seg of splitByGap(pts, gapS)) {
      if (seg.length === 1) {
        ctx.fillStyle = "#f59e78";
        dotAt(frame, seg[0], 3);
        continue;
      }
      const line = seg.map((p) => [toX(p.t), toY(p.v)]);
      ctx.beginPath();
      ctx.moveTo(toX(seg[0].t), base);
      for (const [x, y] of line) ctx.lineTo(x, y);
      ctx.lineTo(toX(seg[seg.length - 1].t), base);
      if (typeof ctx.closePath === "function") ctx.closePath();
      ctx.fillStyle = fill;
      ctx.fill();
      ctx.strokeStyle = "#f59e78";
      ctx.lineWidth = 1.8;
      strokePath(ctx, line);
    }
  }

  function renderGenSpeedChart() {
    const wrap = $("overview-gen-mode");
    const scoped = wrap && wrap.querySelectorAll(".seg-btn[data-gen-mode]");
    for (const btn of scoped && scoped.length ? scoped : document.querySelectorAll(".seg-btn[data-gen-mode]")) {
      btn.classList.toggle("is-active", btn.dataset.genMode === genSpeedMode);
    }
    const backends = lastBackends || {};
    const tEnd = finOr(backends.now, Date.now() / 1000);
    const windowS = 300;
    const tStart = tEnd - windowS;
    const stepS = Math.max(1, Math.round(finOr(backends.interval_s, 1)));
    const gapS = Math.max(10, stepS * 4);
    const series = decodeSeries(tStart, tEnd);
    const aggPts = aggregateDecode(series.nodes, tStart, tEnd, stepS);
    renderGenHeader(series);

    const spanS = Math.max(60, windowS, tEnd - series.minSampleTs) > windowS ? windowS : windowS;
    const plotStart = tEnd - spanS;
    const axis = $("overview-gen-axis");
    setSpanAxis(axis, spanS);
    const canvas = $("overview-gen-canvas");
    if (!canvas || activeTab !== "overview") return;
    const byNode = genSpeedMode === "node";
    const shown = (byNode ? series.nodes.flatMap((n) => n.pts) : aggPts).filter((p) => p.t >= plotStart && p.v != null);
    const rawMax = Math.max(0, ...shown.map((p) => p.v));
    const frame = speedChartFrame(canvas, axis, rawMax, 40, plotStart, spanS);
    if (!frame) return;
    const visible = aggPts.filter((p) => p.t >= plotStart);
    if (byNode) drawNodeCurves(frame, series.nodes, gapS, plotStart);
    else drawAggregateArea(frame, visible, gapS);
    genChartState = { mode: genSpeedMode, padL: frame.padL, plotW: frame.plotW, plotStart, spanS, aggPts: visible };
  }

  function prefillPoints() {
    const recent = lastRequests && Array.isArray(lastRequests.recent) ? lastRequests.recent : [];
    const pts = [];
    for (const r of recent) {
      const sp = computeRequestSpeeds(r);
      const t = r.ts_end || r.ts_start;
      if (!positive(sp.prefillTps) || !fin(t)) continue;
      pts.push({
        t, tps: sp.prefillTps, uncached: sp.uncached || 0, ttftMs: sp.ttftMs,
        node: r.group || "—", model: r.model || "",
      });
    }
    return pts.sort((a, b) => a.t - b.t);
  }

  // Tightest trailing window that contains points (5m, 15m, 1h, 6h, 1d, then the actual span).
  function prefillWindow(all, now) {
    if (!all.length) return { spanS: 300, pts: [] };
    for (const spanS of [300, 900, 3600, 21600, 86400]) {
      const pts = all.filter((p) => p.t >= now - spanS);
      if (pts.length) return { spanS, pts };
    }
    return { spanS: Math.max(300, now - all[0].t), pts: all };
  }

  // Token-weighted average prompt speed over the plotted points.
  function weightedTps(pts) {
    if (!pts.length) return null;
    const timed = pts.filter((p) => p.uncached > 0 && p.ttftMs > 0);
    const secs = timed.reduce((a, p) => a + p.ttftMs / 1000, 0);
    if (secs > 0) return timed.reduce((a, p) => a + p.uncached, 0) / secs;
    return pts.reduce((a, p) => a + p.tps, 0) / pts.length;
  }

  function drawLollipop(ctx, x, y, baseY, hover) {
    const radius = hover ? 4.8 : 3.6;
    ctx.strokeStyle = hover ? "#93c5fd" : "rgba(96, 165, 250, 0.55)";
    ctx.lineWidth = hover ? 2 : 1.5;
    segment(ctx, x, baseY, x, Math.min(baseY, y + radius));
    ctx.fillStyle = "#070908";
    circle(ctx, x, y, radius);
    ctx.fill();
    ctx.strokeStyle = hover ? "#bfdbfe" : "#60a5fa";
    ctx.lineWidth = hover ? 2.2 : 1.7;
    circle(ctx, x, y, radius);
    ctx.stroke();
  }

  function renderPromptSpeedChart() {
    const all = prefillPoints();
    const latest = all.length ? Math.max(Date.now() / 1000, all[all.length - 1].t) : Date.now() / 1000;
    const now = finOr(lastRequests && lastRequests.now, latest);
    const { spanS, pts } = prefillWindow(all, now);
    const avg = weightedTps(pts);
    const pill = $("overview-pre-pill");
    if (pill) {
      pill.textContent = avg != null ? fmtInt(Math.round(avg)) + " tok/s" : "—";
      pill.classList.toggle("is-live", avg != null);
    }
    setText("overview-pre-sub", pts.length ? pts.length + " req" + (pts.length === 1 ? "" : "s") : "idle");
    const axis = $("overview-pre-axis");
    setSpanAxis(axis, spanS);
    const canvas = $("overview-pre-canvas");
    if (!canvas || activeTab !== "overview") return;
    const rawMax = Math.max(0, ...pts.map((p) => p.tps));
    const frame = speedChartFrame(canvas, axis, rawMax, 1000, now - spanS, spanS);
    if (!frame) return;
    const screenPts = pts.map((pt, i) => {
      const x = frame.toX(pt.t);
      const y = frame.toY(pt.tps);
      drawLollipop(frame.ctx, x, y, frame.base, i === promptHoverIdx);
      return { x, y, pt };
    });
    promptChartState = { padL: frame.padL, plotW: frame.plotW, screenPts };
  }

  function redrawOverviewChartCanvasesOnly() {
    if (activeTab !== "overview") return;
    if (lastStats) drawTrafficChart();
    renderGenSpeedChart();
    renderPromptSpeedChart();
    if (overviewFlowView) overviewFlowView.resizeAndDraw();
  }

  // ---- traffic flow Sankey engine (OLED fiber-optic canvas) ----

  const FONT_MONO = '"JetBrains Mono", ui-monospace, "SF Mono", Menlo, monospace';
  const FLOW_COL_TITLES = ["CLIENT", "SWARM / ROUTE", "SERVER", "MODEL"];
  // Cohesive cool sapphire / cyan / teal optical grammar; semantic accents reserved for state/kind.
  const FLOW_PALETTES = [
    ["#00c8ff", "#38bdf8", "#60a5fa", "#7dd3fc", "#818cf8", "#2dd4bf", "#93c5fd"],
    ["#2dd4bf", "#22d3ee", "#38bdf8", "#5eead4", "#60a5fa", "#67e8f9", "#818cf8"],
    ["#38bdf8", "#0ea5e9", "#60a5fa", "#2dd4bf", "#7dd3fc", "#818cf8"],
    ["#60a5fa", "#818cf8", "#38bdf8", "#2dd4bf", "#7dd3fc", "#93c5fd", "#a5b4fc"],
  ];
  const FLOW_COLOR_UNROUTED = "#ff6452";
  const FLOW_COLOR_SIDECAR = "#a78bfa";
  const FLOW_COLOR_MUTED = "#64748b";
  const FLOW_COLOR_CACHED = "#00c8ff";
  const FLOW_COLOR_DECODE = "#00e178";
  const FLOW_COLOR_PREFILL = "#ffbe28";
  const FLOW_MAX_PARTICLES = 96;

  function hexToRgb(hex) {
    const h = String(hex || "#00c8ff").replace("#", "");
    const full = h.length === 3 ? h.split("").map((c) => c + c).join("") : h;
    const n = parseInt(full, 16);
    if (!Number.isFinite(n)) return [0, 200, 255];
    return [(n >> 16) & 255, (n >> 8) & 255, n & 255];
  }

  function rgba(hex, a) {
    const [r, g, b] = hexToRgb(hex);
    return "rgba(" + r + "," + g + "," + b + "," + Math.max(0, Math.min(1, a)).toFixed(3) + ")";
  }

  function hashStr(s) {
    let h = 2166136261;
    for (let i = 0; i < s.length; i++) {
      h ^= s.charCodeAt(i);
      h = Math.imul(h, 16777619);
    }
    return h >>> 0;
  }

  function normalizeClientUa(raw) {
    const s = String(raw || "").trim();
    if (!s) return "";
    const tok = s.split(/[\s/(;]+/).find(Boolean) || "";
    const low = tok.toLowerCase();
    if (low === "omp") return "omp";
    if (low === "claude" || low === "claude-code" || low === "claude-cli") return "claude";
    if (low === "codex" || low === "codex-cli") return "codex";
    if (low === "python-urllib" || low === "python-httpx" || low === "python-requests" || low === "python" || low === "aiohttp") return "python";
    if (low === "curl") return "curl";
    if (low === "agent-local-bench") return "bench";
    if (low === "openai" || low === "openai-python" || low === "openai-js") return "openai-sdk";
    if (low === "anthropic" || low === "anthropic-python" || low === "anthropic-js") return "anthropic-sdk";
    if (low === "undici" || low === "node" || low === "node-fetch") return "node";
    if (low === "bun") return "bun";
    if (low === "go-http-client") return "go";
    if (low === "reqwest") return "rust";
    if (low === "mozilla") return "browser";
    return tok.slice(0, 24);
  }

  function isLoopbackHost(raw) {
    const s = String(raw || "").trim().toLowerCase();
    return !s || s === "127.0.0.1" || s === "::1" || s === "::ffff:127.0.0.1" || s === "localhost" || s.startsWith("127.");
  }

  function classifyFlowServerKind(name) {
    const g = String(name || "").trim();
    if (!g || g === "(no backend)") return "unrouted";
    if (/^M\d+$/.test(g)) return "sidecar";
    return "primary";
  }

  function serverBoxMap() {
    const map = new Map();
    if (lastStats && lastStats.groups) {
      for (const [k, g] of Object.entries(lastStats.groups)) {
        if (g && g.box) map.set(k, String(g.box));
      }
    }
    if (lastBackends && lastBackends.backends) {
      for (const [k, b] of Object.entries(lastBackends.backends)) {
        if (b && b.box && !map.has(k)) map.set(k, String(b.box));
      }
    }
    return map;
  }

  function formatFlowServerLabel(raw, compact) {
    if (!raw || raw === "(no backend)") return "(no backend)";
    const box = serverBoxMap().get(raw);
    if (box && box !== raw && !compact) return raw + " · " + box;
    return raw;
  }

  function formatFlowModelLabel(raw, maxChars) {
    const full = String(raw || "(no model)").trim();
    if (!full || full === "(no model)" || full.startsWith("+")) return full || "(no model)";
    const tail = full.includes("/") ? full.slice(full.lastIndexOf("/") + 1) : full;
    let abbrev = fmtModelShort(tail) || tail;
    abbrev = abbrev
      .replace(/[-_](?:o?Q\d+[a-z0-9]*|mtp|instruct|chat|base|preview|latest)(?=$|[-_])/gi, "")
      .replace(/[-_]research(?=$|[-_])/gi, "")
      .replace(/[-_]+$/, "");
    if (!abbrev) abbrev = tail;
    if (abbrev.length <= maxChars) return abbrev;
    return abbrev.slice(0, Math.max(8, maxChars - 1)) + "…";
  }

  function clipFlowText(raw, maxChars) {
    const s = String(raw || "");
    if (s.length <= maxChars) return s;
    return s.slice(0, Math.max(8, maxChars - 1)) + "…";
  }

  function flowServerSortKey(raw) {
    const m = String(raw || "").match(/^([A-Za-z]+)(\d+)$/);
    if (!m) return [2, String(raw || ""), 0];
    const pfx = m[1].toUpperCase();
    const tier = pfx === "S" ? 0 : pfx === "M" ? 1 : 2;
    return [tier, pfx, parseInt(m[2], 10) || 0];
  }

  function particleRadiusForTokens(tokens, bytesFallback) {
    const eff = tokens > 0 ? tokens : Math.max(40, Math.round((bytesFallback || 0) / 4));
    const r = 1.15 + Math.log10(Math.max(40, eff)) * 0.78;
    return Math.max(1.7, Math.min(5.2, r));
  }

  function classifyRequestParticleColor(row) {
    if (!row) return FLOW_COLOR_CACHED;
    if (row.error || !row.group || (fin(row.status) && row.status >= 400)) return FLOW_COLOR_UNROUTED;
    const p = numOr(row.prompt_tokens, 0);
    const c = numOr(row.cached_tokens, 0);
    if (p > 0 && row.cached_tokens != null) {
      return (c / p) >= 0.5 ? FLOW_COLOR_CACHED : FLOW_COLOR_PREFILL;
    }
    if (numOr(row.completion_tokens, 0) > 0) return FLOW_COLOR_DECODE;
    return FLOW_COLOR_CACHED;
  }

  function filterMatchesRequestRow(r, filterOpt) {
    if (!filterOpt) return true;
    if (filterOpt.model && String(r.model || "") !== filterOpt.model) return false;
    if (filterOpt.swarm && String(r.swarm || "") !== filterOpt.swarm) return false;
    if (filterOpt.apiKeyId) {
      const rid = r.api_key_id ? String(r.api_key_id) : "";
      if (filterOpt.apiKeyId === "su" ? Boolean(rid) : rid !== filterOpt.apiKeyId) return false;
    }
    return true;
  }

  function mapRequestRowToFlowTuple(row) {
    if (!row || typeof row !== "object") return null;
    const uaFam = normalizeClientUa(row.ua);
    const ip = String(row.client || "").trim();
    const remoteIp = ip && !isLoopbackHost(ip) ? ip : "";
    const keyId = row.api_key_id ? String(row.api_key_id).trim() : "";
    const keyName = row.api_key_name ? String(row.api_key_name).trim() : "";
    let clientId;
    let client;
    let clientKind;
    let apiKeyId = null;
    if (keyId && authState.role !== "client") {
      clientId = "key:" + keyId;
      client = keyName || keyId;
      clientKind = "key";
      apiKeyId = keyId;
    } else if (remoteIp) {
      clientId = "ip:" + remoteIp;
      client = remoteIp;
      clientKind = "ip";
    } else if (uaFam) {
      clientId = "ua:" + uaFam;
      client = uaFam;
      clientKind = "ua";
    } else {
      clientId = "local";
      client = "local";
      clientKind = "local";
    }
    const swarm = String(row.swarm || "").trim();
    let route;
    let routeKind;
    if (swarm) {
      route = swarm;
      routeKind = "swarm";
    } else if ((clientKind === "key" || clientKind === "ip") && uaFam) {
      route = uaFam;
      routeKind = "ua";
    } else {
      route = "(direct)";
      routeKind = "direct";
    }
    const grp = String(row.group || "").trim();
    const server = grp || "(no backend)";
    const serverKind = classifyFlowServerKind(server);
    const model = String(row.model || "").trim() || "(no model)";
    const phase = String(row.phase || "").toLowerCase();
    const isDecode = phase === "generating" || phase === "decode" || phase === "streaming";
    const promptTok = numOr(row.prompt_tokens, 0);
    const cachedTok = numOr(row.cached_tokens, 0);
    const compTok = numOr(row.completion_tokens, numOr(row.generated_tokens, 0));
    const totalTok = promptTok + compTok;
    const bytes = numOr(row.bytes_in, 0) + numOr(row.bytes_out, 0);
    const decodeTps = numOr(row.decode_tps, 0);
    const durMs = numOr(row.dur_ms, numOr(row.total_ms, 0));
    return {
      id: row.id ? String(row.id) : "",
      tsEnd: numOr(row.ts_end, numOr(row.ts_start, 0)),
      clientId, client, clientKind, apiKeyId, route, routeKind, server, serverKind, model,
      isDecode, promptTok, cachedTok, compTok, totalTok, bytes, decodeTps, durMs,
      isError: Boolean(row.error) || !grp || (fin(row.status) && row.status >= 400),
      color: classifyRequestParticleColor(row),
    };
  }

  function buildFallbackFlowFromRequests(reqData) {
    const recent = reqData && Array.isArray(reqData.recent) ? reqData.recent : [];
    const map = new Map();
    let totalReq = 0;
    let totalTok = 0;
    let totalErr = 0;
    for (const r of recent) {
      const t = mapRequestRowToFlowTuple(r);
      if (!t) continue;
      const key = t.clientId + "\0" + t.route + "\0" + t.server + "\0" + t.model;
      let agg = map.get(key);
      if (!agg) {
        agg = {
          client_id: t.clientId, client: t.client, client_kind: t.clientKind, api_key_id: t.apiKeyId,
          route: t.route, route_kind: t.routeKind, server: t.server, server_kind: t.serverKind, model: t.model,
          requests: 0, errors: 0, prompt_tokens: 0, cached_tokens: 0, completion_tokens: 0, tokens: 0,
        };
        map.set(key, agg);
      }
      const p = numOr(r.prompt_tokens, 0);
      const c = numOr(r.cached_tokens, 0);
      const g = numOr(r.completion_tokens, 0);
      const err = r.error ? 1 : 0;
      agg.requests += 1;
      agg.errors += err;
      agg.prompt_tokens += p;
      agg.cached_tokens += Math.min(c, p);
      agg.completion_tokens += g;
      agg.tokens += p + g;
      totalReq += 1;
      totalTok += p + g;
      totalErr += err;
    }
    return { total_requests: totalReq, total_tokens: totalTok, total_errors: totalErr, paths: Array.from(map.values()) };
  }

  function collectLiveFlowPaths(reqData, filterOpt) {
    const inflight = reqData && Array.isArray(reqData.inflight) ? reqData.inflight : [];
    const out = [];
    for (const r of inflight) {
      if (!filterMatchesRequestRow(r, filterOpt)) continue;
      const t = mapRequestRowToFlowTuple(r);
      if (t) out.push(t);
    }
    return out;
  }

  function collectRecentFlowEvents(reqData, filterOpt) {
    const recent = reqData && Array.isArray(reqData.recent) ? reqData.recent : [];
    const out = [];
    for (const r of recent) {
      if (!filterMatchesRequestRow(r, filterOpt)) continue;
      const t = mapRequestRowToFlowTuple(r);
      if (t && t.id) out.push(t);
    }
    return out;
  }

  function pickFlowColor(col, node, rank) {
    if (node.isOther) return FLOW_COLOR_MUTED;
    if (col === 2) {
      if (node.serverKind === "unrouted") return FLOW_COLOR_UNROUTED;
      if (node.serverKind === "sidecar") return FLOW_COLOR_SIDECAR;
    }
    if (col === 1 && (node.routeKind === "direct" || node.raw === "(direct)")) return FLOW_COLOR_MUTED;
    if (col === 3 && node.raw === "(no model)") return FLOW_COLOR_MUTED;
    const pal = FLOW_PALETTES[col] || FLOW_PALETTES[0];
    if (rank < pal.length) return pal[rank];
    return pal[hashStr(node.id) % pal.length];
  }

  function cubicPt(x0, y0, x1, y1, t) {
    const cx0 = x0 + (x1 - x0) * 0.48;
    const cx1 = x1 - (x1 - x0) * 0.48;
    const u = 1 - t;
    const uu = u * u;
    const tt = t * t;
    return [
      uu * u * x0 + 3 * uu * t * cx0 + 3 * u * tt * cx1 + tt * t * x1,
      uu * u * y0 + 3 * uu * t * y0 + 3 * u * tt * y1 + tt * t * y1,
    ];
  }

  function cubicYAtX(x0, y0, x1, y1, x) {
    const span = x1 - x0;
    if (span <= 0) return y0;
    const s = Math.max(0, Math.min(1, (x - x0) / span));
    // Invert symmetric S-curve x(t) = x0 + span * (3*0.48*t*(1-t)^2 + 3*0.52*t^2*(1-t) + t^3)
    let lo = 0;
    let hi = 1;
    for (let i = 0; i < 8; i++) {
      const mid = (lo + hi) * 0.5;
      const [mx] = cubicPt(x0, y0, x1, y1, mid);
      if (mx < x) lo = mid;
      else hi = mid;
    }
    const t = (lo + hi) * 0.5;
    return cubicPt(x0, y0, x1, y1, t)[1];
  }

  function roundRectPath(ctx, x, y, w, h, r) {
    const rr = Math.min(r, w * 0.5, h * 0.5);
    ctx.beginPath();
    ctx.moveTo(x + rr, y);
    ctx.lineTo(x + w - rr, y);
    if (typeof ctx.quadraticCurveTo === "function") {
      ctx.quadraticCurveTo(x + w, y, x + w, y + rr);
      ctx.lineTo(x + w, y + h - rr);
      ctx.quadraticCurveTo(x + w, y + h, x + w - rr, y + h);
      ctx.lineTo(x + rr, y + h);
      ctx.quadraticCurveTo(x, y + h, x, y + h - rr);
      ctx.lineTo(x, y + rr);
      ctx.quadraticCurveTo(x, y, x + rr, y);
    } else {
      ctx.lineTo(x + w, y);
      ctx.lineTo(x + w, y + h);
      ctx.lineTo(x, y + h);
    }
    if (typeof ctx.closePath === "function") ctx.closePath();
  }

  function drawRibbonPath(ctx, x0, sy0, sy1, x1, ty0, ty1) {
    const cx0 = x0 + (x1 - x0) * 0.48;
    const cx1 = x1 - (x1 - x0) * 0.48;
    ctx.beginPath();
    ctx.moveTo(x0, sy0);
    if (typeof ctx.bezierCurveTo === "function") {
      ctx.bezierCurveTo(cx0, sy0, cx1, ty0, x1, ty0);
      ctx.lineTo(x1, ty1);
      ctx.bezierCurveTo(cx1, ty1, cx0, sy1, x0, sy1);
    } else {
      ctx.lineTo(x1, ty0);
      ctx.lineTo(x1, ty1);
      ctx.lineTo(x0, sy1);
    }
    if (typeof ctx.closePath === "function") ctx.closePath();
  }

  function strokeCurve(ctx, x0, y0, x1, y1) {
    const cx0 = x0 + (x1 - x0) * 0.48;
    const cx1 = x1 - (x1 - x0) * 0.48;
    ctx.beginPath();
    ctx.moveTo(x0, y0);
    if (typeof ctx.bezierCurveTo === "function") ctx.bezierCurveTo(cx0, y0, cx1, y1, x1, y1);
    else ctx.lineTo(x1, y1);
    ctx.stroke();
  }

  function createTrafficFlowView(cfg) {
    const state = {
      cfg,
      metric: cfg.defaultMetric || "requests",
      flowData: null,
      livePaths: [],
      layout: null,
      prevNodes: new Map(),
      prevLinks: new Map(),
      activeParticles: [],
      seenRecentIds: new Set(),
      recentSeeded: false,
      liveNextEmitMs: new Map(),
      livePrevTokens: new Map(),
      hover: null, // { type: "node"|"link", id, col }
      pinned: null, // { type: "node"|"link", id, col }
      pointer: null,
      focusAlpha: new Map(),
      rafId: null,
      lastFrameTs: 0,
      width: 0,
      height: 0,
      reducedMotion: false,
    };

    const isReducedMotion = () => {
      try {
        return typeof window !== "undefined" && typeof window.matchMedia === "function" &&
          window.matchMedia("(prefers-reduced-motion: reduce)").matches;
      } catch (e) {
        return false;
      }
    };

    const isVisible = () => {
      if (typeof document !== "undefined" && document.hidden) return false;
      if (cfg.tab && activeTab !== cfg.tab) return false;
      const canvas = $(cfg.canvasId);
      return Boolean(canvas);
    };

    function activeFocus() {
      return state.hover || state.pinned;
    }

    function computeGraph(width, height) {
      const flow = state.flowData;
      const rawPaths = (flow && Array.isArray(flow.paths)) ? flow.paths : [];
      const merged = new Map();
      for (const p of rawPaths) {
        const cid = String(p.client_id || p.client || "local");
        const route = String(p.route || "(direct)");
        const srv = String(p.server || "(no backend)");
        const mdl = String(p.model || "(no model)");
        const key = cid + "\0" + route + "\0" + srv + "\0" + mdl;
        const cur = merged.get(key) || {
          clientId: cid, client: String(p.client || cid), clientKind: String(p.client_kind || "local"),
          apiKeyId: p.api_key_id || null, route, routeKind: String(p.route_kind || "direct"),
          server: srv, serverKind: String(p.server_kind || classifyFlowServerKind(srv)), model: mdl,
          requests: 0, errors: 0, prompt: 0, cached: 0, completion: 0, tokens: 0, live: 0, liveDecode: 0, livePrefill: 0,
        };
        cur.requests += numOr(p.requests, 0);
        cur.errors += numOr(p.errors, 0);
        cur.prompt += numOr(p.prompt_tokens, 0);
        cur.cached += numOr(p.cached_tokens, 0);
        cur.completion += numOr(p.completion_tokens, 0);
        cur.tokens += numOr(p.tokens, numOr(p.prompt_tokens, 0) + numOr(p.completion_tokens, 0));
        merged.set(key, cur);
      }
      for (const lp of state.livePaths) {
        const key = lp.clientId + "\0" + lp.route + "\0" + lp.server + "\0" + lp.model;
        const cur = merged.get(key) || {
          clientId: lp.clientId, client: lp.client, clientKind: lp.clientKind, apiKeyId: lp.apiKeyId,
          route: lp.route, routeKind: lp.routeKind, server: lp.server, serverKind: lp.serverKind, model: lp.model,
          requests: 0, errors: 0, prompt: 0, cached: 0, completion: 0, tokens: 0, live: 0, liveDecode: 0, livePrefill: 0,
        };
        cur.live += 1;
        if (lp.isDecode) cur.liveDecode += 1;
        else cur.livePrefill += 1;
        merged.set(key, cur);
      }

      const allPaths = Array.from(merged.values());
      if (!allPaths.length) return null;

      const metricVal = (p) => {
        const raw = state.metric === "tokens" ? p.tokens : p.requests;
        if (raw > 0) return raw;
        return p.live > 0 ? 1 : (state.metric === "tokens" && p.requests > 0 ? 1 : 0);
      };

      const topPad = 36;
      const botPad = 22;
      const plotH = Math.max(40, height - topPad - botPad);
      const maxPerCol = Math.max(4, Math.min(9, Math.floor((plotH + 8) / 31)));

      // Determine top-N kept IDs per column (keep live paths and fold tiny tail into "+N others")
      const colMaps = [new Map(), new Map(), new Map(), new Map()];
      const colKeyOf = (p, c) => (c === 0 ? p.clientId : c === 1 ? p.route : c === 2 ? p.server : p.model);
      for (const p of allPaths) {
        const w = metricVal(p);
        if (w <= 0) continue;
        for (let c = 0; c < 4; c++) {
          const k = colKeyOf(p, c);
          const entry = colMaps[c].get(k) || { key: k, weight: 0, live: 0, specialLast: false };
          entry.weight += w;
          entry.live += p.live;
          if (k === "(other)" || k === "other" || k === "(no backend)" || k === "(no model)") entry.specialLast = true;
          colMaps[c].set(k, entry);
        }
      }

      const keptSets = colMaps.map((m) => {
        const sorted = Array.from(m.values()).sort((a, b) => {
          if (a.specialLast !== b.specialLast) return a.specialLast ? 1 : -1;
          if ((b.live > 0) !== (a.live > 0)) return b.live > 0 ? 1 : -1;
          return b.weight - a.weight;
        });
        if (sorted.length <= maxPerCol) return new Set(sorted.map((x) => x.key));
        return new Set(sorted.slice(0, maxPerCol - 1).map((x) => x.key));
      });
      const foldedCounts = colMaps.map((m, c) => Math.max(0, m.size - keptSets[c].size));

      // Re-bucket paths using keptSets so nodes stay crisp and totals stay conserved
      const compactMap = new Map();
      const compact = width < 680;
      for (const p of allPaths) {
        const w = metricVal(p);
        if (w <= 0) continue;
        const ids = [
          keptSets[0].has(p.clientId) ? p.clientId : "__other_0__",
          keptSets[1].has(p.route) ? p.route : "__other_1__",
          keptSets[2].has(p.server) ? p.server : "__other_2__",
          keptSets[3].has(p.model) ? p.model : "__other_3__",
        ];
        const key = ids.join("\0");
        let cp = compactMap.get(key);
        if (!cp) {
          cp = {
            id: key,
            nodes: ids,
            client: ids[0] === "__other_0__" ? "+" + foldedCounts[0] + " others" : p.client,
            clientKind: ids[0] === "__other_0__" ? "other" : p.clientKind,
            apiKeyId: ids[0] === "__other_0__" ? null : p.apiKeyId,
            route: ids[1] === "__other_1__" ? "+" + foldedCounts[1] + " others" : p.route,
            routeKind: ids[1] === "__other_1__" ? "other" : p.routeKind,
            server: ids[2] === "__other_2__" ? "+" + foldedCounts[2] + " others" : p.server,
            serverKind: ids[2] === "__other_2__" ? "other" : p.serverKind,
            model: ids[3] === "__other_3__" ? "+" + foldedCounts[3] + " others" : p.model,
            requests: 0, errors: 0, prompt: 0, cached: 0, completion: 0, tokens: 0, weight: 0,
            live: 0, liveDecode: 0, livePrefill: 0,
          };
          compactMap.set(key, cp);
        }
        cp.requests += p.requests;
        cp.errors += p.errors;
        cp.prompt += p.prompt;
        cp.cached += p.cached;
        cp.completion += p.completion;
        cp.tokens += p.tokens;
        cp.weight += w;
        cp.live += p.live;
        cp.liveDecode += p.liveDecode;
        cp.livePrefill += p.livePrefill;
      }

      const paths = Array.from(compactMap.values());
      const totalWeight = paths.reduce((s, p) => s + p.weight, 0) || 1;
      const totalReq = paths.reduce((s, p) => s + p.requests, 0);
      const totalTok = paths.reduce((s, p) => s + p.tokens, 0);
      const totalLive = paths.reduce((s, p) => s + p.live, 0);

      // Build column nodes & adjacent links
      const cols = [[], [], [], []];
      const nodeById = new Map();
      const ensureNode = (c, localId, p) => {
        const nid = c + ":" + localId;
        let node = nodeById.get(nid);
        if (!node) {
          const isOther = localId.startsWith("__other_") || localId === "other" || localId === "(other)";
          const raw = c === 0 ? p.client : c === 1 ? p.route : c === 2 ? p.server : p.model;
          const label = c === 2 && !isOther
            ? formatFlowServerLabel(raw, compact)
            : c === 3 && !isOther
              ? formatFlowModelLabel(raw, 22)
              : raw;
          node = {
            id: nid, col: c, localId, raw, label, isOther,
            clientKind: c === 0 ? p.clientKind : null,
            apiKeyId: c === 0 ? p.apiKeyId : null,
            routeKind: c === 1 ? p.routeKind : null,
            serverKind: c === 2 ? p.serverKind : null,
            rawModel: c === 3 && !isOther && raw !== "(no model)" ? raw : null,
            weight: 0, requests: 0, errors: 0, prompt: 0, cached: 0, completion: 0, tokens: 0,
            live: 0, liveDecode: 0, livePrefill: 0,
            pathIds: new Set(), outLinks: [], inLinks: [],
            x: 0, y: 0, w: 10, h: 4, animY: 0, animH: 4, color: "#00c8ff",
          };
          nodeById.set(nid, node);
          cols[c].push(node);
        }
        node.weight += p.weight;
        node.requests += p.requests;
        node.errors += p.errors;
        node.prompt += p.prompt;
        node.cached += p.cached;
        node.completion += p.completion;
        node.tokens += p.tokens;
        node.live += p.live;
        node.liveDecode += p.liveDecode;
        node.livePrefill += p.livePrefill;
        node.pathIds.add(p.id);
        return node;
      };

      const linkMap = new Map();
      for (const p of paths) {
        const ns = [0, 1, 2, 3].map((c) => ensureNode(c, p.nodes[c], p));
        for (let c = 0; c < 3; c++) {
          const lid = ns[c].id + "->" + ns[c + 1].id;
          let lk = linkMap.get(lid);
          if (!lk) {
            lk = {
              id: lid, col: c, src: ns[c], dst: ns[c + 1],
              weight: 0, requests: 0, errors: 0, prompt: 0, cached: 0, completion: 0, tokens: 0,
              live: 0, liveDecode: 0, livePrefill: 0, pathIds: new Set(),
              sy0: 0, sy1: 0, ty0: 0, ty1: 0, animSy0: 0, animSy1: 0, animTy0: 0, animTy1: 0,
            };
            linkMap.set(lid, lk);
            ns[c].outLinks.push(lk);
            ns[c + 1].inLinks.push(lk);
          }
          lk.weight += p.weight;
          lk.requests += p.requests;
          lk.errors += p.errors;
          lk.prompt += p.prompt;
          lk.cached += p.cached;
          lk.completion += p.completion;
          lk.tokens += p.tokens;
          lk.live += p.live;
          lk.liveDecode += p.liveDecode;
          lk.livePrefill += p.livePrefill;
          lk.pathIds.add(p.id);
        }
      }

      const sortBottomWeight = (n) => (n.isOther ? 2 : (n.serverKind === "unrouted" || n.raw === "(no model)" || n.raw === "(direct)" ? 1 : 0));

      // Initial sort by weight descending, special buckets last
      for (let c = 0; c < 4; c++) {
        cols[c].sort((a, b) => {
          const ba = sortBottomWeight(a);
          const bb = sortBottomWeight(b);
          if (ba !== bb) return ba - bb;
          return b.weight - a.weight || a.label.localeCompare(b.label);
        });
        cols[c].forEach((n, idx) => { n.color = pickFlowColor(c, n, idx); });
      }

      // Compute horizontal positions for the 4 pillars
      const padL = compact ? 12 : 20;
      const padR = compact ? 12 : 20;
      const pillarW = compact ? 8 : 10;
      const innerW = Math.max(200, width - padL - padR - pillarW);
      const colFrac = [0.0, 0.31, 0.64, 1.0];
      const colX = colFrac.map((f) => padL + f * innerW);

      const layoutColY = (c) => {
        const list = cols[c];
        const gap = list.length > 6 ? 7 : 10;
        const minBar = 4;
        const avail = Math.max(40, plotH - gap * Math.max(0, list.length - 1));
        const rawH = list.map((n) => Math.max(minBar, (n.weight / totalWeight) * avail));
        const sumH = rawH.reduce((s, v) => s + v, 0);
        const scale = sumH > avail ? avail / sumH : 1;
        let y = topPad + Math.max(0, (avail - sumH * scale) * 0.25);
        for (let i = 0; i < list.length; i++) {
          const n = list[i];
          n.x = colX[c];
          n.w = pillarW;
          n.y = y;
          n.h = Math.max(3, rawH[i] * scale);
          y += n.h + gap;
        }
      };

      // Two-pass barycenter crossing reduction (keep Server column in natural S1..S4, M1..M4 order)
      for (let c = 0; c < 4; c++) layoutColY(c);
      for (let pass = 0; pass < 2; pass++) {
        for (let c = 1; c < 4; c++) {
          cols[c].sort((a, b) => {
            const ba = sortBottomWeight(a);
            const bb = sortBottomWeight(b);
            if (ba !== bb) return ba - bb;
            if (c === 2) {
              const ka = flowServerSortKey(a.raw);
              const kb = flowServerSortKey(b.raw);
              if (ka[0] !== kb[0]) return ka[0] - kb[0];
              if (ka[1] !== kb[1]) return ka[1].localeCompare(kb[1]);
              if (ka[2] !== kb[2]) return ka[2] - kb[2];
              return b.weight - a.weight;
            }
            const bary = (n) => {
              let num = 0;
              let den = 0;
              for (const lk of n.inLinks) {
                num += (lk.src.y + lk.src.h * 0.5) * lk.weight;
                den += lk.weight;
              }
              return den > 0 ? num / den : n.y;
            };
            return bary(a) - bary(b) || b.weight - a.weight;
          });
          layoutColY(c);
        }
      }

      // Stack outgoing and incoming ribbon attachment slots cleanly by opposite-end Y
      for (let c = 0; c < 4; c++) {
        for (const n of cols[c]) {
          n.outLinks.sort((a, b) => a.dst.y - b.dst.y);
          let sy = n.y;
          for (const lk of n.outLinks) {
            const lh = n.weight > 0 ? (lk.weight / n.weight) * n.h : 0;
            lk.sy0 = sy;
            lk.sy1 = sy + Math.max(1.2, lh);
            sy += lh;
          }
          n.inLinks.sort((a, b) => a.src.y - b.src.y);
          let ty = n.y;
          for (const lk of n.inLinks) {
            const lh = n.weight > 0 ? (lk.weight / n.weight) * n.h : 0;
            lk.ty0 = ty;
            lk.ty1 = ty + Math.max(1.2, lh);
            ty += lh;
          }
        }
      }

      // Seed animation coordinates from previous layout for smooth morphing
      const links = Array.from(linkMap.values());
      for (const n of nodeById.values()) {
        const prev = state.prevNodes.get(n.id);
        n.animY = prev ? prev.y : n.y;
        n.animH = prev ? prev.h : n.h;
      }
      for (const lk of links) {
        const prev = state.prevLinks.get(lk.id);
        lk.animSy0 = prev ? prev.sy0 : lk.sy0;
        lk.animSy1 = prev ? prev.sy1 : lk.sy1;
        lk.animTy0 = prev ? prev.ty0 : lk.ty0;
        lk.animTy1 = prev ? prev.ty1 : lk.ty1;
      }

      return {
        width, height, topPad, plotH, compact, pillarW, colX,
        cols, nodes: Array.from(nodeById.values()), nodeById, links, linkMap, paths,
        totalWeight, totalReq, totalTok, totalLive,
      };
    }

    function resolveTupleLinkIds(g, tuple) {
      if (!g || !tuple) return null;
      const rawIds = [tuple.clientId, tuple.route, tuple.server, tuple.model];
      const nids = rawIds.map((rid, c) => {
        const direct = c + ":" + rid;
        if (g.nodeById.has(direct)) return direct;
        const other = c + ":__other_" + c + "__";
        if (g.nodeById.has(other)) return other;
        return null;
      });
      if (nids.some((x) => !x)) return null;
      const linkIds = [];
      for (let c = 0; c < 3; c++) {
        const lid = nids[c] + "->" + nids[c + 1];
        if (!g.linkMap.has(lid)) return null;
        linkIds.push(lid);
      }
      return linkIds;
    }

    function enqueueRealParticle(g, tuple, opts) {
      const linkIds = resolveTupleLinkIds(g, tuple);
      if (!linkIds) return;
      if (state.activeParticles.length >= FLOW_MAX_PARTICLES) {
        state.activeParticles.shift();
      }
      const o = opts || {};
      const seed = hashStr((tuple.id || tuple.clientId) + "#" + Math.round(o.delayMs || 0) + "#" + state.activeParticles.length);
      const radius = particleRadiusForTokens(
        o.tokens != null ? o.tokens : tuple.totalTok,
        tuple.bytes,
      );
      const durSpeed = tuple.durMs > 0
        ? Math.max(0.45, Math.min(1.25, 1.15 - Math.log10(Math.max(40, tuple.durMs)) * 0.22))
        : 0.72;
      const speed = o.isLive
        ? (tuple.isDecode ? Math.min(1.45, 0.75 + Math.log1p(Math.max(1, tuple.decodeTps)) * 0.14) : 0.65)
        : durSpeed;
      state.activeParticles.push({
        linkIds,
        hop: o.startHop || 0,
        t: o.startT || 0,
        delayS: Math.max(0, (o.delayMs || 0) / 1000),
        lane: 0.16 + ((seed >>> 8) % 68) / 100,
        radius,
        speed,
        color: o.color || tuple.color || FLOW_COLOR_CACHED,
        isLive: Boolean(o.isLive),
        maxHops: o.maxHops || 3,
      });
    }

    function ingestRecentTraffic(recentTuples) {
      const g = state.layout;
      if (!g || !Array.isArray(recentTuples) || !recentTuples.length) return;
      if (!state.recentSeeded) {
        state.recentSeeded = true;
        // Seed initial replay of recent real requests from the last 120s so opening the view
        // shows real recent traffic scaled by token size, without inventing fake ambient traffic.
        const maxTs = recentTuples.reduce((m, r) => Math.max(m, r.tsEnd || 0), 0);
        const cutoff = maxTs > 0 ? maxTs - 120 : 0;
        const fresh = recentTuples
          .filter((r) => !cutoff || (r.tsEnd || 0) >= cutoff)
          .slice(0, 22);
        for (const r of recentTuples) state.seenRecentIds.add(r.id);
        const span = Math.max(1, maxTs - (fresh.length ? (fresh[fresh.length - 1].tsEnd || maxTs) : maxTs));
        fresh.forEach((r, idx) => {
          const frac = fresh.length <= 1 ? 0 : (maxTs - (r.tsEnd || maxTs)) / span;
          // Place a few already mid-flight across the 3 hops and stagger the newest smoothly.
          const initProgress = idx < 6 ? (0.15 + idx * 0.42) : 0;
          const startHop = Math.min(2, Math.floor(initProgress));
          const startT = initProgress - startHop;
          enqueueRealParticle(g, r, {
            startHop,
            startT,
            delayMs: idx < 6 ? 0 : Math.min(2800, frac * 2400 + idx * 65),
          });
        });
        return;
      }

      const newlyFinished = [];
      for (const r of recentTuples) {
        if (!state.seenRecentIds.has(r.id)) {
          state.seenRecentIds.add(r.id);
          newlyFinished.push(r);
        }
      }
      if (state.seenRecentIds.size > 600) {
        const keep = new Set(recentTuples.map((r) => r.id));
        state.seenRecentIds = keep;
      }
      if (!newlyFinished.length) return;

      const sorted = newlyFinished.slice(0, 28).sort((a, b) => (a.tsEnd || 0) - (b.tsEnd || 0));
      const minTs = sorted[0].tsEnd || 0;
      const maxTs = sorted[sorted.length - 1].tsEnd || minTs;
      const span = Math.max(0.25, maxTs - minTs);
      sorted.forEach((r, idx) => {
        const delayMs = sorted.length === 1
          ? 0
          : Math.min(2600, ((r.tsEnd - minTs) / span) * 2400 + idx * 35);
        enqueueRealParticle(g, r, { delayMs });
      });
    }

    function emitLiveInflightParticles(g, nowMs) {
      if (!g || !state.livePaths.length) {
        state.liveNextEmitMs.clear();
        state.livePrevTokens.clear();
        return;
      }
      const aliveIds = new Set();
      for (const lp of state.livePaths) {
        const lid = lp.id || (lp.clientId + "\0" + lp.route + "\0" + lp.server + "\0" + lp.model);
        aliveIds.add(lid);
        const prevTok = state.livePrevTokens.get(lid);
        const curTok = lp.compTok;
        const deltaTok = prevTok != null && curTok > prevTok ? (curTok - prevTok) : 0;
        state.livePrevTokens.set(lid, curTok);

        const nextAt = state.liveNextEmitMs.get(lid) || 0;
        if (nowMs < nextAt) continue;

        const tps = lp.isDecode ? Math.max(4, lp.decodeTps || 24) : 10;
        const rateHz = lp.isDecode
          ? Math.max(0.8, Math.min(4.8, 0.75 + Math.log1p(tps) * 0.85))
          : 1.1;
        const intervalMs = 1000 / rateHz;
        state.liveNextEmitMs.set(lid, nowMs + intervalMs);

        const effTok = lp.isDecode
          ? Math.max(250, deltaTok > 0 ? deltaTok * 18 : lp.promptTok * 0.25 + lp.compTok * 8)
          : Math.max(600, lp.promptTok || Math.round(lp.bytes / 4));
        enqueueRealParticle(g, lp, {
          isLive: true,
          tokens: effTok,
          color: lp.isDecode ? FLOW_COLOR_DECODE : FLOW_COLOR_PREFILL,
          maxHops: lp.isDecode ? 3 : 2,
        });
      }
      for (const k of Array.from(state.liveNextEmitMs.keys())) {
        if (!aliveIds.has(k)) {
          state.liveNextEmitMs.delete(k);
          state.livePrevTokens.delete(k);
        }
      }
    }

    function focusedPathSet() {
      const f = activeFocus();
      if (!f || !state.layout) return null;
      if (f.type === "node") {
        const n = state.layout.nodeById.get(f.id);
        return n ? n.pathIds : null;
      }
      const lk = state.layout.links.find((l) => l.id === f.id);
      return lk ? lk.pathIds : null;
    }

    function intersects(setA, setB) {
      if (!setA || !setB) return false;
      for (const v of setA) if (setB.has(v)) return true;
      return false;
    }

    function drawFrame(nowMs) {
      const canvas = $(cfg.canvasId);
      const emptyEl = $(cfg.emptyId);
      if (!canvas) return;
      const g = state.layout;
      if (!g) {
        if (emptyEl) emptyEl.hidden = false;
        const w = canvas.clientWidth || 720;
        const h = canvas.clientHeight || cfg.defaultHeight || 280;
        setupCanvas(canvas, w, h);
        return;
      }
      if (emptyEl) emptyEl.hidden = true;

      const dt = state.lastFrameTs > 0 ? Math.min(0.05, Math.max(0.001, (nowMs - state.lastFrameTs) / 1000)) : 0.016;
      state.lastFrameTs = nowMs;
      const morphK = state.reducedMotion ? 1 : (1 - Math.exp(-dt * 11));
      const focusK = state.reducedMotion ? 1 : (1 - Math.exp(-dt * 14));

      const focusPaths = focusedPathSet();
      const hasFocus = Boolean(focusPaths);

      // Step node & link morphs + focus alphas
      for (const n of g.nodes) {
        n.animY += (n.y - n.animY) * morphK;
        n.animH += (n.h - n.animH) * morphK;
        state.prevNodes.set(n.id, { y: n.animY, h: n.animH });
        const targetA = !hasFocus || intersects(n.pathIds, focusPaths) ? 1 : 0.16;
        const curA = state.focusAlpha.has(n.id) ? state.focusAlpha.get(n.id) : targetA;
        state.focusAlpha.set(n.id, curA + (targetA - curA) * focusK);
      }
      for (const lk of g.links) {
        lk.animSy0 += (lk.sy0 - lk.animSy0) * morphK;
        lk.animSy1 += (lk.sy1 - lk.animSy1) * morphK;
        lk.animTy0 += (lk.ty0 - lk.animTy0) * morphK;
        lk.animTy1 += (lk.ty1 - lk.animTy1) * morphK;
        state.prevLinks.set(lk.id, { sy0: lk.animSy0, sy1: lk.animSy1, ty0: lk.animTy0, ty1: lk.animTy1 });
        const active = !hasFocus || intersects(lk.pathIds, focusPaths);
        const targetA = active ? (hasFocus ? 1.0 : 0.72) : 0.07;
        const curA = state.focusAlpha.has(lk.id) ? state.focusAlpha.get(lk.id) : targetA;
        state.focusAlpha.set(lk.id, curA + (targetA - curA) * focusK);
      }

      const w = g.width;
      const h = g.height;
      const sc = setupCanvas(canvas, w, h);
      if (!sc) return;
      const ctx = sc.ctx;

      // 1) OLED micro-grid & faint column rails
      ctx.fillStyle = "rgba(255, 255, 255, 0.036)";
      for (let gx = 16; gx < w; gx += 26) {
        for (let gy = g.topPad; gy < h - 8; gy += 26) {
          ctx.fillRect(gx, gy, 1, 1);
        }
      }
      ctx.strokeStyle = "rgba(255, 255, 255, 0.04)";
      ctx.lineWidth = 1;
      for (let c = 0; c < 4; c++) {
        const rx = g.colX[c] + g.pillarW * 0.5;
        ctx.beginPath();
        ctx.moveTo(rx, g.topPad - 4);
        ctx.lineTo(rx, h - 10);
        ctx.stroke();
      }

      // 2) Column headers
      ctx.font = "600 10px " + FONT_MONO;
      ctx.textBaseline = "middle";
      for (let c = 0; c < 4; c++) {
        const x = c === 3 ? g.colX[c] + g.pillarW : g.colX[c];
        ctx.textAlign = c === 3 ? "right" : "left";
        ctx.fillStyle = "rgba(182, 198, 190, 0.78)";
        ctx.fillText(FLOW_COL_TITLES[c] + " (" + g.cols[c].length + ")", x, 17);
      }

      const pulsePhase = 0.5 + 0.5 * Math.sin(nowMs * 0.0045);
      const wavePos = ((nowMs * 0.00055) % 1);

      // 3) Subtle ambient LED backlight glow behind major / live node pillars
      if (typeof ctx.createRadialGradient === "function") {
        if (typeof ctx.save === "function") ctx.save();
        if ("globalCompositeOperation" in ctx) ctx.globalCompositeOperation = "lighter";
        for (const n of g.nodes) {
          const na = state.focusAlpha.get(n.id) ?? 1;
          if (na < 0.35 || (n.animH < 24 && !n.live)) continue;
          const cx = n.x + n.w * 0.5;
          const cy = n.animY + n.animH * 0.5;
          const r = Math.min(95, Math.max(36, n.animH * 0.85));
          const glowCol = n.live > 0 ? (n.liveDecode > 0 ? FLOW_COLOR_DECODE : FLOW_COLOR_PREFILL) : n.color;
          const rad = ctx.createRadialGradient(cx, cy, 2, cx, cy, r);
          const peak = n.live > 0 ? (0.14 + 0.06 * pulsePhase) : 0.075;
          rad.addColorStop(0, rgba(glowCol, peak * na));
          rad.addColorStop(1, rgba(glowCol, 0));
          ctx.fillStyle = rad;
          ctx.fillRect(cx - r, cy - r, r * 2, r * 2);
        }
        if (typeof ctx.restore === "function") ctx.restore();
      }

      // 4) Fiber-optic cubic Bézier ribbons (dim/unfocused first, focused/live on top)
      const sortedLinks = g.links.slice().sort((a, b) => {
        const fa = state.focusAlpha.get(a.id) || 0;
        const fb = state.focusAlpha.get(b.id) || 0;
        return fa - fb || (a.live - b.live) || (a.weight - b.weight);
      });

      for (const lk of sortedLinks) {
        const x0 = lk.src.x + lk.src.w;
        const x1 = lk.dst.x;
        const fa = state.focusAlpha.get(lk.id) ?? 0.72;
        const isLit = hasFocus && fa > 0.6;
        const isLive = lk.live > 0;
        const fillAlpha = isLit
          ? 0.40
          : isLive
            ? (0.24 + 0.07 * pulsePhase) * (hasFocus ? fa : 1)
            : 0.19 * (fa / 0.72);
        const edgeAlpha = isLit ? 0.85 : isLive ? 0.68 * (hasFocus ? fa : 1) : 0.34 * (fa / 0.72);

        const grad = typeof ctx.createLinearGradient === "function"
          ? ctx.createLinearGradient(x0, 0, x1, 0)
          : null;
        if (grad) {
          grad.addColorStop(0, rgba(lk.src.color, fillAlpha));
          if (isLive) {
            const liveCol = lk.liveDecode > 0 ? FLOW_COLOR_DECODE : FLOW_COLOR_PREFILL;
            const wCenter = Math.max(0.12, Math.min(0.88, (wavePos + lk.col * 0.27) % 1));
            grad.addColorStop(Math.max(0.02, wCenter - 0.14), rgba(lk.src.color, fillAlpha));
            grad.addColorStop(wCenter, rgba(liveCol, Math.min(0.62, fillAlpha * 1.55)));
            grad.addColorStop(Math.min(0.98, wCenter + 0.14), rgba(lk.dst.color, fillAlpha));
          }
          grad.addColorStop(1, rgba(lk.dst.color, fillAlpha));
        }
        drawRibbonPath(ctx, x0, lk.animSy0, lk.animSy1, x1, lk.animTy0, lk.animTy1);
        ctx.fillStyle = grad || rgba(lk.src.color, fillAlpha);
        ctx.fill();

        // Top & bottom luminous glass filaments
        if (edgeAlpha > 0.05) {
          const eGrad = typeof ctx.createLinearGradient === "function"
            ? ctx.createLinearGradient(x0, 0, x1, 0)
            : null;
          if (eGrad) {
            eGrad.addColorStop(0, rgba(lk.src.color, edgeAlpha));
            if (isLive) {
              const liveCol = lk.liveDecode > 0 ? FLOW_COLOR_DECODE : FLOW_COLOR_PREFILL;
              eGrad.addColorStop(0.5, rgba(liveCol, Math.min(1, edgeAlpha * 1.2)));
            }
            eGrad.addColorStop(1, rgba(lk.dst.color, edgeAlpha));
          }
          ctx.strokeStyle = eGrad || rgba(lk.src.color, edgeAlpha);
          ctx.lineWidth = isLit || isLive ? 1.2 : 0.75;
          strokeCurve(ctx, x0, lk.animSy0 + 0.4, x1, lk.animTy0 + 0.4);
          if (lk.animSy1 - lk.animSy0 > 3 || lk.animTy1 - lk.animTy0 > 3) {
            strokeCurve(ctx, x0, lk.animSy1 - 0.4, x1, lk.animTy1 - 0.4);
          }
        }
      }

      // 5) Real data-driven traffic particles (sized by real tokens/bytes, colored by cache/phase/error)
      emitLiveInflightParticles(g, nowMs);
      if (typeof ctx.save === "function") ctx.save();
      if ("globalCompositeOperation" in ctx) ctx.globalCompositeOperation = "lighter";
      const surviving = [];
      for (let i = 0; i < state.activeParticles.length; i++) {
        const pt = state.activeParticles[i];
        if (pt.delayS > 0) {
          if (!state.reducedMotion) pt.delayS = Math.max(0, pt.delayS - dt);
          surviving.push(pt);
          continue;
        }
        if (!state.reducedMotion) {
          pt.t += dt * pt.speed;
          while (pt.t >= 1 && pt.hop + 1 < pt.maxHops) {
            pt.t -= 1;
            pt.hop += 1;
          }
        }
        if (pt.t >= 1) continue;
        const lk = g.linkMap.get(pt.linkIds[pt.hop]);
        if (!lk) continue;
        surviving.push(pt);

        const fa = state.focusAlpha.get(lk.id) ?? 0.72;
        if (hasFocus && fa < 0.22) continue;

        const x0 = lk.src.x + lk.src.w;
        const x1 = lk.dst.x;
        const sy = lk.animSy0 + (lk.animSy1 - lk.animSy0) * pt.lane;
        const ty = lk.animTy0 + (lk.animTy1 - lk.animTy0) * pt.lane;
        const [px, py] = cubicPt(x0, sy, x1, ty, pt.t);
        const edgeFade = Math.sin(Math.min(1, Math.max(0, pt.t)) * Math.PI);
        const alpha = Math.max(0.18, edgeFade) * (pt.isLive ? 0.96 : 0.88) * (hasFocus ? fa : 1);
        if (alpha <= 0.04) continue;

        const col = pt.color;
        const tailLen = Math.min(0.18, 0.055 + pt.radius * 0.022);
        const t0 = Math.max(0, pt.t - tailLen);
        const [tx, tyTail] = cubicPt(x0, sy, x1, ty, t0);

        const tGrad = typeof ctx.createLinearGradient === "function"
          ? ctx.createLinearGradient(tx, tyTail, px, py)
          : null;
        if (tGrad) {
          tGrad.addColorStop(0, rgba(col, 0));
          tGrad.addColorStop(1, rgba(col, alpha));
        }
        ctx.strokeStyle = tGrad || rgba(col, alpha);
        ctx.lineWidth = Math.max(1.2, pt.radius * 0.85);
        if ("lineCap" in ctx) ctx.lineCap = "round";
        ctx.beginPath();
        ctx.moveTo(tx, tyTail);
        ctx.lineTo(px, py);
        ctx.stroke();

        // Soft optical bloom halo proportional to real payload size
        if (typeof ctx.createRadialGradient === "function") {
          const hr = pt.radius * (pt.isLive ? 3.4 : 2.8);
          const hGrad = ctx.createRadialGradient(px, py, 0.4, px, py, hr);
          hGrad.addColorStop(0, rgba(col, alpha * 0.82));
          hGrad.addColorStop(1, rgba(col, 0));
          ctx.fillStyle = hGrad;
          ctx.beginPath();
          ctx.arc(px, py, hr, 0, Math.PI * 2);
          ctx.fill();
        }

        // Crisp glowing core sized by real token count
        ctx.fillStyle = rgba("#ffffff", alpha * 0.95);
        ctx.beginPath();
        ctx.arc(px, py, pt.radius * 0.58, 0, Math.PI * 2);
        ctx.fill();
      }
      state.activeParticles = surviving;
      if (typeof ctx.restore === "function") ctx.restore();

      // 5) Glowing LED node pillars
      const focused = activeFocus();
      for (const n of g.nodes) {
        const na = state.focusAlpha.get(n.id) ?? 1;
        const isHovered = focused && focused.type === "node" && focused.id === n.id;
        const isLive = n.live > 0;
        if (typeof ctx.save === "function") ctx.save();
        if ("globalAlpha" in ctx) ctx.globalAlpha = Math.max(0.18, na);
        if ((isHovered || isLive || na > 0.85) && "shadowBlur" in ctx) {
          ctx.shadowColor = isLive ? (n.liveDecode > 0 ? FLOW_COLOR_DECODE : FLOW_COLOR_PREFILL) : n.color;
          ctx.shadowBlur = isHovered ? 16 : isLive ? (9 + 5 * pulsePhase) : 6;
        }
        const pGrad = typeof ctx.createLinearGradient === "function"
          ? ctx.createLinearGradient(n.x, n.animY, n.x, n.animY + n.animH)
          : null;
        if (pGrad) {
          pGrad.addColorStop(0, n.color);
          pGrad.addColorStop(1, rgba(n.color, 0.72));
        }
        roundRectPath(ctx, n.x, n.animY, n.w, n.animH, 3.5);
        ctx.fillStyle = pGrad || n.color;
        ctx.fill();

        // Crisp specular top highlight + hovered rim
        if (n.animH >= 6) {
          ctx.fillStyle = "rgba(255, 255, 255, 0.28)";
          ctx.fillRect(n.x + 1.5, n.animY + 1, Math.max(1, n.w - 3), 1.5);
        }
        if (isHovered) {
          ctx.strokeStyle = "#ffffff";
          ctx.lineWidth = 1.25;
          roundRectPath(ctx, n.x - 0.5, n.animY - 0.5, n.w + 1, n.animH + 1, 4);
          ctx.stroke();
        }
        if (isLive) {
          const liveCol = n.liveDecode > 0 ? FLOW_COLOR_DECODE : FLOW_COLOR_PREFILL;
          ctx.fillStyle = "#ffffff";
          ctx.beginPath();
          ctx.arc(n.x + n.w * 0.5, n.animY + n.animH * 0.5, Math.min(2.6, Math.max(1.5, n.animH * 0.22)), 0, Math.PI * 2);
          ctx.fill();
          ctx.strokeStyle = liveCol;
          ctx.lineWidth = 1.5;
          ctx.stroke();
        }
        if (typeof ctx.restore === "function") ctx.restore();
      }

      // 6) Crisp labels with strict non-overlapping column spans & frosted dark backdrop
      for (let c = 0; c < 4; c++) {
        const rightAligned = c === 3;
        const spanW = c === 0
          ? (g.colX[1] - g.colX[0] - g.pillarW)
          : c === 1
            ? (g.colX[2] - g.colX[1] - g.pillarW)
            : (g.colX[3] - g.colX[2] - g.pillarW);
        // Col 2 (left of gap) and Col 3 (right of gap) share the final span — cap each <=44% so they never collide.
        const maxLabelW = (c === 2 || c === 3)
          ? Math.max(66, spanW * 0.44 - 12)
          : Math.max(72, spanW * 0.72 - 14);
        const maxChars = Math.max(9, Math.floor(maxLabelW / 7.0));
        let lastLabelBottom = g.topPad - 4;

        for (const n of g.cols[c]) {
          const na = state.focusAlpha.get(n.id) ?? 1;
          const cy = n.animY + n.animH * 0.5;
          const showSub = n.animH >= 28;
          const neededH = showSub ? 25 : 14;
          const topY = cy - neededH * 0.5;
          if (topY < lastLabelBottom && !n.live && (!focused || focused.id !== n.id)) {
            if (n.animH < 10) continue;
          }
          const drawY = Math.min(h - neededH * 0.5 - 12, Math.max(lastLabelBottom + neededH * 0.5, cy));
          if (drawY - neededH * 0.5 < g.topPad - 4) continue;
          lastLabelBottom = drawY + neededH * 0.5 + 3;

          const lx = rightAligned ? (n.x - 10) : (n.x + n.w + 10);
          const text = c === 3 ? formatFlowModelLabel(n.raw, maxChars) : clipFlowText(n.label, maxChars);
          const compactSub = maxLabelW < 165;
          const valText = state.metric === "tokens"
            ? fmtTokCompact(n.tokens) + (compactSub ? "" : " tok")
            : (compactSub ? fmtTokCompact(n.requests) : fmtInt(n.requests) + " req");
          const pctText = Math.round((n.weight / g.totalWeight) * 100) + "%";
          const liveSuffix = n.live > 0 ? (compactSub ? " · " + n.live + "●" : " · " + n.live + " live") : "";
          const maxSubChars = Math.max(10, Math.floor(maxLabelW / 6.1));
          const subText = clipFlowText(valText + " · " + pctText + liveSuffix, maxSubChars);

          if (typeof ctx.save === "function") ctx.save();
          if ("globalAlpha" in ctx) ctx.globalAlpha = Math.max(0.24, na);
          ctx.textAlign = rightAligned ? "right" : "left";
          ctx.textBaseline = "middle";
          ctx.font = "500 11.5px " + FONT_MONO;
          const mainY = showSub ? drawY - 6 : drawY;

          // Subtle dark frosted backdrop pill sized tightly to actual rendered text
          if (typeof ctx.measureText === "function") {
            const mw = ctx.measureText(text).width;
            ctx.font = "500 10px " + FONT_MONO;
            const sw = showSub ? ctx.measureText(subText).width : 0;
            const bw = Math.min(maxLabelW + 12, Math.max(mw, sw) + 12);
            const bh = showSub ? 28 : 16;
            const bx = rightAligned ? (lx - bw + 6) : (lx - 6);
            const by = drawY - bh * 0.5;
            roundRectPath(ctx, bx, by, bw, bh, 4);
            ctx.fillStyle = "rgba(7, 9, 8, 0.72)";
            ctx.fill();
          }

          ctx.font = "500 11.5px " + FONT_MONO;
          ctx.fillStyle = n.isOther ? "#929c96" : (n.serverKind === "unrouted" ? "#ff9e92" : "#f3f6f4");
          ctx.fillText(text, lx, mainY);

          if (showSub) {
            ctx.font = "500 10px " + FONT_MONO;
            ctx.fillStyle = n.live > 0 ? FLOW_COLOR_DECODE : "#8f9d96";
            ctx.fillText(subText, lx, drawY + 7);
          }
          if (typeof ctx.restore === "function") ctx.restore();
        }
      }

      // 7) Subtle particle key along top-center header strip (compact, zero overlap with columns)
      if (w >= 640) {
        ctx.font = "500 9.5px " + FONT_MONO;
        ctx.textBaseline = "middle";
        ctx.textAlign = "left";
        const items = [
          [FLOW_COLOR_CACHED, "cached"],
          [FLOW_COLOR_DECODE, "decode"],
          [FLOW_COLOR_PREFILL, "prefill"],
          [FLOW_COLOR_UNROUTED, "err"],
        ];
        let xCursor = g.colX[0] + 82;
        if (xCursor + 245 < g.colX[1] - 8) {
          for (const [col, lbl] of items) {
            ctx.fillStyle = col;
            ctx.beginPath();
            ctx.arc(xCursor, 17, 2.4, 0, Math.PI * 2);
            ctx.fill();
            ctx.fillStyle = "rgba(146, 156, 150, 0.78)";
            ctx.fillText(lbl, xCursor + 6, 17);
            const tw = typeof ctx.measureText === "function" ? ctx.measureText(lbl).width : lbl.length * 6;
            xCursor += tw + 18;
          }
        }
      }
    }

    function stopAnim() {
      if (state.rafId != null && typeof cancelAnimationFrame === "function") {
        cancelAnimationFrame(state.rafId);
      }
      state.rafId = null;
      state.lastFrameTs = 0;
    }

    let syncRafDetected = false;

    function tick(ts) {
      state.rafId = null;
      if (!isVisible() || !state.layout) return;
      drawFrame(typeof ts === "number" ? ts : Date.now());
      if (!state.reducedMotion && !syncRafDetected && typeof requestAnimationFrame === "function") {
        let nested = true;
        state.rafId = requestAnimationFrame((nextTs) => {
          if (nested) {
            syncRafDetected = true;
            state.rafId = null;
            return;
          }
          tick(nextTs);
        });
        nested = false;
      }
    }

    function ensureAnim() {
      state.reducedMotion = isReducedMotion();
      if (!isVisible()) {
        stopAnim();
        return;
      }
      if (!state.layout) {
        drawFrame(Date.now());
        stopAnim();
        return;
      }
      if (state.reducedMotion || syncRafDetected || typeof requestAnimationFrame !== "function") {
        drawFrame(Date.now());
        return;
      }
      if (state.rafId == null) {
        let nested = true;
        state.rafId = requestAnimationFrame((ts) => {
          if (nested) {
            syncRafDetected = true;
            state.rafId = null;
            return;
          }
          tick(ts);
        });
        nested = false;
      }
    }

    function hitTest(mx, my) {
      const g = state.layout;
      if (!g) return null;
      // 1) Node pillars + label zones
      for (const n of g.nodes) {
        const padY = Math.max(4, (14 - n.animH) * 0.5);
        const y0 = n.animY - padY;
        const y1 = n.animY + n.animH + padY;
        const x0 = n.col === 3 ? (n.x - 140) : (n.x - 4);
        const x1 = n.col === 3 ? (n.x + n.w + 4) : (n.x + n.w + 118);
        if (mx >= x0 && mx <= x1 && my >= y0 && my <= y1) {
          return { type: "node", id: n.id, col: n.col, item: n };
        }
      }
      // 2) Curved ribbons
      let best = null;
      for (const lk of g.links) {
        const x0 = lk.src.x + lk.src.w;
        const x1 = lk.dst.x;
        if (mx < x0 || mx > x1) continue;
        const yTop = cubicYAtX(x0, lk.animSy0, x1, lk.animTy0, mx);
        const yBot = cubicYAtX(x0, lk.animSy1, x1, lk.animTy1, mx);
        const pad = Math.max(3, (8 - (yBot - yTop)) * 0.5);
        if (my >= yTop - pad && my <= yBot + pad) {
          if (!best || (yBot - yTop) < best.span) {
            best = { type: "link", id: lk.id, col: lk.col, item: lk, span: yBot - yTop };
          }
        }
      }
      return best;
    }

    function renderTooltip() {
      const tip = $(cfg.tipId);
      const stage = $(cfg.stageId);
      if (!tip || !stage) return;
      if (!state.hover || !state.layout || !state.pointer) {
        tip.hidden = true;
        return;
      }
      const g = state.layout;
      const item = state.hover.item;
      const isNode = state.hover.type === "node";
      const title = isNode
        ? FLOW_COL_TITLES[item.col] + " · " + (item.col === 3 && item.raw ? item.raw : item.label)
        : item.src.label + " → " + (item.dst.col === 3 && item.dst.raw ? item.dst.raw : item.dst.label);
      const pct = g.totalWeight > 0 ? ((item.weight / g.totalWeight) * 100).toFixed(1) + "%" : "0%";
      const hitRate = item.prompt > 0 ? ((item.cached / item.prompt) * 100).toFixed(0) + "%" : "—";

      const grid = el("div", { className: "flow-tip-grid" },
        span("flow-tip-k", "Requests"),
        span("flow-tip-v", fmtInt(item.requests) + (item.errors > 0 ? " (" + fmtInt(item.errors) + " err)" : "")),
        span("flow-tip-k", "Share"),
        span("flow-tip-v", pct),
        span("flow-tip-k", "Tokens"),
        span("flow-tip-v", fmtTokCompact(item.tokens) + " (" + fmtTokCompact(item.prompt) + " in / " + fmtTokCompact(item.completion) + " out)"),
        span("flow-tip-k", "Cache hit"),
        span("flow-tip-v", hitRate),
      );
      const kids = [div("flow-tip-path", title), grid];
      if (item.live > 0) {
        const phaseTxt = item.liveDecode > 0 && item.livePrefill > 0
          ? item.liveDecode + " decoding · " + item.livePrefill + " prefilling"
          : item.liveDecode > 0 ? item.liveDecode + " decoding" : item.livePrefill + " prefilling";
        kids.push(div("flow-tip-live", "● LIVE · " + phaseTxt));
      }
      if (isNode && cfg.onNodeClick && canFilterNode(item)) {
        kids.push(div("flow-tip-hint", "Click to filter stats by this " + FLOW_COL_TITLES[item.col].toLowerCase()));
      } else if (isNode && !cfg.onNodeClick) {
        kids.push(div("flow-tip-hint", state.pinned && state.pinned.id === item.id ? "Pinned · click to release" : "Click to pin spotlight"));
      }
      tip.replaceChildren(...kids);
      tip.hidden = false;

      const sw = stage.clientWidth || g.width || 600;
      const sh = stage.clientHeight || g.height || 280;
      const tw = Math.min(310, Math.max(210, sw * 0.42));
      const th = item.live > 0 ? 148 : 122;
      let left = state.pointer.x + 16;
      if (left + tw > sw - 8) left = Math.max(8, state.pointer.x - tw - 16);
      let top = state.pointer.y - 16;
      if (top + th > sh - 8) top = Math.max(8, sh - th - 8);
      if (top < 8) top = 8;
      if (tip.style) {
        tip.style.left = Math.round(left) + "px";
        tip.style.top = Math.round(top) + "px";
      }
    }

    function canFilterNode(node) {
      if (!node || node.isOther) return false;
      if (node.col === 0 && node.apiKeyId) return true;
      if (node.col === 1 && node.routeKind === "swarm") return true;
      if (node.col === 3 && node.rawModel) return true;
      return false;
    }

    function updateHeaderMeta() {
      const sub = $(cfg.subId);
      const livePill = $(cfg.liveId);
      const g = state.layout;
      if (sub) {
        if (!g) {
          sub.textContent = cfg.windowLabel ? cfg.windowLabel() : "";
        } else {
          const prefix = cfg.windowLabel ? cfg.windowLabel() + " · " : "";
          sub.textContent = prefix + fmtInt(g.totalReq) + " req · " + fmtTokCompact(g.totalTok) + " tok";
        }
      }
      if (livePill) {
        const liveCount = g ? g.totalLive : state.livePaths.length;
        livePill.hidden = liveCount <= 0;
        if (liveCount > 0) livePill.textContent = "● " + liveCount + " live";
      }
      const stage = $(cfg.stageId);
      if (stage) stage.classList.toggle("is-pinned", Boolean(state.pinned));
    }

    function rebuild() {
      const canvas = $(cfg.canvasId);
      if (!canvas) return;
      const w = canvas.clientWidth || 720;
      const h = canvas.clientHeight || cfg.defaultHeight || 280;
      state.width = w;
      state.height = h;
      state.layout = computeGraph(w, h);
      if (state.pinned && (!state.layout || !state.layout.nodeById.has(state.pinned.id))) {
        state.pinned = null;
      }
      updateHeaderMeta();
      drawFrame(Date.now());
      ensureAnim();
    }

    function bindEvents() {
      const canvas = $(cfg.canvasId);
      if (!canvas) return;
      on(canvas, "mousemove", (ev) => {
        if (!state.layout || typeof canvas.getBoundingClientRect !== "function") return;
        const rect = canvas.getBoundingClientRect();
        const mx = ev.clientX - rect.left;
        const my = ev.clientY - rect.top;
        state.pointer = { x: mx, y: my };
        const hit = hitTest(mx, my);
        state.hover = hit;
        const clickable = Boolean(hit && hit.type === "node" && (!cfg.onNodeClick || canFilterNode(hit.item)));
        canvas.classList.toggle("is-clickable", clickable);
        renderTooltip();
        if (state.reducedMotion || state.rafId == null) drawFrame(Date.now());
      });
      on(canvas, "mouseleave", () => {
        state.hover = null;
        state.pointer = null;
        canvas.classList.remove("is-clickable");
        renderTooltip();
        if (state.reducedMotion || state.rafId == null) drawFrame(Date.now());
      });
      on(canvas, "click", (ev) => {
        if (!state.layout) return;
        let hit = state.hover;
        if (!hit && typeof canvas.getBoundingClientRect === "function" && fin(ev.clientX) && fin(ev.clientY)) {
          const rect = canvas.getBoundingClientRect();
          hit = hitTest(ev.clientX - rect.left, ev.clientY - rect.top);
        }
        if (hit && hit.type === "node") {
          if (cfg.onNodeClick && canFilterNode(hit.item)) {
            cfg.onNodeClick(hit.item);
            return;
          }
          state.pinned = (state.pinned && state.pinned.id === hit.id) ? null : { type: "node", id: hit.id, col: hit.col };
        } else {
          state.pinned = null;
        }
        updateHeaderMeta();
        renderTooltip();
        if (state.reducedMotion || state.rafId == null) drawFrame(Date.now());
      });
    }

    return {
      bindEvents,
      setData(flowData, livePaths, recentTuples) {
        state.flowData = flowData || null;
        state.livePaths = Array.isArray(livePaths) ? livePaths : [];
        rebuild();
        if (Array.isArray(recentTuples) && recentTuples.length) {
          ingestRecentTraffic(recentTuples);
          drawFrame(Date.now());
          ensureAnim();
        }
      },
      setMetric(metric) {
        if (metric !== "requests" && metric !== "tokens") return;
        if (state.metric === metric) return;
        state.metric = metric;
        rebuild();
      },
      getMetric: () => state.metric,
      clearPin() {
        if (!state.pinned) return;
        state.pinned = null;
        updateHeaderMeta();
        drawFrame(Date.now());
      },
      resizeAndDraw: rebuild,
      syncAnim: ensureAnim,
      stopAnim,
    };
  }

  let overviewFlowView = null;
  let statsFlowView = null;

  function renderOverviewTrafficFlow() {
    if (!overviewFlowView) return;
    const flow = (lastOverviewFlow && lastOverviewFlow.traffic_flow)
      ? lastOverviewFlow.traffic_flow
      : buildFallbackFlowFromRequests(lastRequests);
    const live = collectLiveFlowPaths(lastRequests, null);
    const recent = collectRecentFlowEvents(lastRequests, null);
    overviewFlowView.setData(flow, live, recent);
  }

  function renderStatsTrafficFlow(data) {
    if (!statsFlowView) return;
    const flow = (data && data.traffic_flow) ? data.traffic_flow : null;
    const live = collectLiveFlowPaths(lastRequests, statsFilter);
    const recent = collectRecentFlowEvents(lastRequests, statsFilter);
    statsFlowView.setData(flow, live, recent);
  }

  async function pollOverviewFlow(force) {
    if (activeTab !== "overview" || !isDashboardAllowed()) return;
    if (busy.overviewFlow && !force) return;
    busy.overviewFlow = true;
    const seq = ++overviewFlowSeq;
    try {
      const url = ROUTES.statsHistory + "?window=" + encodeURIComponent(overviewFlowWindow);
      const res = await fetchJson(url, { headers: authHeaders() });
      if (seq !== overviewFlowSeq) return;
      if (!res.ok) {
        if (activeTab === "overview") renderOverviewTrafficFlow();
        return;
      }
      const data = await res.json();
      if (seq !== overviewFlowSeq) return;
      lastOverviewFlow = data;
      if (activeTab === "overview") renderOverviewTrafficFlow();
    } catch (err) {
      if (seq === overviewFlowSeq && activeTab === "overview") renderOverviewTrafficFlow();
    } finally {
      if (seq === overviewFlowSeq) busy.overviewFlow = false;
    }
  }

  function setOverviewFlowWindow(win) {
    if (!["15m", "1h", "1d", "7d"].includes(win)) return;
    overviewFlowWindow = win;
    const grp = $("overview-flow-window");
    if (grp) {
      for (const b of grp.querySelectorAll(".seg-btn[data-flow-win]")) {
        b.classList.toggle("is-active", b.dataset.flowWin === win);
      }
    }
    pollOverviewFlow(true);
  }

  function setFlowMetricToggle(groupId, metric, view, onAssign) {
    if (metric !== "requests" && metric !== "tokens") return;
    onAssign(metric);
    const grp = $(groupId);
    if (grp) {
      for (const b of grp.querySelectorAll(".seg-btn[data-flow-metric]")) {
        b.classList.toggle("is-active", b.dataset.flowMetric === metric);
      }
    }
    if (view) view.setMetric(metric);
  }

  // ---- follow conversation ----

  const rerenderOverviewRequests = () => {
    if (lastRequests) renderOverviewRequests(lastRequests);
  };

  function renderFollowPill() {
    const pill = $("overview-follow-pill");
    if (!pill) return;
    pill.hidden = !followedConv;
    if (!followedConv) {
      pill.replaceChildren();
      return;
    }
    const close = button({ className: "follow-pill-x", title: "Stop following conversation" }, (ev) => {
      ev.stopPropagation();
      followedConv = null;
      renderFollowPill();
      rerenderOverviewRequests();
    }, "×");
    const status = followedConv.activeId ? "Following" : "Following · waiting";
    pill.replaceChildren(sessionChip(followedConv.key), span(null, status), close);
  }

  function buildFollowControl(convKey, reqId, isLive) {
    if (!convKey) return null;
    const checked = Boolean(followedConv && followedConv.key === convKey);
    const cb = el("input", { type: "checkbox", className: "follow-cb" });
    cb.checked = checked;
    on(cb, "change", () => {
      if (cb.checked) {
        followedConv = {
          key: convKey,
          activeId: isLive ? reqId : null,
          sourceTailKey: isLive ? null : "ov:" + reqId,
          completedIds: new Set(isLive ? [] : [reqId]),
        };
      } else if (followedConv && followedConv.key === convKey) {
        followedConv = null;
      }
      renderFollowPill();
      rerenderOverviewRequests();
    });
    const title = "Close when this turn completes and auto-open the next continuation (" + String(convKey).slice(0, 8) + ")";
    return el("label", { className: "trace-meta-item follow-inline" + (checked ? " is-checked" : ""), title },
      cb, span(null, "Follow"));
  }

  function setTailOpen(wrap, key, open) {
    if (open) openTails.set(key, true);
    else openTails.delete(key);
    if (!wrap || typeof wrap.querySelectorAll !== "function") return;
    for (const d of wrap.querySelectorAll("details[data-tail]")) {
      if (d.dataset && d.dataset.tail === key) d.open = open;
    }
  }

  // Closes the followed turn once it finishes, then opens the earliest continuation of the same conversation.
  function syncFollowedConversation(activeLive, wrap) {
    const f = followedConv;
    if (!f) {
      renderFollowPill();
      return;
    }
    const idOf = (it) => String(it.fullId || it.id || "");
    if (f.activeId && !activeLive.some((it) => idOf(it) === f.activeId)) {
      f.completedIds.add(f.activeId);
      setTailOpen(wrap, "ov:" + f.activeId, false);
      f.activeId = null;
    }
    if (!f.activeId) {
      const [next] = activeLive
        .filter((it) => it.key && it.key === f.key && idOf(it) && !f.completedIds.has(idOf(it)))
        .sort((a, b) => ((a.tsStart || 0) - (b.tsStart || 0)) || String(a.fullId || "").localeCompare(String(b.fullId || "")));
      if (next) {
        if (f.sourceTailKey) setTailOpen(wrap, f.sourceTailKey, false);
        f.sourceTailKey = null;
        f.activeId = idOf(next);
        setTailOpen(wrap, "ov:" + f.activeId, true);
      }
    }
    renderFollowPill();
  }

  // ---- overview request stream ----

  function formedFollowerSet(cl) {
    const out = new Set();
    const formed = cl && cl.switcher && Array.isArray(cl.switcher.formed) ? cl.switcher.formed : [];
    for (const fg of formed) {
      if (!fg || !Array.isArray(fg.members)) continue;
      for (const m of fg.members) if (m && m !== fg.leader) out.add(String(m));
    }
    return out;
  }

  // Backend queues plus router hold waiters; "+" marks partial telemetry and "—" none at all.
  function queuePill() {
    const statsLive = Boolean(statsPollOk && lastStats && typeof lastStats === "object");
    const groups = (statsLive && lastStats.groups) || {};
    const cl = statsLive ? lastStats.cluster : null;
    const layout = (cl && typeof cl.layout === "object" && cl.layout) || {};
    const followers = formedFollowerSet(cl);
    const backends = (backendsPollOk && lastBackends && lastBackends.backends) || {};
    let queued = 0;
    let known = 0;
    let missing = 0;
    const hot = [];
    for (const name of nodeNamesOf(groups, backends)) {
      const g = groups[name] || {};
      const b = backends[name];
      const w = b && b.ok === true && b.latest ? finOr(b.latest.waiting, null) : null;
      if (w != null) {
        known += 1;
        if (w > 0) {
          queued += w;
          hot.push(name + ":" + w);
        }
      } else if (!(obj(layout[name]).borrowed || g.borrowed || g.state === "borrowed" || followers.has(name))) {
        missing += 1;
      }
    }
    const adm = cl && typeof cl.admission === "object" ? cl.admission : null;
    const sw = cl && typeof cl.switcher === "object" ? cl.switcher : null;
    const grouped = Boolean(sw && sw.enabled && sw.groups && Object.keys(sw.groups).length > 0);
    const admWaiters = adm ? finOr(adm.waiters, null) : null;
    const swWaiters = grouped ? [sw.member_waiters, sw.prompt_waiters].filter(fin) : [];
    const hold = (admWaiters || 0) + swWaiters.reduce((a, b) => a + b, 0);
    const holdKnown = admWaiters != null || swWaiters.length > 0;
    const admDisabled = Boolean(statsLive && !(cl && cl.enabled));
    const admComplete = admDisabled || (admWaiters != null && (!grouped || swWaiters.length === 2));
    if (holdKnown && hold > 0) hot.push("hold:" + hold);
    const anyKnown = known > 0 || holdKnown;
    const allKnown = statsLive && missing === 0 && admComplete && (anyKnown || admDisabled);
    const total = anyKnown ? queued + hold : (allKnown ? 0 : null);
    if (total > 0) {
      return badge(total >= 3 ? "st-err" : "st-warn",
        total + (allKnown ? " queued" : "+ queued") + (hot.length ? " (" + hot.join(" ") + ")" : ""),
        "Queued: " + hot.join(" · ") + (allKnown ? "" : " (partial telemetry)"));
    }
    if (allKnown && total === 0) return null;
    return badge("st-warn", "queue —", "Queue telemetry unavailable or partial");
  }

  function renderRequestPills(inflight) {
    const pills = $("overview-req-pills");
    if (!pills) return;
    const routed = lastStats && lastStats.total ? lastStats.total.routed : null;
    pills.replaceChildren(...[
      inflight ? badge("st-ok", "● " + inflight + " streaming") : null,
      queuePill(),
      routed != null ? badge("is-quiet", fmtInt(routed) + " routed") : null,
    ].filter(Boolean));
  }

  function sectionHead(existing, key, left, right, extraCls, rightBtn) {
    const prev = existing.get(key);
    if (!prev) {
      const rightNode = rightBtn
        ? span("req-sec-right", span(null, right), rightBtn)
        : span("req-sec-sub", right);
      return div({ className: "req-sec-head " + extraCls, dataset: { rowKey: key } },
        span("req-sec-title", left), rightNode);
    }
    existing.delete(key);
    const [title, wrap] = prev.children || [];
    if (title && title.textContent !== left) title.textContent = left;
    if (wrap && rightBtn) {
      const hasBtn = typeof wrap.querySelector === "function" ? wrap.querySelector(".req-stop-all-btn") : null;
      const label = wrap.children && wrap.children[0];
      if (!hasBtn || !label) wrap.replaceChildren(span(null, right), rightBtn);
      else if (label.textContent !== right) label.textContent = right;
    } else if (wrap && wrap.textContent !== right) {
      wrap.textContent = right;
    }
    return prev;
  }

  // Disables itself while the cancel request is in flight.
  function stopButton(attrs, label, busyLabel, body) {
    const btn = button(attrs, async (ev) => {
      ev.preventDefault();
      ev.stopPropagation();
      if (btn.disabled) return;
      btn.disabled = true;
      if (busyLabel) btn.textContent = busyLabel;
      try {
        await cancelRequests(body);
      } finally {
        btn.disabled = false;
        if (busyLabel) btn.textContent = label;
      }
    }, label);
    return btn;
  }

  function traceDetails(tailKey, summary, metaGrid, tail) {
    const det = el("details", { className: "trace-details", dataset: { tail: tailKey }, open: openTails.has(tailKey) },
      el("summary", null, summary), metaGrid, tail ? el("pre", null, String(tail)) : null);
    on(det, "toggle", () => {
      if (det.open) openTails.set(tailKey, true);
      else openTails.delete(tailKey);
    });
    return det;
  }

  const tokenArrow = (item, fmt) =>
    (item.contextApprox ? "~" : "") + fmt(item.contextTokens);

  const reusedPct = (item) => (item.reusedTokens != null && item.contextTokens > 0
    ? Math.round((item.reusedTokens / item.contextTokens) * 100)
    : null);

  function liveMetaItems(item, modelFull, conv) {
    const hit = reusedPct(item);
    const done = prefillProgress(item);
    let tokens = null;
    if (item.contextTokens != null) {
      tokens = tokenArrow(item, fmtInt) + (hit != null ? " (" + hit + "% reused)" : "") +
        (item.generatedTokens > 0 ? " → " + fmtInt(item.generatedTokens) : "");
    }
    return [
      ["Started", fmtTime(item.tsStart)],
      ["Node", item.node],
      ["Model", modelFull],
      ["Loaded", item.loadedModel !== modelFull ? item.loadedModel : null],
      ["Repo", conv.repo],
      ...(conv.lastPrompt
        ? [["Session", conv.convTitle], ["Prompt", conv.lastPrompt]]
        : [["Task", conv.convTitle]]),
      ["Turns", conv.turns],
      ["Client", item.client],
      ["Key", item.apiKeyName],
      ["Route", item.method + " " + String(item.path || "")],
      ["Prefill", done != null ? fmtInt(done) + " / " + fmtInt(item.prefillTotal) : null],
      ["Tokens", tokens],
      ["Input", item.contextTokens == null && item.bytesIn > 0 ? fmtBytes(item.bytesIn) : null],
    ].map(([k, v]) => metaItem("span", k, v)).filter(Boolean);
  }

  function liveCard(item, view) {
    const { modelFull, conv, tokens, speed, latency } = view;
    const hit = reusedPct(item);
    const loaded = item.loadedModel && item.loadedModel !== modelFull ? " · Loaded: " + item.loadedModel : "";
    const stop = item.fullId
      ? stopButton({ className: "req-stop-btn", title: "Force-close request", "aria-label": "Force-close request" },
        "×", null, { id: String(item.fullId) })
      : null;
    return div("live-card",
      div("live-card-top",
        div("live-card-id",
          span("trace-node", item.node || "…"),
          span({
            className: "trace-model" + (modelFull ? "" : " is-empty"),
            title: modelFull ? "Model: " + modelFull + loaded : "",
          }, fmtModelShort(modelFull) || "—"),
          sessionChip(item.key),
          span({ className: "live-client", title: item.client }, item.client),
          buildConvSummaryNode(conv, "live-conv")),
        div("live-card-stats",
          buildStepPillNode(item, "trace-step"),
          span("trace-speed live-speed" + (item.speedTps != null ? "" : " is-empty"), speed),
          span("live-elapsed", latency),
          stop)),
      div("live-card-bot",
        buildActiveContextBar(item, "trace-bar is-live-bar", "tb-"),
        span("trace-toks", tokens),
        hit != null ? span("live-cache-pct", hit + "% hit") : null));
  }

  // Reuses the previous row when nothing visible changed, else patches it in place to keep scroll and open state.
  function liveRow(item, existing) {
    const stableId = String(item.fullId || [item.tsStart || 0, item.node || "", String(item.path || "")].join("|"));
    const rowKey = "live:" + stableId;
    // Shares "ov:<id>" with completed rows so an open preview stays open when the request finishes.
    const tailKey = "ov:" + stableId;
    const modelFull = item.requestedModel || item.displayModel || "";
    let tokens = item.bytesIn > 0 ? fmtBytes(item.bytesIn) : "—";
    if (item.contextTokens != null) {
      tokens = tokenArrow(item, fmtTokCompact) +
        (item.generatedTokens > 0 ? " → " + fmtTokCompact(item.generatedTokens) : "");
    }
    const view = {
      modelFull, tokens,
      conv: resolveConvLabel(item.key, item),
      speed: item.speedTps != null ? fmtRateCompact(item.speedTps) + " t/s" : "—",
      latency: item.elapsedS != null ? fmtElapsedActive(item.elapsedS) : "—",
    };
    const sig = [
      item.node, modelFull, item.loadedModel, fmtStepBoxLabel(item), tokens, reusedPct(item), view.speed, view.latency,
      item.reusedTokens, item.generatedTokens || 0, item.promptTail, item.apiKeyName,
      view.conv.swarm, view.conv.member, view.conv.repo, view.conv.convTitle, view.conv.lastPrompt, view.conv.turns,
      followedConv && item.key && followedConv.key === item.key ? 1 : 0,
      openTails.has(tailKey) ? "o" : "c",
    ].join("|");

    const prev = existing.get(rowKey);
    existing.delete(rowKey);
    if (prev && prev.dataset && prev.dataset.rowSig === sig) return prev;
    const meta = () => [...liveMetaItems(item, modelFull, view.conv), buildFollowControl(item.key, stableId, true)]
      .filter(Boolean);
    const card = liveCard(item, view);
    const det = prev && prev.querySelector("details.trace-details");
    if (det) {
      prev.dataset.rowSig = sig;
      patchLiveDetails(det, tailKey, card, meta(), item.promptTail);
      return prev;
    }
    return div({ className: "trace-row is-live", dataset: { rowKey, rowSig: sig } },
      traceDetails(tailKey, card, div("trace-meta-grid", meta()), item.promptTail));
  }

  function patchLiveDetails(det, tailKey, card, meta, promptTail) {
    det.open = openTails.has(tailKey);
    const summary = det.querySelector("summary");
    if (summary) summary.replaceChildren(card);
    const grid = det.querySelector(".trace-meta-grid");
    if (grid) grid.replaceChildren(...meta);
    const pre = det.querySelector("pre");
    const tail = promptTail ? String(promptTail) : "";
    if (tail && !pre) det.appendChild(el("pre", null, tail));
    else if (tail && pre.textContent !== tail) pre.textContent = tail;
    else if (!tail && pre && typeof det.removeChild === "function") det.removeChild(pre);
  }

  const recentId = (r) => String(r.id || [r.ts_start || 0, r.group || "", String(r.path || "")].join("|"));

  const ROW_SIG_KEYS = [
    "ts_start", "ts_end", "group", "model", "status", "error", "prompt_tokens", "cached_tokens", "completion_tokens",
    "bytes_in", "bytes_out", "ttfb_ms", "ttft_ms", "dur_ms", "total_ms", "held_ms", "mode", "N", "fetch", "reason",
    "moved_from", "prompt_tail", "api_key_name",
  ];

  // [className, title, text] for the speed column: decode, else prefill, else total time on failures.
  function recentSpeed(sp, failed) {
    if (sp.decodeTps != null) {
      const prefill = sp.prefillTps != null ? " · Prefill " + fmtRate(sp.prefillTps, "t/s") : "";
      return ["trace-speed is-dec", "Decode " + fmtRate(sp.decodeTps, "t/s") + prefill, fmtRateCompact(sp.decodeTps) + " t/s"];
    }
    if (sp.prefillTps != null) {
      return ["trace-speed is-pre", "Prefill " + fmtRate(sp.prefillTps, "t/s"), fmtRateCompact(sp.prefillTps) + " p/s"];
    }
    if (!failed || sp.totalMs == null) return ["trace-speed", "", ""];
    const held = sp.heldMs > 0 ? " · Held " + fmtMs(sp.heldMs) : "";
    return ["trace-speed", "Total " + fmtMs(sp.totalMs) + held, fmtMs(sp.totalMs)];
  }

  function recentBar(sp) {
    const prompt = sp.prompt != null ? sp.prompt : 0;
    const comp = sp.comp != null ? sp.comp : 0;
    const total = Math.max(1, prompt + comp);
    const out = sp.comp != null ? sp.comp : "?";
    const title = sp.cachedKnown
      ? "reused " + sp.cached + " · new " + sp.uncached + " · out " + out
      : "prompt " + (sp.prompt != null ? sp.prompt : "?") + " · out " + out;
    const parts = [
      ["tb-hit", sp.cachedKnown ? sp.cached : 0],
      ["tb-pre", sp.cachedKnown ? sp.uncached : 0],
      ["tb-prompt", sp.cachedKnown ? 0 : prompt],
      ["tb-dec", comp],
    ];
    return div({ className: "trace-bar", title },
      parts.map(([cls, n]) => ((n / total) * 100 > 0.5 ? widthSeg(cls, (n / total) * 100, 1) : null)));
  }

  // [text, title] for the token column, falling back to byte sizes when no token counts exist.
  function recentTokens(r, sp) {
    const hasBytes = (r.bytes_in || 0) > 0 || (r.bytes_out || 0) > 0;
    const sizes = fmtBytes(r.bytes_in || 0) + " in / " + fmtBytes(r.bytes_out || 0) + " out";
    if (sp.prompt == null && sp.comp == null) {
      return hasBytes ? [fmtBytes(r.bytes_in || r.bytes_out || 0), sizes] : ["—", ""];
    }
    const label = (v) => (v != null ? fmtTokCompact(v) : "?");
    const title = "prompt " + (sp.prompt != null ? sp.prompt : "?") +
      (sp.cachedKnown ? " (reused " + sp.cached + ")" : "") +
      " → out " + (sp.comp != null ? sp.comp : "?") + (hasBytes ? " · " + sizes : "");
    return [label(sp.prompt) + " → " + label(sp.comp), title];
  }

  function recentLine(r, conv, sp) {
    const path = String(r.path || "");
    const client = r.ua || r.client || "client";
    const ts = r.ts_end || r.ts_start;
    const model = r.model ? String(r.model) : "";
    const badges = [];
    if (r.moved_from) badges.push(badge("st-rdma", r.moved_from + "→" + (r.group || "?")));
    if (r.error || r.status >= 400) badges.push(badge("st-err", r.status != null ? String(r.status) : "err"));
    const [tokens, tokensTitle] = recentTokens(r, sp);
    const [speedCls, speedTitle, speed] = recentSpeed(sp, badges.length > 0);
    const latencyTitle = [
      sp.totalMs != null ? "Total " + fmtMs(sp.totalMs) : null,
      sp.heldMs > 0 ? "Held " + fmtMs(sp.heldMs) : null,
      sp.ttftMs != null ? "TTFT " + fmtMs(sp.ttftMs) : (sp.ttfbMs != null ? "TTFB " + fmtMs(sp.ttfbMs) : null),
    ].filter(Boolean).join(" · ");
    return div("trace-line",
      span({ className: "trace-time", title: fmtTime(ts) + " · " + client }, fmtClock(ts)),
      span("trace-node", r.group || "—"),
      span({
        className: "trace-model" + (model ? "" : " is-empty"),
        title: [model ? "Model: " + model : null, "Client: " + client, (r.method || "POST") + " " + path]
          .filter(Boolean).join(" · "),
      }, fmtModelShort(model) || "—"),
      span({ className: "trace-client", title: client }, client),
      buildConvSummaryNode(conv, "trace-conv"),
      sessionChip(r.key),
      recentBar(sp),
      span({ className: "trace-toks", title: tokensTitle }, tokens),
      span({ className: speedCls, title: speedTitle }, speed),
      badges.length
        ? span("trace-badges", badges)
        : span({ className: "trace-lat", title: latencyTitle }, fmtMs(sp.totalMs != null ? sp.totalMs : sp.ttfbMs)));
  }

  function recentRow(r, existing) {
    const id = recentId(r);
    const rowKey = "rec:" + id;
    const tailKey = "ov:" + id;
    const conv = resolveConvLabel(r.key, r);
    const sig = ROW_SIG_KEYS.map((k) => r[k]).concat(
      conv.swarm, conv.member, conv.repo, conv.convTitle, conv.lastPrompt, conv.turns,
      followedConv && r.key && followedConv.key === r.key ? 1 : 0,
      openTails.has(tailKey) ? "o" : "c",
    ).join("|");
    const prev = existing.get(rowKey);
    if (prev && prev.dataset && prev.dataset.rowSig === sig) {
      existing.delete(rowKey);
      return prev;
    }
    const sp = computeRequestSpeeds(r);
    const line = recentLine(r, conv, sp);
    const meta = buildTraceMetaGrid(r, sp);
    const follow = buildFollowControl(r.key, id, false);
    if (follow) meta.appendChild(follow);
    return div({ className: "trace-row is-compact", dataset: { rowKey, rowSig: sig } },
      traceDetails(tailKey, line, meta, r.prompt_tail));
  }

  // One recent direct-bypass row per backend, surfaced while the list is short.
  function directRow(backend, dr) {
    const prompt = dr.prompt_tokens || 0;
    const hit = prompt > 0 ? (Math.min(dr.cached_tokens || 0, prompt) / prompt) * 100 : 0;
    const ts = dr.ts_end || dr.ts_start;
    const model = dr.model ? String(dr.model) : "";
    const who = dr.client || dr.peer || "direct";
    return div("trace-row is-compact", div("trace-line",
      span({ className: "trace-time", title: fmtTime(ts) }, fmtClock(ts)),
      span({ className: "trace-node", style: "color:var(--led-prefill)" }, backend),
      span({
        className: "trace-model" + (model ? "" : " is-empty"),
        title: [model ? "Model: " + model : null, who].filter(Boolean).join(" · "),
      }, fmtModelShort(model) || "—"),
      span("trace-client", who),
      span("trace-conv"),
      span("sess-chip"),
      div("trace-bar",
        hit > 0 ? widthSeg("tb-hit", hit, 1) : null,
        widthSeg("tb-pre", Math.max(0, 100 - hit), 1)),
      span("trace-toks", fmtTokCompact(prompt)),
      span("trace-speed", ""),
      span("trace-badges", badge("st-warn", "Direct"))));
  }

  // Indexes rendered rows by stable key and records which previews are open before updating.
  function indexStreamRows(wrap) {
    const byKey = new Map();
    for (const row of Array.from(wrap.children || []).filter(Boolean)) {
      if (row.dataset && row.dataset.rowKey) byKey.set(row.dataset.rowKey, row);
      const det = typeof row.querySelector === "function" ? row.querySelector("details[data-tail]") : null;
      if (!det || !det.dataset || !det.dataset.tail) continue;
      if (det.open) {
        const pre = det.querySelector("pre");
        openTails.set(det.dataset.tail, pre ? pre.scrollTop : true);
      } else openTails.delete(det.dataset.tail);
    }
    return byKey;
  }

  function renderOverviewRequests(d) {
    const wrap = $("overview-req-stream");
    if (!wrap) return;
    const inflight = d.inflight || [];
    const recentRaw = d.recent || [];
    const recent = requestsKeyFilter && d.api_key_id !== requestsKeyFilter
      ? recentRaw.filter((r) => rowMatchesKeyFilter(r, requestsKeyFilter))
      : recentRaw;
    renderRequestsKeyPill();
    renderRequestPills(inflight.length);
    const existing = indexStreamRows(wrap);
    const active = activeRequests().filter((item) => !item.isDirect);
    for (const item of active) recordConvLabel(item.key, item);
    for (const r of recent) recordConvLabel(r.key, r);
    syncFollowedConversation(active, wrap);
    const maxRecent = Math.max(12, 18 - active.length * 2);
    // An open preview stays visible even when new traffic pushes it past the cap.
    const shown = recent.filter((r, i) => i < maxRecent || openTails.has("ov:" + recentId(r)));
    const knownTails = new Set(recent.map((r) => "ov:" + recentId(r)));
    const rows = [];
    if (active.length) {
      const stopAll = stopButton({ className: "req-stop-all-btn", title: "Force-close all live requests" },
        "Stop all", "Stopping…", { all: true });
      rows.push(sectionHead(existing, "hdr:live", "LIVE · " + active.length, "", "is-live-head", stopAll));
    }
    for (const item of active) {
      knownTails.add("ov:" + String(item.fullId || [item.tsStart || 0, item.node || "", String(item.path || "")].join("|")));
      rows.push(liveRow(item, existing));
    }
    if (shown.length) {
      rows.push(sectionHead(existing, "hdr:recent", "RECENT", shown.length + " of " + recent.length, "is-recent-head"));
    }
    for (const r of shown) rows.push(recentRow(r, existing));
    for (const k of Array.from(openTails.keys())) {
      if (k.startsWith("ov:") && !knownTails.has(k)) openTails.delete(k);
    }
    let directCount = 0;
    if (!requestsKeyFilter) {
      for (const [backend, g] of Object.entries(d.direct || {})) {
        const list = g && g.available && Array.isArray(g.rows) ? g.rows : [];
        directCount += list.length;
        if (list.length && rows.length < 11) rows.push(directRow(backend, list[0]));
      }
    }
    if (!rows.length) rows.push(div("empty-state", "No requests yet"));
    reconcileListChildren(wrap, rows);
    setText("overview-req-count", (inflight.length ? inflight.length + " live · " : "") +
      shown.length + "/" + recent.length + " recent" + (directCount ? " · " + directCount + " direct" : ""));
  }

  function reconcileListChildren(container, nextNodes) {
    if (typeof container.insertBefore !== "function" || typeof container.removeChild !== "function") {
      container.replaceChildren(...nextNodes);
      return;
    }
    const desired = new Set(nextNodes);
    for (const child of Array.from(container.children)) {
      if (!desired.has(child)) container.removeChild(child);
    }
    nextNodes.forEach((want, i) => {
      const cur = container.children[i] || null;
      if (cur !== want) container.insertBefore(want, cur);
    });
  }

  // ---- backends tab ----

  const BACKEND_CHARTS = [
    {
      id: "speed", title: "Decode & Prefill (tok/s)", opts: { min: 0, defaultMax: 10, height: 88 },
      series: [["decode_tps", "#00e178"], ["prefill_tps", "#ffbe28"]],
      val: (l) => "dec " + fmtRate(l.decode_tps) + " · pre " + fmtRate(l.prefill_tps),
    },
    {
      id: "queue", title: "Running & Waiting", opts: { min: 0, defaultMax: 2, height: 88 },
      series: [["running", "#00e178"], ["waiting", "#ff6452"]],
      val: (l) => (l.running || 0) + " run · " + (l.waiting || 0) + " wait",
    },
    {
      id: "gpu", title: "GPU Utilization (%)", opts: { min: 0, max: 100, height: 88 },
      series: [["gpu_pct", "#00c8ff"]], val: (l) => fmtPctVal(l.gpu_pct),
    },
    {
      id: "mem", title: "Memory (GB)", opts: { min: 0, defaultMax: 16, height: 88 },
      series: [["memory_gb", "#c77dff"]], val: (l) => fmtRate(l.memory_gb, "GB"),
    },
  ];

  function drawBackendCharts(series, canvases) {
    const s = series || {};
    BACKEND_CHARTS.forEach((chart, i) => {
      drawLineChart(canvases[i], chart.series.map(([key, color]) => ({ data: s[key] || [], color })), chart.opts);
    });
  }

  function backendCard(name, b, now, canvases, intervalS) {
    const latest = b.latest || {};
    const w5 = b.window_5m || {};
    const fetchedAt = positive(b.fetched_at);
    const ageS = fetchedAt != null && fin(now) ? Math.max(0, now - fetchedAt) : null;
    const age = ageS != null ? fmtAge(ageS) + " ago" : "never";
    const staleAfter = Math.max(5, 3 * (positive(intervalS) || 1));
    const errNote = String(b.note || b.error || "").trim();
    let stateBadge = null;
    if (fetchedAt == null && !errNote) {
      stateBadge = badge("st-warn", "UNPOLLED", "No backend sample received yet");
    } else if (!b.ok) {
      stateBadge = badge("st-err", "DOWN", errNote || "Backend poll failed");
    } else if (!backendsPollOk) {
      stateBadge = badge("st-warn", "STALE", "Router /backends.json poll failed — showing last cached sample");
    } else if (ageS == null || ageS > staleAfter) {
      stateBadge = badge("st-warn", "STALE",
        ageS == null ? "Backend sample timestamp unavailable" : "Last sample " + Math.round(ageS) + "s old");
    }
    const hw = hardwareFacts(b, findDisplayNode(name, b.box || name));
    const specs = [
      hw.chip, hw.cpuCores && hw.gpuCores ? hw.cpuCores + "c/" + hw.gpuCores + "g" : null,
      hw.memTotal ? Math.round(hw.memTotal) + "GB" : null,
    ].filter(Boolean);
    const zero = (v) => (v != null ? v : 0);
    const title = name + (b.box ? " · " + b.box : "") + (specs.length ? " (" + specs.join(" · ") + ")" : "");
    const sub = (b.model ? b.model + " · " : "") + (b.at || "—") + " · fetched " + age + (b.note ? " · " + b.note : "");
    return el("section", "panel",
      div("panel-head",
        el("div", null, el("h2", "panel-title", title), div("panel-sub mono", sub)),
        stateBadge ? div("panel-pills", stateBadge) : null),
      div("panel-body",
        div("group-metrics",
          makeCell("Decode / Prefill", fmtRate(latest.decode_tps) + " / " + fmtRate(latest.prefill_tps), "tok/s live"),
          makeCell("Running / Waiting", zero(latest.running) + " / " + zero(latest.waiting),
            "prefilling " + zero(latest.prefilling)),
          makeCell("TTFT p50 / p90 (5m)", fmtMs(w5.ttft_p50_ms) + " / " + fmtMs(w5.ttft_p90_ms),
            (w5.requests || 0) + " req in 5m"),
          makeCell("Cache Hit Rate (5m)", fmtRatioPct(w5.cache_hit_rate),
            "GPU " + fmtPctVal(latest.gpu_pct) + " · Mem " + fmtRate(latest.memory_gb, "GB"))),
        div("charts-grid", BACKEND_CHARTS.map((chart, i) => div("chart-box",
          div("chart-head", span("chart-title", chart.title), span("chart-val", chart.val(latest))),
          canvases[i])))));
  }

  function sessionRow(name, b, sess) {
    const model = sess.model || b.model || "";
    const td = (text) => el("td", null, text);
    const count = (v) => td(v != null ? String(v) : "—");
    return el("tr", null, td(name), el("td", { className: "req-model", title: model }, model || "—"),
      td(sess.phase || "—"), count(sess.context_tokens), count(sess.cached_tokens), count(sess.generated_tokens),
      td(sess.client || "—"));
  }

  function renderBackends(d) {
    setText("backends-meta", "Sampler interval " + (d.interval_s != null ? d.interval_s + "s" : "—") +
      " · Updated " + fmtTime(d.now));
    const backends = d.backends || {};
    const cards = [];
    const sessionRows = [];
    for (const name of Object.keys(backends).sort()) {
      const b = backends[name] || {};
      const canvases = BACKEND_CHARTS.map((chart) => {
        const canvas = el("canvas", { className: "chart-canvas", height: "88" });
        canvas.dataset.backendChart = name + ":" + chart.id;
        return canvas;
      });
      cards.push(backendCard(name, b, d.now, canvases, d.interval_s));
      if (activeTab === "backends") scheduleDraw("backend:" + name, () => drawBackendCharts(b.series, canvases));
      for (const sess of b.sessions || []) sessionRows.push(sessionRow(name, b, sess));
    }
    const wrap = $("backends-cards");
    if (wrap) {
      setLoaded("backends-cards");
      if (!cards.length) cards.push(el("section", "panel", div("empty-state meta", "No backends reported")));
      releaseCanvases(wrap);
      wrap.replaceChildren(...cards);
    }
    setText("backends-sessions-meta", sessionRows.length + " active session" + (sessionRows.length === 1 ? "" : "s"));
    const table = $("backends-sessions-table");
    if (table) {
      buildTable(table, ["Backend", "Model", "Phase", "Context Tokens", "Cached Tokens", "Generated Tokens", "Client"],
        sessionRows, "No active sessions");
    }
  }

  // ---- requests tab: router and direct tables ----

  const rowId = (r) => r.id || (String(r.ts_start || "") + ":" + String(r.key || ""));

  function captureOpenTails() {
    for (const d of document.querySelectorAll("details[data-tail]")) {
      const pre = d.querySelector("pre");
      if (d.open) openTails.set(d.dataset.tail, pre ? pre.scrollTop : 0);
      else openTails.delete(d.dataset.tail);
    }
  }

  function restoreOpenTails() {
    for (const d of document.querySelectorAll("details[data-tail]")) {
      if (!openTails.has(d.dataset.tail)) continue;
      d.open = true;
      const pre = d.querySelector("pre");
      if (pre) pre.scrollTop = openTails.get(d.dataset.tail) || 0;
    }
  }

  function buildTailCell(promptTail, id) {
    if (!promptTail) return el("td", "tail", "—");
    const flat = String(promptTail).replace(/\s+/g, " ").trim();
    const preview = flat.length > 72 ? "…" + flat.slice(-72) : flat;
    return el("td", "tail", el("details", { dataset: { tail: id }, open: openTails.has(id) },
      el("summary", null, span("tail-preview", preview || "(prompt tail)")), el("pre", null, String(promptTail))));
  }

  function routerNotes(r) {
    return [
      r.moved_from && "moved from " + r.moved_from,
      r.fetch && r.fetch !== "none" && "fetch " + r.fetch,
      r.held_ms && "held " + fmtMs(r.held_ms),
      r.mode === "tp4" && "tp4",
      r.cut && "cut",
      r.refused && "refused",
      r.client_gone && "client left",
      r.reason,
    ].filter(Boolean).join(" · ");
  }

  const cell = (text, cls) => el("td", cls || null, text);

  function modelCell(model) {
    const m = model ? String(model) : "";
    return el("td", { className: "req-model" + (m ? "" : " is-empty"), title: m }, m || "—");
  }

  function routerRow(r, live, showKey) {
    const sp = live ? null : computeRequestSpeeds(r);
    const outcome = live
      ? ["◐ " + fmtDur(r.age_s), "—", "—", "—"]
      : [r.status == null ? "none" : String(r.status), fmtTok(r.prompt_tokens, r.cached_tokens, r.completion_tokens),
        fmtMs(r.ttfb_ms), fmtMs(sp.totalMs)];
    const bad = !live && Boolean(r.error || r.status == null || r.status >= 400);
    return el("tr", live ? "live" : bad ? "bad" : "",
      cell(fmtTime(r.ts_start)),
      cell(r.group || (live ? "routing" : "—")),
      modelCell(r.model),
      cell((r.method || "POST") + " " + (r.path || "")),
      cell(outcome[0], "st"),
      outcome.slice(1).map((text) => cell(text)),
      cell([r.client, r.ua].filter(Boolean).join(" ") || "—", "sans"),
      showKey ? el("td", null, r.api_key_name ? span({
        className: "req-key-tag",
        title: r.api_key_id ? "API key " + r.api_key_id : "API key",
      }, r.api_key_name) : "—") : null,
      cell(r.key || "—"),
      cell(live ? "" : routerNotes(r), "sans"),
      buildTailCell(r.prompt_tail, rowId(r)));
  }

  function directGroup(name, g) {
    const rows = g.rows || [];
    const summary = g.available
      ? rows.length + " direct · " + (g.via_router || 0) + " via router (last " + (g.total || 0) + " on server)"
      : (g.note || "unavailable");
    const group = div("direct-group", div("direct-head",
      el("span", null, name + " ", span("meta mono", g.at || "")), span("meta mono", summary)));
    if (!g.available) return group;
    const table = el("table", "data-table req-table");
    const trs = rows.map((r) => el("tr", r.outcome && r.outcome !== "success" ? "bad" : "",
      cell(fmtTime(r.ts_end)),
      modelCell(r.model),
      cell((r.path || "") + (r.stream ? " (stream)" : "")),
      cell(r.outcome || "—", "st"),
      cell(fmtTok(r.prompt_tokens, r.cached_tokens, r.generation_tokens)),
      cell(fmtMs(r.ttft_ms)),
      cell(fmtMs(r.dur_ms)),
      cell(r.client || "—", "sans"),
      cell(r.peer || "—"),
      buildTailCell(r.prompt_tail, "direct:" + name + ":" + String(r.id || r.ts_end || ""))));
    buildTable(table, ["Ended", "Model", "Request", "Outcome", "Tokens in → out", "TTFT", "Duration", "Client", "Peer",
      "Prompt tail"], trs, "No direct requests in server ring");
    group.appendChild(div("tbl-wrap", table));
    return group;
  }

  function renderRequests(d) {
    captureOpenTails();
    const inflightRaw = d.inflight || [];
    const recentRaw = d.recent || [];
    const stale = Boolean(requestsKeyFilter && d.api_key_id !== requestsKeyFilter);
    const inflight = stale ? inflightRaw.filter((r) => rowMatchesKeyFilter(r, requestsKeyFilter)) : inflightRaw;
    const recent = stale ? recentRaw.filter((r) => rowMatchesKeyFilter(r, requestsKeyFilter)) : recentRaw;
    renderRequestsKeyFilter(d.api_keys);
    renderRequestsKeyPill();
    const keyMeta = requestsKeyFilter ? " · key: " + lookupKeyName(requestsKeyFilter) : "";
    setText("req-router-meta", inflight.length + " in flight · newest " + recent.length + " finished" +
      keyMeta + (d.seeded ? " · " + d.seeded + " seeded from log" : ""));
    const table = $("req-router-table");
    if (table) {
      const showKey = !isClientView() && (inflight.some((r) => r.api_key_name) || recent.some((r) => r.api_key_name));
      const headers = ["Started", "Group", "Model", "Request", "Status", "Tokens in → out", "TTFB", "Duration",
        "Client"];
      if (showKey) headers.push("Key");
      headers.push("Session", "Notes", "Prompt tail");
      const rows = inflight.map((r) => routerRow(r, true, showKey))
        .concat(recent.map((r) => routerRow(r, false, showKey)));
      buildTable(table, headers, rows, "No requests yet");
    }
    const direct = $("req-direct-container");
    if (direct) {
      const blocks = Object.keys(d.direct || {}).sort().map((name) => directGroup(name, d.direct[name] || {}));
      direct.replaceChildren(...(blocks.length ? blocks : [div("meta", "No backends configured")]));
    }
    restoreOpenTails();
  }

  // ---- display tab ----

  function refreshGalleryFrames() {
    const gallery = $("display-gallery");
    if (!gallery || activeTab !== "display" || document.hidden) return;
    for (const tile of gallery.querySelectorAll(".gallery-tile")) {
      const img = tile.querySelector("img.pixel-frame");
      if (img && tile.dataset.layout) setAuthImageSrc(img, frameUrl(tile.dataset.layout));
    }
  }

  function refreshOverviewFrame() {
    const img = $("overview-pixo-img");
    if (!img || !lastDisplay || activeTab !== "overview" || document.hidden) return;
    setAuthImageSrc(img, frameUrl(lastDisplay.current || displayLayouts(lastDisplay)[0]));
  }

  // Frame pixels change while the state JSON does not, so every good poll advances the cache-buster.
  function advanceFrame() {
    frameTick = (frameTick + 1) % 64;
  }

  function renderDisplayGallery(state) {
    const gallery = $("display-gallery");
    if (!gallery) return;
    setLoaded("display-gallery");
    const layouts = displayLayouts(state);
    const pinned = state.layout || "auto";
    const current = state.current || layouts[0];
    const tiles = () => gallery.querySelectorAll(".gallery-tile");
    if ((gallery.dataset.layouts || "") !== layouts.join(",")) {
      for (const oldImg of gallery.querySelectorAll("img.pixel-frame")) revokeImgBlob(oldImg);
      gallery.dataset.layouts = layouts.join(",");
      gallery.replaceChildren(...layouts.map((name) => {
        const img = el("img", { className: "pixel-frame", alt: "Display layout " + name });
        setAuthImageSrc(img, frameUrl(name));
        return el("button", { type: "button", className: "gallery-tile", dataset: { layout: name } },
          div("gallery-head", span("gallery-name", name), div("gallery-badges")),
          img);
      }));
    } else {
      refreshGalleryFrames();
    }
    for (const tile of tiles()) {
      const isCur = tile.dataset.layout === current;
      const isPin = tile.dataset.layout === pinned;
      tile.classList.toggle("is-current", isCur);
      tile.classList.toggle("is-pinned", isPin);
      const badges = tile.querySelector(".gallery-badges");
      if (badges) {
        badges.replaceChildren(...[isPin ? badge("st-warn", "pinned") : null].filter(Boolean));
      }
    }
  }

  function renderMirrorControls(mirror) {
    const btn = $("display-mirror-btn");
    if (btn) {
      const enabled = Boolean(mirror.enabled);
      btn.textContent = enabled ? "Mirror: On" : "Mirror: Off";
      setPressed(btn, enabled);
      btn.dataset.enabled = enabled ? "1" : "0";
    }
    const failed = mirror.last_ok === false || Boolean(mirror.last_error);
    const meta = $("display-mirror-meta");
    if (meta) {
      meta.textContent = [
        "sent " + (mirror.sent != null ? mirror.sent : 0),
        mirror.last_sent_at != null ? "at " + fmtTime(mirror.last_sent_at) : null,
        failed ? (mirror.last_error ? "error: " + mirror.last_error : "last attempt failed") : null,
      ].filter(Boolean).join(" · ");
      meta.classList.toggle("is-err", failed);
    }
  }

  function displayNodeRow(n) {
    const state = String(n.state || "ABSENT").toUpperCase();
    const stateCell = state === "LIVE"
      ? span("node-state-quiet mono", state)
      : badge(state === "IDLE" || state === "STALE" ? "st-idle" : "st-absent", state);
    return el("tr", null, [
      n.name || "—", stateCell, n.source || "—", fmtAge(n.age), fmtPctVal(n.gpu), fmtPctVal(n.mem),
      fmtRate(n.dec), fmtRate(n.pre), n.temp != null ? Math.round(n.temp) + "C" : "—",
      n.watts != null ? Math.round(n.watts) + "W" : "—", fmtPctVal(n.cpu), n.tp != null ? String(n.tp) : "—",
    ].map((v) => el("td", null, v)));
  }

  function renderDisplayAvailability(available) {
    setHidden("display-disabled", available);
    setHidden("display-active", !available);
  }

  function renderDisplay(state) {
    const current = state.current || displayLayouts(state)[0];
    const pinned = state.layout || "auto";
    setPressed($("display-auto-btn"), pinned === "auto");
    const dim = state.dim_factor != null ? " · dim " + Math.round(state.dim_factor * 100) + "%" : "";
    const rotate = state.rotate_s != null ? " · rotate " + state.rotate_s + "s" : "";
    setText("display-layout-meta", "active: " + current + " · mode: " + pinned + rotate + dim);
    renderMirrorControls(state.mirror || {});
    renderDisplayGallery(state);
    const table = $("display-nodes-table");
    if (table) {
      buildTable(table, ["Node", "State", "Source", "Age", "GPU", "Mem", "Decode", "Prefill", "Temp", "Watts", "CPU", "TP"],
        displayNodes(state).map(displayNodeRow), "No display nodes configured");
    }
  }

  // ---- fetch, polling, actions ----

  async function fetchJson(url, options, timeoutMs) {
    const ctl = new AbortController();
    const timer = setTimeout(() => ctl.abort(), timeoutMs > 0 ? timeoutMs : FETCH_TIMEOUT_MS);
    try {
      return await fetch(url, Object.assign({ cache: "no-store", signal: ctl.signal }, options || {}));
    } finally {
      clearTimeout(timer);
    }
  }

  const postJson = (route, body, timeoutMs) => fetchJson(route, {
    method: "POST",
    headers: Object.assign({ "Content-Type": "application/json" }, authHeaders()),
    body: JSON.stringify(body),
  }, timeoutMs);

  const parseBody = async (res) => (typeof res.json === "function" ? res.json().catch(() => null) : null);

  async function errorDetail(res) {
    const parsed = await parseBody(res);
    return parsed && parsed.error ? String(parsed.error) : "HTTP " + res.status;
  }

  // One conditional GET with a busy guard. A 304 hands off to handlers.unchanged and parses nothing.
  async function pollRoute(name, url, headers, handlers) {
    if (busy[name]) return;
    busy[name] = true;
    const key = memKey;
    try {
      const etag = routeEtags.get(url);
      const res = await fetchJson(url, { headers: etag ? Object.assign({ "If-None-Match": etag }, headers) : headers });
      if (res.status === 304) {
        handlers.unchanged();
        return;
      }
      routeEtags.delete(url);
      if (handlers[res.status]) {
        handlers[res.status]();
        return;
      }
      if (!res.ok) throw new Error("HTTP " + res.status);
      const data = await res.json();
      const nextTag = res.headers && res.headers.get("ETag");
      handlers.data(data);
      if (nextTag && key === memKey) routeEtags.set(url, nextTag);
    } catch (err) {
      handlers.error(err);
    } finally {
      busy[name] = false;
    }
  }

  function statsFailed(message, level, action) {
    statsPollOk = false;
    setBanner("cache", null);
    setBanner("stats", message, level, action);
    dirty.add("stats");
  }

  const pollStats = () => pollRoute("stats", ROUTES.stats, authHeaders(), {
    401: () => statsFailed("Router API key required for /stats.json (401)", "warn", "key"),
    403: () => statsFailed("Dashboard access not enabled for /stats.json (403)", "warn"),
    error: (err) => statsFailed("Failed to poll /stats.json (" + err.message + ")"),
    unchanged: () => {
      setBanner("stats", null);
      if (!statsPollOk) dirty.add("stats");
      statsPollOk = true;
    },
    data: (data) => {
      statsPollOk = true;
      lastStats = data;
      setBanner("stats", null);
      syncCacheAnomalyBanner(data);
      renderHeader(data);
      dirty.add("stats");
    },
  });

  function backendsFailed(message, level, action) {
    backendsPollOk = false;
    setBanner("backends", message, level, action);
    dirty.add("backends");
  }

  function backendsFresh(changed) {
    if (changed || !backendsPollOk) dirty.add("backends");
    backendsPollOk = true;
    telemetryDirty = true;
    setBanner("backends", null);
  }

  const pollBackends = () => pollRoute("backends", ROUTES.backends, authHeaders(), {
    401: () => backendsFailed("Router API key required for /backends.json (401)", "warn", "key"),
    403: () => backendsFailed("Dashboard access not enabled for /backends.json (403)", "warn"),
    error: (err) => backendsFailed("Failed to poll /backends.json (" + err.message + ")"),
    unchanged: () => backendsFresh(false),
    data: (data) => {
      lastBackends = data;
      backendsFresh(true);
    },
  });

  function showRequestAuth(msg, hasKey) {
    const notice = $("req-auth-notice");
    if (notice) {
      notice.textContent = msg;
      notice.hidden = false;
    }
    const prompt = $("req-key-prompt-btn");
    if (prompt) {
      prompt.textContent = keyButtonLabel(hasKey);
      prompt.hidden = false;
    }
    setText("req-router-meta", msg);
    const stream = $("overview-req-stream");
    if (stream) {
      stream.replaceChildren(div("empty-state empty-state-auth",
        div(null, msg), makeAddKeyButton(keyButtonLabel(hasKey))));
    }
  }

  function pollRequests() {
    if (busy.requests) return Promise.resolve();
    const hasKey = Boolean(memKey);
    const seq = ++requestsSeq;
    const url = buildRequestsUrl();
    return pollRoute("requests", url, authHeaders(), {
      401: () => {
        if (seq !== requestsSeq) return;
        requestsPollOk = false;
        lastRequests = null;
        dirty.add("requests");
        const msg = hasKey ? "Invalid router API key (401)" : "Router API key required to view request feed (401)";
        showRequestAuth(msg, hasKey);
        setBanner("requests", msg, "warn", "key");
      },
      403: () => {
        if (seq !== requestsSeq) return;
        requestsPollOk = false;
        lastRequests = null;
        dirty.add("requests");
        const msg = "Dashboard access not enabled for request feed (403)";
        showRequestAuth(msg, hasKey);
        setBanner("requests", msg, "warn");
      },
      error: (err) => {
        if (seq !== requestsSeq) return;
        requestsPollOk = false;
        setText("req-router-meta", "Request feed failed: " + err.message);
        setBanner("requests", "Failed to poll /requests.json (" + err.message + ")");
      },
      unchanged: () => {
        if (seq !== requestsSeq) return;
        setBanner("requests", null);
        if (!requestsPollOk) dirty.add("requests");
        requestsPollOk = true;
      },
      data: (data) => {
        if (seq !== requestsSeq) return;
        setHidden("req-auth-notice", true);
        setHidden("req-key-prompt-btn", true);
        setBanner("requests", null);
        requestsPollOk = true;
        lastRequests = data;
        dirty.add("requests");
      },
    }).finally(() => {
      if (requestsRefetch) {
        requestsRefetch = false;
        pollRequests();
      }
    });
  }

  const pollDisplay = () => pollRoute("display", ROUTES.displayState, authHeaders(), {
    404: () => {
      setBanner("display", null);
      lastDisplay = null;
      renderDisplayAvailability(false);
      dirty.add("display");
    },
    401: () => {
      setLoaded("display-gallery");
      setBanner("display", "API key required to view display status (401)", "warn", "key");
    },
    403: () => {
      setLoaded("display-gallery");
      setBanner("display", "Dashboard access not enabled for display status (403)", "warn");
    },
    error: (err) => {
      setLoaded("display-gallery");
      setBanner("display", "Failed to poll /display/state.json (" + err.message + ")");
    },
    unchanged: () => {
      telemetryDirty = true;
      setBanner("display", null);
      advanceFrame();
      refreshGalleryFrames();
    },
    data: (data) => {
      telemetryDirty = true;
      setBanner("display", null);
      lastDisplay = data;
      advanceFrame();
      renderDisplayAvailability(true);
      dirty.add("display");
    },
  });

  // A malformed payload breaks only its own panel, and says so in a banner.
  function guarded(source, render) {
    try {
      render();
      setBanner(source + " render", null);
    } catch (err) {
      setBanner(source + " render", "Failed to render (" + err.message + ")");
    }
  }

  const TAB_RENDERERS = {
    overview: {
      stats() {
        if (!lastStats) return;
        renderTrafficPanel(lastStats);
        renderClusterStrip(lastStats);
      },
      nodes: () => renderOverviewNodes(),
      telemetry: () => renderTelemetryStrip(),
      speed() {
        renderGenSpeedChart();
        renderPromptSpeedChart();
      },
      requests() {
        rerenderOverviewRequests();
        renderOverviewTrafficFlow();
      },
      flow: () => renderOverviewTrafficFlow(),
    },
    backends: {
      backends() {
        if (lastBackends) renderBackends(lastBackends);
        else if (sourceErrors.has("backends")) {
          setLoaded("backends-cards");
          const wrap = $("backends-cards");
          if (wrap && (!wrap.children.length || (wrap.children[0] && wrap.children[0].getAttribute && wrap.children[0].getAttribute("data-empty-error") === "1"))) {
            wrap.replaceChildren(el("section", { className: "panel", "data-empty-error": "1" },
              div("empty-state meta", sourceErrors.get("backends").message)));
          }
        }
      },
    },
    requests: {
      requests() {
        if (lastRequests) renderRequests(lastRequests);
        renderActiveRequests();
      },
    },
    display: {
      display() {
        if (lastDisplay) renderDisplay(lastDisplay);
      },
    },
    stats: {
      requests() {
        if (lastStatsHistory) renderStatsTrafficFlow(lastStatsHistory);
      },
    },
    keys: {
      keys() {
        if (lastKeysData) renderKeys(lastKeysData);
      },
    },
  };

  function renderActiveTab() {
    guarded("status", renderAnomalyPill);
    for (const [source, render] of Object.entries(TAB_RENDERERS[activeTab])) guarded(source, render);
  }

  // The single render pass per batch of polls. Only the visible tab is rebuilt.
  function flushDirty() {
    if (flushTimerId != null) clearTimeout(flushTimerId);
    flushTimerId = null;
    if (!dirty.size || document.hidden) return;
    const telemetryOnly = dirty.size === 1 && dirty.has("telemetry");
    dirty.clear();
    if (!telemetryOnly) renderActiveTab();
    else if (activeTab === "overview") guarded("telemetry", renderTelemetryStrip);
  }

  // A batch renders once when it settles; a stalled route holds the others back only until the deadline.
  function armFlush() {
    if (flushTimerId == null) flushTimerId = setTimeout(flushDirty, FLUSH_DEADLINE_MS);
  }

  const refresh = (...polls) => Promise.allSettled(polls.map((poll) => poll().then(armFlush))).then(flushDirty);

  function cancelFollowUpPolls() {
    for (const id of followUpTimers) clearTimeout(id);
    followUpTimers.clear();
  }

  function scheduleVisibleRefresh(delayMs, poll) {
    if (document.hidden) return;
    const id = setTimeout(() => {
      followUpTimers.delete(id);
      if (!document.hidden) refresh(poll);
    }, delayMs);
    followUpTimers.add(id);
  }

  async function cancelRequests(body) {
    try {
      const res = await postJson(ROUTES.requestsCancel, body);
      if (res.status === 401) {
        setBanner("requests", "Router API key required to force-close requests (401)", "warn", "key");
        showKeyDrawer(true);
        return;
      }
      if (!res.ok) {
        setBanner("requests", "Stop failed (" + (await errorDetail(res)) + ")");
        return;
      }
      setBanner("requests", null);
      await refresh(pollRequests);
      scheduleVisibleRefresh(400, pollRequests);
    } catch (err) {
      setBanner("requests", "Stop failed (" + err.message + ")");
    }
  }

  async function refreshStatsSoon(delayMs) {
    await refresh(pollStats);
    scheduleVisibleRefresh(delayMs, pollStats);
  }

  async function postClusterLease(node, action, body, failPrefix, releaseMeta) {
    if (pendingLeaseNodes.has(node)) return;
    pendingLeaseNodes.set(node, action);
    leaseErrors.delete(node);
    renderOverviewNodes(true);
    try {
      const res = await postJson(ROUTES.clusterLease, body, 40000);
      if (res.status === 401) {
        leaseErrors.set(node, "Router API key required to manage leases (401)");
        showKeyDrawer(true);
        return;
      }
      if (!res.ok) {
        leaseErrors.set(node, failPrefix + " (" + (await errorDetail(res)) + ")");
        return;
      }
      const parsed = await parseBody(res);
      if (action === "acquire") {
        if (parsed && parsed.pending === true) {
          leaseErrors.set(node, "Lease still draining — check node status shortly");
          await refreshStatsSoon(1500);
          return;
        }
        leaseFormNode = null;
      } else if (!parsed || parsed.already_released !== true) {
        returningLeaseNodes.set(node, Object.assign({ since: Date.now() }, leaseKey(releaseMeta)));
      } else {
        returningLeaseNodes.delete(node);
      }
      leaseErrors.delete(node);
      await refreshStatsSoon(900);
    } catch (err) {
      leaseErrors.set(node, failPrefix + " (" + err.message + ")");
    } finally {
      pendingLeaseNodes.delete(node);
      renderOverviewNodes(true);
    }
  }

  function acquireNodeLease(node, owner, durationS) {
    const trimmed = String(owner || "").trim();
    if (trimmed) safeSetStorage(LEASE_OWNER_SLOT, trimmed);
    const payload = {
      action: "acquire", node, unload_model: true,
      duration_s: fin(durationS) && durationS > 0 ? Math.floor(durationS) : 0,
    };
    if (trimmed) payload.owner = trimmed;
    return postClusterLease(node, "acquire", payload, "Lease rejected");
  }

  const releaseNodeLease = (node, lay) =>
    postClusterLease(node, "release", { action: "release", node }, "Release failed", lay);

  const rerenderCluster = () => {
    if (lastStats) renderClusterStrip(lastStats);
  };

  async function setClusterMode(mode) {
    if (pendingClusterMode !== null) return;
    pendingClusterMode = mode;
    clusterModeErr = null;
    rerenderCluster();
    try {
      const res = await postJson(ROUTES.clusterMode, { mode });
      if (res.status === 401) {
        clusterModeErr = "Router API key required to change cluster mode (401)";
        showKeyDrawer(true);
        return;
      }
      if (!res.ok) {
        clusterModeErr = "Mode switch rejected (" + (await errorDetail(res)) + ")";
        return;
      }
      const data = await res.json();
      const sw = lastStats && lastStats.cluster && lastStats.cluster.switcher;
      if (data && data.manual_mode && sw) sw.manual_mode = data.manual_mode;
      clusterModeErr = null;
      await refreshStatsSoon(900);
    } catch (err) {
      clusterModeErr = "Mode switch failed (" + err.message + ")";
    } finally {
      pendingClusterMode = null;
      rerenderCluster();
    }
  }

  async function displayAction(route, body, deniedMsg, failLabel) {
    try {
      const res = await postJson(route, body);
      if (res.status === 401) {
        setBanner("display", deniedMsg, "warn", "key");
        showKeyDrawer(true);
        return;
      }
      if (!res.ok) throw new Error("HTTP " + res.status);
      await res.json();
      setBanner("display", null);
      await refresh(pollDisplay);
    } catch (err) {
      setBanner("display", failLabel + " (" + err.message + ")");
    }
  }

  const selectLayout = (layout) => displayAction(ROUTES.displaySelect, { layout },
    "API key required to select display layout (401)", "Layout selection failed");

  function toggleMirror() {
    const enabled = !obj(lastDisplay && lastDisplay.mirror).enabled;
    return displayAction(ROUTES.displayMirror, { enabled },
      "API key required to toggle mirror (401)", "Mirror toggle failed");
  }

  // ---- stats tab ----

  const effectiveKwhRate = (data) =>
    finOr(statsCustomRate, finOr(data && data.electricity_usd_per_kwh, 0.15));

  function syncStatsWindowButtons() {
    for (const btn of document.querySelectorAll(".stats-win-btn[data-window]")) {
      setPressed(btn, btn.dataset.window === statsWindow);
    }
  }

  function setStatsWindow(win) {
    if (!STATS_WINDOWS.includes(win)) return;
    statsWindow = win;
    safeSetStorage(STATS_WIN_SLOT, win);
    syncStatsWindowButtons();
    pollStatsHistory(true);
  }

  const encodeModelOption = (model) => (model == null ? "missing" : "val:" + String(model));

  function decodeModelOption(raw) {
    if (!raw || raw === "missing") return { model: "", modelMissing: raw === "missing" };
    return { model: raw.startsWith("val:") ? raw.slice(4) : raw, modelMissing: false };
  }

  function setFilter(changes) {
    Object.assign(statsFilter, changes);
    pollStatsHistory(true);
  }

  const NO_MEMBER = { member: "", memberMissing: false };

  const clearStatsFilters = () =>
    setFilter(Object.assign({ model: "", modelMissing: false, swarm: "", session: "", apiKeyId: "" }, NO_MEMBER));

  function buildStatsHistoryUrl() {
    const qs = new URLSearchParams();
    qs.set("window", statsWindow);
    if (statsFilter.modelMissing) qs.set("model_missing", "1");
    else if (statsFilter.model) qs.set("model", statsFilter.model);
    if (statsFilter.swarm) qs.set("swarm", statsFilter.swarm);
    if (statsFilter.memberMissing) qs.set("member_missing", "1");
    else if (statsFilter.member) qs.set("member", statsFilter.member);
    if (statsFilter.session) qs.set("session", statsFilter.session);
    if (statsFilter.apiKeyId) qs.set("api_key_id", statsFilter.apiKeyId);
    return ROUTES.statsHistory + "?" + qs.toString();
  }

  function renderStatsNotice(title, detail, action) {
    const kpis = $("stats-kpis");
    if (!kpis) return;
    setLoaded("stats-kpis");
    kpis.replaceChildren(div("stats-kpi-card",
      div("stats-kpi-label", title), div("stats-kpi-sub", detail), action || null));
  }

  async function pollStatsHistory(force) {
    if (busy.statsHistory && !force) return;
    busy.statsHistory = true;
    const seq = ++statsHistorySeq;
    try {
      const hasKey = Boolean(memKey);
      const res = await fetchJson(buildStatsHistoryUrl(), { headers: authHeaders() });
      if (seq !== statsHistorySeq) return;
      if (res.status === 401) {
        const msg = hasKey
          ? "Invalid router API key for /stats/history.json (401)"
          : "Router API key required to view Stats history (401)";
        setBanner("statsHistory", msg, "warn", "key");
        renderStatsNotice("Authentication required", msg, makeAddKeyButton(keyButtonLabel(hasKey)));
        return;
      }
      if (res.status === 403) {
        const msg = "Dashboard access not enabled for Stats history (403)";
        setBanner("statsHistory", msg, "warn");
        renderStatsNotice("Access denied", msg);
        return;
      }
      if (res.status === 503) {
        setBanner("statsHistory", null);
        renderStatsNotice("Stats store disabled",
          "Set stats.enabled = true in router.json to record SQLite usage and electricity history.");
        return;
      }
      if (!res.ok) throw new Error("HTTP " + res.status);
      const data = await res.json();
      if (seq !== statsHistorySeq) return;
      lastStatsHistory = data;
      setBanner("statsHistory", null);
      renderStatsHistory(data);
    } catch (err) {
      if (seq !== statsHistorySeq) return;
      setBanner("statsHistory", "Failed to load /stats/history.json (" + err.message + ")");
      if (!lastStatsHistory) {
        renderStatsNotice("Stats unavailable", "Failed to load /stats/history.json (" + err.message + ")");
      }
    } finally {
      if (seq === statsHistorySeq) busy.statsHistory = false;
    }
  }

  // ---- session combobox ----

  const sessionWho = (item) => item.member || item.swarm || item.ua || "";
  const clipId = (sid, max) => (sid.length > max ? sid.slice(0, max - 2) + "…" : sid);

  function selectedSessionLabel() {
    const found = statsSessionOptions.find((x) => x.value === statsFilter.session);
    if (!found) return statsFilter.session;
    const who = sessionWho(found);
    return clipId(found.value, 16) + (who ? " · " + who : "");
  }

  function filteredSessionOptions(query) {
    const q = String(query || "").trim().toLowerCase();
    if (!q) return statsSessionOptions.slice(0, 50);
    const starts = (v) => Boolean(v) && v.toLowerCase().startsWith(q);
    const prefix = statsSessionOptions.filter((x) => starts(x.value) || starts(x.member));
    const rest = statsSessionOptions.filter((x) => !prefix.includes(x) && x.search.includes(q));
    return prefix.concat(rest).slice(0, 50);
  }

  function syncSessionComboInput() {
    setHidden("stats-session-clear", !statsFilter.session);
    const inp = $("stats-filter-session");
    if (inp && document.activeElement !== inp) inp.value = selectedSessionLabel();
  }

  function closeSessionCombo() {
    statsSessionComboOpen = false;
    statsSessionComboIdx = -1;
    const inp = $("stats-filter-session");
    if (inp) {
      inp.setAttribute("aria-expanded", "false");
      inp.value = selectedSessionLabel();
    }
    setHidden("stats-session-listbox", true);
  }

  function applySessionFilter(sid) {
    statsFilter.session = String(sid || "").trim();
    closeSessionCombo();
    setHidden("stats-session-clear", !statsFilter.session);
    pollStatsHistory(true);
  }

  function comboItem(cls, title, main, meta, sid) {
    const row = div({ className: "stats-combo-item" + cls, role: "option", title },
      span("stats-combo-item-main", main), span("stats-combo-item-meta", meta));
    on(row, "mousedown", (ev) => {
      ev.preventDefault();
      applySessionFilter(sid);
    });
    return row;
  }

  function sessionOptionRow(item, idx) {
    const sid = item.value;
    const who = [item.swarm, item.member || item.ua].filter(Boolean);
    const short = clipId(sid, 18);
    const cls = (idx === statsSessionComboIdx ? " is-active" : "") + (statsFilter.session === sid ? " is-selected" : "");
    return comboItem(cls, sid + (who.length ? " — " + who.join(" / ") : ""),
      who.length ? short + " · " + who.join("/") : short, fmtInt(item.requests || 0) + " req", sid);
  }

  function renderSessionComboList(query) {
    const inp = $("stats-filter-session");
    const list = $("stats-session-listbox");
    if (!inp || !list) return;
    const matches = filteredSessionOptions(query);
    statsSessionComboIdx = Math.min(statsSessionComboIdx, matches.length - 1);
    const q = String(query || "").trim();
    const rows = [];
    if (!q) {
      rows.push(comboItem(statsFilter.session === "" ? " is-selected" : "", null, "All sessions",
        fmtInt(statsSessionOptions.length) + " recent", ""));
    }
    if (!matches.length) {
      rows.push(div("stats-combo-empty", q
        ? "No match in top " + statsSessionOptions.length + " — press Enter to filter exact ID"
        : "No sessions in this window"));
    } else rows.push(...matches.map(sessionOptionRow));
    list.replaceChildren(...rows);
    list.hidden = false;
    statsSessionComboOpen = true;
    inp.setAttribute("aria-expanded", "true");
  }

  function onSessionKey(inp, ev) {
    const matches = filteredSessionOptions(inp.value);
    const last = matches.length - 1;
    const moves = {
      ArrowDown: () => {
        if (!statsSessionComboOpen) statsSessionComboIdx = matches.length ? 0 : -1;
        else if (matches.length) statsSessionComboIdx = (statsSessionComboIdx + 1) % matches.length;
        renderSessionComboList(inp.value);
      },
      ArrowUp: () => {
        if (matches.length) statsSessionComboIdx = statsSessionComboIdx <= 0 ? last : statsSessionComboIdx - 1;
        renderSessionComboList(inp.value);
      },
      Enter: () => {
        const hit = matches[statsSessionComboIdx];
        applySessionFilter(hit ? hit.value : inp.value.trim());
      },
      Escape: () => {
        closeSessionCombo();
        if (typeof inp.blur === "function") inp.blur();
      },
    };
    if (!moves[ev.key]) return;
    ev.preventDefault();
    moves[ev.key]();
  }

  // ---- stats rendering ----

  function populateStatsSelect(select, allLabel, items, current, currentLabel) {
    if (!select) return;
    const option = (value, label) => el("option", { value }, label);
    const opts = items.map((item) => (typeof item === "string" ? { value: item, label: item } : item));
    if (current && !opts.some((o) => o.value === current)) opts.push({ value: current, label: currentLabel || current });
    select.replaceChildren(option("", allLabel), ...opts.map((o) => option(o.value, o.label)));
    select.value = current;
  }

  function renderStatsFilters(opts) {
    const models = (Array.isArray(opts.models) ? opts.models : [])
      .map((m) => ({ value: encodeModelOption(m), label: m == null ? "(unrecorded)" : String(m) }));
    let model = statsFilter.model ? encodeModelOption(statsFilter.model) : "";
    if (statsFilter.modelMissing) model = encodeModelOption(null);
    populateStatsSelect($("stats-filter-model"), "All models", models, model,
      statsFilter.modelMissing ? "(unrecorded)" : statsFilter.model);
    populateStatsSelect($("stats-filter-swarm"), "All swarms", Array.isArray(opts.swarms) ? opts.swarms : [],
      statsFilter.swarm);
    populateStatsSelect($("stats-filter-key"), "All keys", normalizeKeyOptions(opts.api_keys),
      statsFilter.apiKeyId, lookupKeyName(statsFilter.apiKeyId));
    if (!lastRequests || !Array.isArray(lastRequests.api_keys) || !lastRequests.api_keys.length) {
      renderRequestsKeyFilter(null);
    }
    statsSessionOptions = (Array.isArray(opts.sessions) ? opts.sessions : []).map((s) => {
      const [value, swarm, member, ua] = [s.session_id, s.swarm, s.member, s.ua].map((v) => String(v || ""));
      const search = [value, swarm, member, ua].join(" ").toLowerCase();
      return { value, swarm, member, ua, requests: numOr(s.requests, 0), search };
    });
    syncSessionComboInput();
    if (statsSessionComboOpen && $("stats-filter-session")) renderSessionComboList($("stats-filter-session").value);

    const chip = $("stats-member-chip");
    if (chip) {
      chip.hidden = !(statsFilter.member || statsFilter.memberMissing);
      if (!chip.hidden) {
        const clear = button({ title: "Clear member filter" }, () => setFilter(NO_MEMBER), "×");
        const who = statsFilter.memberMissing ? "(unnamed)" : statsFilter.member;
        chip.replaceChildren(span(null, "member: " + who), clear);
      }
    }
    setHidden("stats-filter-clear", !Object.values(statsFilter).some(Boolean));
  }

  function coverageText(cov, sum) {
    const parts = [fmtInt(cov.total_requests_in_db || 0) + " reqs in DB"];
    if (cov.first_request_ts) parts.push("since " + fmtDateShort(cov.first_request_ts));
    parts.push(cov.first_power_ts ? "power since " + fmtDateShort(cov.first_power_ts) : "power: awaiting display watts");
    if (numOr(sum.incomplete_prompt_requests, 0) > 0) {
      parts.push(fmtInt(sum.incomplete_prompt_requests) + " legacy /v1/messages (prompt lower bound)");
    }
    if (cov.persistence_complete === false) {
      const reqs = numOr(cov.gap_requests, 0);
      const power = numOr(cov.gap_power_deltas, 0);
      const gaps = [reqs > 0 ? fmtInt(reqs) + " reqs" : null, power > 0 ? fmtInt(power) + " power ticks" : null]
        .filter(Boolean);
      const hint = cov.last_write_error ? " (" + String(cov.last_write_error) + ")" : "";
      parts.push("storage degraded: " + (gaps.length ? gaps.join(", ") + " dropped" : "write error") + hint);
    }
    return parts.join(" · ");
  }

  const kpiCard = (label, value, sub, bar) => div("stats-kpi-card", label, value, sub, bar || null);
  const kpiLabel = (name, aside) => div("stats-kpi-label", span(null, name), span("mono", aside));
  const propBar = (title, parts) => div({ className: "stats-prop-bar", title },
    parts.map(([name, share]) => (share == null ? null : widthSeg("stats-prop-" + name, share * 100, 1))));

  function tokensCard(sum) {
    const [total, prompt, cached, uncached, unknown, comp, reqs] = [
      "total_tokens", "prompt_tokens", "cached_tokens", "uncached_tokens", "unknown_cache_tokens", "completion_tokens",
      "requests",
    ].map((k) => numOr(sum[k], 0));
    const denom = Math.max(1, cached + uncached + unknown + comp);
    const extra = unknown > 0 ? ", " + fmtTokCompact(unknown) + " ?" : "";
    return kpiCard(
      kpiLabel("Tokens", fmtInt(reqs) + " reqs"),
      div("stats-kpi-val", fmtTokCompact(total)),
      div("stats-kpi-sub", fmtTokCompact(prompt) + " in (" + fmtTokCompact(uncached) + " uncached" + extra + ") · " +
        fmtTokCompact(comp) + " out"),
      propBar("Cached / Uncached / Unknown-cache / Output token share", [
        ["cached", cached / denom], ["uncached", uncached / denom],
        ["unknown", unknown > 0 ? unknown / denom : null], ["output", comp / denom],
      ]));
  }

  function cacheCard(sum) {
    const cached = numOr(sum.cached_tokens, 0);
    const uncached = numOr(sum.uncached_tokens, 0);
    const unknown = numOr(sum.unknown_cache_tokens, 0);
    const rate = finOr(sum.cache_hit_rate, null);
    let sub = unknown > 0 ? fmtTokCompact(unknown) + " prompt (cache unreported)" : "No cache usage reported in window";
    if (rate != null) {
      sub = fmtTokCompact(cached) + " cached · " + fmtTokCompact(uncached) + " uncached" +
        (unknown > 0 ? " · " + fmtTokCompact(unknown) + " ?" : "");
    }
    const cls = rate == null ? "" : rate >= 0.8 ? " is-ok" : rate >= 0.5 ? " is-warn" : " is-err";
    return kpiCard(div("stats-kpi-label", "Prompt Cache Hit"),
      div("stats-kpi-val" + cls, rate != null ? (rate * 100).toFixed(1) + "%" : "—"),
      div("stats-kpi-sub", sub));
  }

  function throughputCard(sum) {
    const reqs = numOr(sum.requests, 0);
    const errs = numOr(sum.errors, 0);
    const errText = errs > 0 ? errs + " err (" + (reqs > 0 ? (errs / reqs) * 100 : 0).toFixed(1) + "%)" : "0 err";
    const pre = finOr(sum.prefill_tps, null);
    return kpiCard(kpiLabel("Throughput & TTFT", errText),
      div("stats-kpi-val",
        span(null, fin(sum.decode_tps) ? fmtRate(sum.decode_tps, "t/s") : "—"),
        pre != null ? span("stats-kpi-aux", "pre " + fmtRateCompact(pre) + " t/s") : null),
      div("stats-kpi-sub", "TTFT p50 " + fmtMs(sum.ttft_p50_ms) + " · p90 " + fmtMs(sum.ttft_p90_ms) +
        " · " + fmtBytes(sum.bytes_in || 0) + " in"));
  }

  function powerFigures(sum, isFiltered) {
    const total = numOr(sum.total_tokens, 0);
    const [clusterWh, activeWh, idleWh, attrWh] = [
      "cluster_total_wh", "cluster_active_wh", "cluster_idle_wh", "attributed_active_wh",
    ].map((k) => finOr(sum[k], null));
    const perMtok = (wh) => (total > 0 ? (wh * 1e6 / total).toFixed(1) + " Wh/Mtok" : null);
    if (isFiltered) {
      if (attrWh == null) return { wh: null, sub: "Pre-power or unattributed requests" };
      const share = activeWh > 0
        ? " · " + Math.min(100, (attrWh / activeWh) * 100).toFixed(1) + "% of cluster active"
        : "";
      return { wh: attrWh, main: "~" + fmtEnergy(attrWh), sub: (perMtok(attrWh) || "active slice") + share };
    }
    if (clusterWh == null) return { wh: null, sub: "Waiting for node watts telemetry" };
    const denom = Math.max(1e-9, (activeWh || 0) + (idleWh || 0));
    return {
      wh: clusterWh,
      main: fmtEnergy(clusterWh),
      sub: fmtEnergy(activeWh || 0) + " active · " + fmtEnergy(idleWh || 0) + " idle" +
        (perMtok(clusterWh) ? " · " + perMtok(clusterWh) : ""),
      bar: propBar("Active vs Idle energy", [["active", (activeWh || 0) / denom], ["idle", (idleWh || 0) / denom]]),
    };
  }

  function powerCard(sum, isFiltered, rate) {
    const p = powerFigures(sum, isFiltered);
    return kpiCard(
      kpiLabel(isFiltered ? "Attributed Energy" : "Cluster Electricity", "$" + rate.toFixed(2) + " / kWh"),
      div("stats-kpi-val is-pwr",
        span(null, p.main || "—"),
        p.wh != null ? span("stats-kpi-aux", fmtUsd((p.wh / 1000) * rate)) : null),
      div("stats-kpi-sub", p.sub),
      p.bar);
  }

  const bucketLabel = (s) => (s >= 86400 ? s / 86400 + "d" : s >= 3600 ? s / 3600 + "h" : s >= 60 ? s / 60 + "m" : s + "s");

  function renderStatsHistory(data) {
    if (!data) return;
    syncStatsWindowButtons();
    const sum = data.summary || {};
    const rate = effectiveKwhRate(data);
    const isFiltered = Boolean(data.filtered);
    const rateInp = $("stats-rate-input");
    if (rateInp && document.activeElement !== rateInp) rateInp.value = rate.toFixed(2);
    renderStatsFilters(data.filter_options || {});
    setText("stats-coverage-meta", coverageText(data.coverage || {}, sum));
    const kpis = $("stats-kpis");
    if (kpis) {
      setLoaded("stats-kpis");
      kpis.replaceChildren(tokensCard(sum), cacheCard(sum), throughputCard(sum), powerCard(sum, isFiltered, rate));
    }
    setText("stats-series-pwr-lbl", isFiltered ? "~Wh / bucket" : "cluster W");
    setText("stats-series-sub", "Window " + String(data.window || statsWindow) + " · " +
      bucketLabel(numOr(data.bucket_s, 60)) + " buckets · " + fmtInt(sum.requests || 0) + " requests");
    renderStatsTrafficFlow(data);
    drawStatsSeriesChart(data);
    renderStatsModelsTable(data, rate);
    renderStatsKeysTable(data, rate);

    const swarms = Array.isArray(data.by_swarm) ? data.by_swarm : [];
    const sessions = Array.isArray(data.by_session) ? data.by_session : [];
    if (!statsEntityTabPinned) statsEntityTab = swarms.length > 0 ? "swarms" : "sessions";
    for (const [id, tab, label, list] of [
      ["stats-tab-swarms", "swarms", "Swarms", swarms], ["stats-tab-sessions", "sessions", "Sessions", sessions],
    ]) {
      const btn = $(id);
      if (!btn) continue;
      btn.textContent = label + " (" + list.length + ")";
      btn.classList.toggle("is-active", statsEntityTab === tab);
    }
    renderStatsEntitiesTable(data, rate);
  }

  const STATS_TOKEN_STACK = [
    ["cached_tokens", "#00c8ff"], ["uncached_tokens", "#ffbe28"],
    ["unknown_cache_tokens", "#64748b"], ["completion_tokens", "#00e178"],
  ];

  function drawStatsSeriesChart(data) {
    const canvas = $("stats-series-canvas");
    if (!canvas || !data) return;
    const series = Array.isArray(data.series) ? data.series : [];
    const isFiltered = Boolean(data.filtered);
    const w = canvas.clientWidth || 720;
    const h = 200;
    const dpr = window.devicePixelRatio || 1;
    canvas.width = Math.max(1, Math.round(w * dpr));
    canvas.height = Math.round(h * dpr);
    const ctx = canvas.getContext("2d");
    if (!ctx) return;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, w, h);
    const { padL, padT, plotW, plotH, base } = plotBox(w, h, 46, 46, 14, 10);
    const styles = getComputedStyle(document.documentElement);
    const cssColor = (name, fallback) => styles.getPropertyValue(name).trim() || fallback;
    const muted = cssColor("--muted", "#929c96");
    const cPwr = "#c77dff";

    ctx.strokeStyle = cssColor("--border", "#282e2a");
    ctx.lineWidth = 1;
    ctx.beginPath();
    for (let i = 0; i <= 3; i += 1) {
      const y = Math.round(padT + (plotH * i) / 3) + 0.5;
      ctx.moveTo(padL, y);
      ctx.lineTo(w - 46, y);
    }
    ctx.stroke();

    if (!series.length) {
      ctx.fillStyle = muted;
      ctx.font = "12px var(--mono), monospace";
      ctx.fillText("No data in selected window", padL + 8, padT + plotH / 2);
      statsChartState = null;
      return;
    }

    const power = (b) => finOr(isFiltered ? b.attributed_active_wh : b.avg_watts, null);
    const tokens = (b) => STATS_TOKEN_STACK.reduce((acc, [k]) => acc + numOr(b[k], 0), 0);
    const maxTok = Math.max(1, ...series.map(tokens));
    const maxPwr = Math.max(0, ...series.map(power).filter((v) => v != null));

    ctx.fillStyle = muted;
    ctx.font = "10.5px ui-monospace, Menlo, monospace";
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    ctx.fillText(fmtTokCompact(maxTok), padL - 6, padT + 2);
    ctx.fillText(fmtTokCompact(maxTok / 2), padL - 6, padT + plotH / 2);
    ctx.fillText("0", padL - 6, base);
    if (maxPwr > 0) {
      const fmtP = (v) => (isFiltered ? fmtEnergy(v) : Math.round(v) + "W");
      ctx.fillStyle = cPwr;
      ctx.textAlign = "left";
      ctx.fillText(fmtP(maxPwr), w - 46 + 6, padT + 2);
      ctx.fillText(fmtP(maxPwr / 2), w - 46 + 6, padT + plotH / 2);
    }

    const step = plotW / series.length;
    const barW = Math.max(2, Math.min(24, step * 0.72));
    series.forEach((b, i) => {
      const x = padL + i * step + (step - barW) / 2;
      let bottom = base;
      for (const [key, color] of STATS_TOKEN_STACK) {
        const val = numOr(b[key], 0);
        if (val <= 0) continue;
        const top = Math.max(padT, bottom - Math.max(1, (val / maxTok) * plotH));
        ctx.fillStyle = color;
        ctx.fillRect(x, top, barW, bottom - top);
        bottom = top;
      }
    });

    if (maxPwr > 0) {
      ctx.strokeStyle = cPwr;
      ctx.lineWidth = 1.8;
      strokePath(ctx, series.map((b, i) => (power(b) == null
        ? null
        : [padL + i * step + step / 2, base - (power(b) / maxPwr) * plotH])));
    }

    const win = data.window || statsWindow;
    const axis = $("stats-series-axis");
    if (axis) {
      const n = series.length;
      const idxs = [0, 0.25, 0.5, 0.75, 1].map((f) => Math.floor((n - 1) * f));
      axis.replaceChildren(...[...new Set(idxs)].map((i) => span(null, fmtBucketAxisLabel(series[i].ts, win))));
    }
    statsChartState = { padL, plotW, step, series, isFiltered, window: win };
  }

  // ---- stats tables ----

  const statsHead = (names, plain) => el("thead", null,
    el("tr", null, names.map((n, i) => el("th", i < plain ? null : "num", n))));
  const numCell = (text) => el("td", "num mono", text);
  const energyUsd = (r, rate) => {
    const wh = finOr(r.attributed_active_wh, null);
    return [numCell(wh != null ? "~" + fmtEnergy(wh) : "—"), numCell(wh != null ? fmtUsd((wh / 1000) * rate) : "—")];
  };
  // Hit %, output, decode, energy and cost columns shared by every stats table.
  const usageCells = (r, rate) => [
    numCell(fmtRatioPct(r.cache_hit_rate)),
    numCell(fmtTokCompact(r.completion_tokens)),
    numCell(r.decode_tps != null ? fmtRate(r.decode_tps, "t/s") : "—"),
    ...energyUsd(r, rate),
  ];
  const promptCell = (r) => numCell(fmtTokCompact(r.prompt_tokens) + " (" + fmtTokCompact(r.uncached_tokens) + ")");

  function clickRow(selected, title, cells, onClick, extraCls) {
    const tr = el("tr", {
      className: "is-clickable" + (extraCls || "") + (selected ? " is-selected" : ""),
      title, tabindex: "0",
    }, cells);
    on(tr, "click", onClick);
    on(tr, "keydown", (ev) => {
      if (ev.target !== tr || (ev.key !== "Enter" && ev.key !== " ")) return;
      ev.preventDefault();
      onClick(ev);
    });
    return tr;
  }

  function modelRow(r, rate) {
    const missing = r.model == null;
    const model = missing ? "(unrecorded)" : String(r.model);
    const selected = missing ? statsFilter.modelMissing : (!statsFilter.modelMissing && statsFilter.model === model);
    const next = { model: selected || missing ? "" : model, modelMissing: !selected && missing };
    return clickRow(selected, selected ? "Click to clear model filter" : "Click to filter by " + model, [
      el("td", "mono", model),
      numCell(fmtInt(r.requests)),
      numCell(fmtTokCompact(r.prompt_tokens)),
      numCell(fmtTokCompact(r.uncached_tokens)),
      numCell(fmtTokCompact(r.cached_tokens)),
      ...usageCells(r, rate),
    ], () => setFilter(next));
  }

  function renderStatsModelsTable(data, rate) {
    const table = $("stats-models-table");
    if (!table) return;
    const rows = Array.isArray(data.by_model) ? data.by_model : [];
    const head = statsHead(["Model", "Reqs", "Input", "Uncached", "Cached", "Hit %", "Output", "Decode", "~Energy",
      "Est $"], 1);
    table.replaceChildren(head, el("tbody", null, rows.length
      ? rows.map((r) => modelRow(r, rate))
      : [emptyRow(10, "No requests in this window / filter.", "meta")]));
  }

  function renderStatsKeysTable(data, rate) {
    const panel = $("stats-keys-panel");
    const table = $("stats-keys-table");
    const rows = Array.isArray(data && data.by_key) ? data.by_key : [];
    if (panel) panel.hidden = rows.length === 0;
    if (!table || !rows.length) return;
    const now = (data && data.now) || (Date.now() / 1000);
    const head = statsHead(["Key", "Reqs", "Input", "Uncached", "Cached", "Hit %", "Output", "Decode", "~Energy",
      "Est $", "Last"], 1);
    const trs = rows.map((r) => {
      const keyId = r.api_key_id != null ? String(r.api_key_id) : "";
      const label = r.name || keyId || "(unattributed)";
      const selected = Boolean(keyId && statsFilter.apiKeyId === keyId);
      const wh = finOr(r.attributed_active_wh, null);
      const usd = finOr(r.est_usd, wh != null ? (wh / 1000) * rate : null);
      const cells = [
        el("td", { className: "mono", title: keyId }, label),
        numCell(fmtInt(r.requests)),
        numCell(fmtTokCompact(r.prompt_tokens)),
        numCell(fmtTokCompact(r.uncached_tokens)),
        numCell(fmtTokCompact(r.cached_tokens)),
        numCell(fmtRatioPct(r.cache_hit_rate)),
        numCell(fmtTokCompact(r.completion_tokens)),
        numCell(r.decode_tps != null ? fmtRate(r.decode_tps, "t/s") : "—"),
        numCell(wh != null ? "~" + fmtEnergy(wh) : "—"),
        numCell(usd != null ? fmtUsd(usd) : "—"),
        numCell(fmtRelTs(r.last_ts, now)),
      ];
      if (!keyId) return el("tr", null, cells);
      return clickRow(selected, selected ? "Click to clear key filter" : "Click to filter by " + label,
        cells, () => setFilter({ apiKeyId: selected ? "" : keyId }));
    });
    table.replaceChildren(head, el("tbody", null, trs));
  }

  // ---- keys admin tab ----

  const keyAdminUrl = (id, suffix) => [ROUTES.adminKeys, encodeURIComponent(id), suffix].filter(Boolean).join("/");

  const jsonAdminReq = (url, method, body) => fetchJson(url, {
    method,
    headers: body !== undefined ? Object.assign({ "Content-Type": "application/json" }, authHeaders()) : authHeaders(),
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });

  function setKeysError(message) {
    keysActionError = message || null;
    const node = $("keys-error");
    if (!node) return;
    node.textContent = keysActionError || "";
    node.hidden = !keysActionError;
  }

  function showCreatedSecret(secret) {
    setText("keys-created-secret", secret || "");
    setText("keys-copy-btn", "Copy");
    setHidden("keys-created-banner", !secret);
  }

  function renderKeyRightsCell(k, active, pending) {
    const rights = k.rights || {};
    const inf = Boolean(rights.inference);
    const dash = Boolean(rights.dashboard);
    const models = Array.isArray(rights.models) ? rights.models : [];
    if (!active) {
      const labels = [inf && "inference", dash && "dashboard"].filter(Boolean);
      return el("td", "keys-right-static mono", labels.length ? labels.join(", ") : "none");
    }
    const toggleBtn = (label, onState, patch) => {
      const btn = button({
        className: "keys-right-btn" + (onState ? " is-on" : ""),
        "aria-pressed": onState ? "true" : "false",
        disabled: pending ? true : null,
      }, () => updateKey(k.id, { name: k.name, rights: patch }), label);
      return btn;
    };
    return el("td", null, div("keys-rights-cell",
      toggleBtn("Inference", inf, { inference: !inf, dashboard: dash, models }),
      toggleBtn("Dashboard", dash, { inference: inf, dashboard: !dash, models })));
  }

  function renderKeyRow(k, now) {
    const active = k.active !== false && !k.revoked_at;
    const pending = keysPendingIds.has(k.id);
    const models = Array.isArray(k.rights && k.rights.models) ? k.rights.models : [];
    const modelsText = models.length ? models.join(", ") : "All";
    const usage = k.usage || null;
    const usageParts = usage ? [
      fmtInt(usage.requests || 0) + " req",
      fmtTokCompact(usage.total_tokens || 0) + " tok",
      fin(usage.est_usd) ? fmtUsd(usage.est_usd) : null,
    ].filter(Boolean) : [];
    const actionBtn = active
      ? button({
        className: "btn btn-ghost keys-revoke-btn",
        disabled: pending ? true : null,
      }, () => revokeKey(k.id), pending ? "…" : "Revoke")
      : button({
        className: "btn btn-ghost keys-delete-btn",
        disabled: pending ? true : null,
      }, () => deleteKey(k.id), pending ? "…" : "Delete");
    return el("tr", null,
      el("td", null, div("keys-name-cell",
        span("keys-name", k.name || k.id || "unnamed"),
        span("keys-prefix mono", k.prefix || k.id || ""))),
      el("td", null, badge(active ? "st-ok" : "st-absent", active ? "Active" : "Revoked")),
      renderKeyRightsCell(k, active, pending),
      el("td", { className: "keys-models mono", title: modelsText }, modelsText),
      el("td", "keys-usage mono", usageParts.length ? usageParts.join(" · ") : "—"),
      el("td", { className: "mono", title: k.last_used_at ? fmtTime(k.last_used_at) : "" },
        k.last_used_at ? fmtRelTs(k.last_used_at, now) : "Never"),
      el("td", null, actionBtn));
  }

  function renderKeys(data) {
    const table = $("keys-table");
    const keys = Array.isArray(data && data.keys) ? data.keys : [];
    const activeCount = keys.filter((k) => k.active !== false && !k.revoked_at).length;
    setText("keys-meta", data && data.enabled === false
      ? "API key management disabled"
      : "Scoped keys for inference and dashboard access");
    setText("keys-count", activeCount + " active · " + keys.length + " total");
    if (!table) return;
    const now = Date.now() / 1000;
    buildTable(table, ["Key", "Status", "Rights", "Models", "Usage", "Last used", "Actions"],
      keys.map((k) => renderKeyRow(k, now)), "No API keys created yet");
  }

  async function pollKeys(force) {
    if (!isSuKeysAllowed() || (busy.keys && !force)) return;
    busy.keys = true;
    const seq = ++keysSeq;
    try {
      const res = await fetchJson(ROUTES.adminKeys, { headers: authHeaders() });
      if (seq !== keysSeq) return;
      if (res.status === 401 || res.status === 403) {
        const msg = "Superuser API key required to manage keys (" + res.status + ")";
        setKeysError(msg);
        setBanner("keys", msg, "warn", res.status === 401 ? "key" : null);
        return;
      }
      if (!res.ok) throw new Error("HTTP " + res.status);
      const data = await res.json();
      if (seq !== keysSeq) return;
      lastKeysData = data;
      setBanner("keys", null);
      renderKeys(data);
    } catch (err) {
      if (seq !== keysSeq) return;
      const msg = "Failed to load /admin/keys (" + err.message + ")";
      setKeysError(msg);
      setBanner("keys", msg);
    } finally {
      if (seq === keysSeq) busy.keys = false;
    }
  }

  async function createKey(ev) {
    ev.preventDefault();
    const nameInp = $("keys-name-input");
    const infInp = $("keys-right-inference");
    const dashInp = $("keys-right-dashboard");
    const modelsInp = $("keys-models-input");
    const submitBtn = $("keys-create-btn");
    const name = nameInp ? nameInp.value.trim() : "";
    if (!name) {
      setKeysError("Key name is required");
      return;
    }
    const models = modelsInp && modelsInp.value.trim()
      ? modelsInp.value.split(",").map((s) => s.trim()).filter(Boolean)
      : [];
    const payload = {
      name,
      rights: {
        inference: infInp ? Boolean(infInp.checked) : true,
        dashboard: dashInp ? Boolean(dashInp.checked) : false,
        models,
      },
    };
    setKeysError(null);
    if (submitBtn) submitBtn.disabled = true;
    try {
      const res = await jsonAdminReq(ROUTES.adminKeys, "POST", payload);
      if (!res.ok) {
        setKeysError("Create key failed (" + (await errorDetail(res)) + ")");
        return;
      }
      const data = await res.json();
      if (nameInp) nameInp.value = "";
      if (infInp) infInp.checked = true;
      if (dashInp) dashInp.checked = false;
      if (modelsInp) modelsInp.value = "";
      if (data && data.secret) showCreatedSecret(data.secret);
      if (data && data.key && lastKeysData && Array.isArray(lastKeysData.keys)) {
        lastKeysData = Object.assign({}, lastKeysData, { keys: [data.key, ...lastKeysData.keys] });
        renderKeys(lastKeysData);
      }
      await pollKeys(true);
    } catch (err) {
      setKeysError("Create key failed (" + err.message + ")");
    } finally {
      if (submitBtn) submitBtn.disabled = false;
    }
  }

  function replaceCachedKey(updated) {
    if (!updated || !lastKeysData || !Array.isArray(lastKeysData.keys)) return;
    lastKeysData = Object.assign({}, lastKeysData, {
      keys: lastKeysData.keys.map((k) => (k.id === updated.id ? updated : k)),
    });
    renderKeys(lastKeysData);
  }

  async function mutateKey(id, url, method, body, label, onSuccess) {
    if (!id || keysPendingIds.has(id)) return;
    keysPendingIds.add(id);
    setKeysError(null);
    if (lastKeysData) renderKeys(lastKeysData);
    try {
      const res = await jsonAdminReq(url, method, body);
      if (!res.ok) {
        setKeysError(label + " failed (" + (await errorDetail(res)) + ")");
        return;
      }
      const data = await parseBody(res);
      if (onSuccess) onSuccess(data);
      await pollKeys(true);
    } catch (err) {
      setKeysError(label + " failed (" + err.message + ")");
    } finally {
      keysPendingIds.delete(id);
      if (lastKeysData) renderKeys(lastKeysData);
    }
  }

  const updateKey = (id, payload) => mutateKey(id, keyAdminUrl(id), "PATCH", payload, "Update key",
    (data) => replaceCachedKey(data && data.key));

  const revokeKey = (id) => mutateKey(id, keyAdminUrl(id, "revoke"), "POST", {}, "Revoke key",
    (data) => replaceCachedKey(data && data.key));

  const deleteKey = (id) => mutateKey(id, keyAdminUrl(id), "DELETE", undefined, "Delete key", () => {
    if (!lastKeysData || !Array.isArray(lastKeysData.keys)) return;
    lastKeysData = Object.assign({}, lastKeysData, { keys: lastKeysData.keys.filter((k) => k.id !== id) });
    renderKeys(lastKeysData);
  });

  function copyCreatedSecret() {
    const code = $("keys-created-secret");
    const secret = code ? code.textContent : "";
    if (!secret) return;
    const markCopied = () => setText("keys-copy-btn", "Copied");
    try {
      if (typeof navigator !== "undefined" && navigator.clipboard && typeof navigator.clipboard.writeText === "function") {
        navigator.clipboard.writeText(secret).then(markCopied).catch(() => {});
      }
    } catch (e) {
      /* ignore clipboard denial */
    }
  }

  const memberName = (m) => (m.member == null ? "(unnamed)" : String(m.member));
  const redrawEntities = () => {
    if (lastStatsHistory) renderStatsEntitiesTable(lastStatsHistory, effectiveKwhRate(lastStatsHistory));
  };

  function memberRow(swarm, m, rate, now) {
    const missing = m.member == null;
    const name = memberName(m);
    const selected = statsFilter.swarm === swarm &&
      (missing ? statsFilter.memberMissing : (!statsFilter.memberMissing && statsFilter.member === name));
    return clickRow(selected, "Click to filter by " + swarm + " / " + name, [
      el("td", "mono stats-member-indent", "↳ " + name),
      el("td", "mono meta", fmtInt(m.sessions_count || 0) + " sess"),
      numCell(fmtInt(m.requests)),
      promptCell(m),
      ...usageCells(m, rate),
      numCell(fmtRelTs(m.last_ts, now)),
    ], () => setFilter(selected ? NO_MEMBER : { swarm, member: missing ? "" : name, memberMissing: missing }),
    " is-member-row");
  }

  function swarmRows(sw, q, rate, now) {
    const name = String(sw.swarm || "");
    const members = Array.isArray(sw.members) ? sw.members : [];
    const expanded = statsExpandedSwarms.has(name) ||
      (q !== "" && members.some((m) => memberName(m).toLowerCase().includes(q)));
    const exact = () => statsFilter.swarm === name && !statsFilter.member && !statsFilter.memberMissing;
    const expand = button({ className: "stats-expand-btn", title: expanded ? "Collapse members" : "Expand members" },
      (ev) => {
        ev.stopPropagation();
        if (!statsExpandedSwarms.delete(name)) statsExpandedSwarms.add(name);
        redrawEntities();
      }, members.length ? (expanded ? "▾" : "▸") : "·");
    const row = clickRow(exact(), exact() ? "Click to clear swarm filter" : "Click to filter by swarm " + name, [
      el("td", "mono", expand, span(null, name),
        span("stats-tag is-swarm", fmtInt(sw.members_count || members.length) + " seats")),
      el("td", "mono", Array.isArray(sw.models) && sw.models.length ? sw.models.join(", ") : "—"),
      numCell(fmtInt(sw.requests)),
      promptCell(sw),
      ...usageCells(sw, rate),
      numCell(fmtRelTs(sw.last_ts, now)),
    ], () => setFilter(exact() ? { swarm: "" } : Object.assign({ swarm: name }, NO_MEMBER)));
    return expanded ? [row, ...members.map((m) => memberRow(name, m, rate, now))] : [row];
  }

  function statsSessionRow(s, rate, now) {
    const sid = String(s.session_id || "");
    const selected = statsFilter.session === sid;
    let tag = s.ua ? span("stats-tag", String(s.ua)) : null;
    if (s.swarm) tag = span("stats-tag is-swarm", s.swarm + (s.member ? "/" + s.member : ""));
    return clickRow(selected, selected ? "Click to clear session filter" : "Click to filter by session " + sid, [
      el("td", "mono", span({ title: sid }, clipId(sid, 18)), tag),
      el("td", "mono", String(s.model || "—")),
      numCell(fmtInt(s.requests)),
      promptCell(s),
      ...usageCells(s, rate),
      numCell(fmtRelTs(s.last_ts, now)),
    ], () => setFilter({ session: statsFilter.session === sid ? "" : sid }));
  }

  function renderStatsEntitiesTable(data, rate) {
    const table = $("stats-entities-table");
    if (!table) return;
    const now = data.now || (Date.now() / 1000);
    const q = (statsEntitySearch || "").trim().toLowerCase();
    const has = (v) => String(v || "").toLowerCase().includes(q);
    const bySwarm = statsEntityTab === "swarms";
    let rows;
    let empty;
    if (bySwarm) {
      rows = (Array.isArray(data.by_swarm) ? data.by_swarm : [])
        .filter((sw) => !q || has(sw.swarm) || (Array.isArray(sw.members) && sw.members.some((m) => has(m.member))))
        .flatMap((sw) => swarmRows(sw, q, rate, now));
      empty = q
        ? "No swarms match \"" + statsEntitySearch + "\"."
        : "No swarm-tagged traffic in this window yet (requests carrying X-Swarm-Room / X-Swarm-Member appear here).";
    } else {
      rows = (Array.isArray(data.by_session) ? data.by_session : [])
        .filter((s) => !q || has([s.session_id, s.swarm, s.member, s.model, s.ua].filter(Boolean).join(" ")))
        .map((s) => statsSessionRow(s, rate, now));
      empty = "No sessions in this window / filter.";
    }
    const head = statsHead([bySwarm ? "Swarm / Member" : "Session", "Model", "Reqs", "Input (Uncached)", "Hit %",
      "Output", "Decode", "~Energy", "Est $", "Last"], 2);
    table.replaceChildren(head, el("tbody", null, rows.length ? rows : [emptyRow(10, empty, "meta")]));
  }

  // ---- tabs, RGL grid ----

  function redrawVisibleCanvases() {
    if (activeTab === "overview") {
      layoutOverviewGrid(false);
      if (lastStats) {
        drawTrafficChart();
        renderClusterStrip(lastStats);
      }
      renderTelemetryStrip();
      renderOverviewNodes();
      renderGenSpeedChart();
      renderPromptSpeedChart();
      if (overviewFlowView) overviewFlowView.resizeAndDraw();
    }
    if (activeTab === "backends" && lastBackends) {
      const byKey = new Map();
      for (const c of document.querySelectorAll("canvas[data-backend-chart]")) byKey.set(c.dataset.backendChart, c);
      for (const [name, b] of Object.entries(lastBackends.backends || {})) {
        const canvases = BACKEND_CHARTS.map((chart) => byKey.get(name + ":" + chart.id));
        if (canvases.every(Boolean)) drawBackendCharts((b || {}).series, canvases);
      }
    }
    if (activeTab === "stats" && lastStatsHistory) {
      if (statsFlowView) statsFlowView.resizeAndDraw();
      drawStatsSeriesChart(lastStatsHistory);
    }
  }

  function switchTab(tab) {
    activeTab = tab;
    setHidden("overview-rgl-lock", tab !== "overview");
    setHidden("overview-rgl-reset", tab !== "overview");
    for (const btn of document.querySelectorAll(".tab[data-tab]")) {
      const active = btn.dataset.tab === tab;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-selected", active ? "true" : "false");
    }
    for (const panel of document.querySelectorAll(".tab-panel")) {
      const match = panel.id === "panel-" + tab;
      panel.classList.toggle("is-active", match);
      panel.hidden = !match;
    }
    if (window.location.hash !== "#" + tab) {
      try {
        history.replaceState(null, "", "#" + tab);
      } catch (e) {
        /* ignore */
      }
    }
    if (overviewFlowView) overviewFlowView.syncAnim();
    if (statsFlowView) statsFlowView.syncAnim();
    // Hidden tabs are never rebuilt, so bring this one up to date as it appears.
    if (document.hidden) dirty.add("tab");
    scheduleDraw("tab", () => {
      if (tab === "overview") {
        layoutOverviewGrid(false);
        if (!lastOverviewFlow && isDashboardAllowed()) pollOverviewFlow(false);
      }
      renderActiveTab();
      if (tab === "stats") {
        if (lastStatsHistory) {
          renderStatsTrafficFlow(lastStatsHistory);
          drawStatsSeriesChart(lastStatsHistory);
        }
        if (isDashboardAllowed()) pollStatsHistory(true);
      } else if (tab === "keys" && isSuKeysAllowed()) {
        pollKeys(true);
      }
    });
  }

  const rglItem = (i, x, y, w, h, minW, minH) => ({ i, x, y, w, h, minW, minH });

  const defaultRglLayouts = () => ({
    lg: [
      rglItem("gen", 0, 0, 6, 6, 3, 5), rglItem("pre", 6, 0, 6, 6, 3, 5),
      rglItem("flow", 0, 6, 12, 9, 6, 7),
      rglItem("mesh", 0, 15, 6, 9, 4, 6),
      rglItem("traffic", 0, 24, 6, 9, 4, 7), rglItem("requests", 6, 15, 6, 18, 4, 6),
    ],
    sm: [
      rglItem("gen", 0, 0, 6, 6, 3, 5), rglItem("pre", 0, 6, 6, 6, 3, 5),
      rglItem("flow", 0, 12, 6, 9, 4, 7),
      rglItem("requests", 0, 21, 6, 12, 3, 6),
      rglItem("mesh", 0, 33, 6, 9, 3, 6), rglItem("traffic", 0, 42, 6, 9, 3, 7),
    ],
  });

  const wideRequestsRglLayoutLg = () => [
    rglItem("gen", 0, 0, 6, 6, 3, 5), rglItem("pre", 6, 0, 6, 6, 3, 5),
    rglItem("flow", 0, 6, 12, 9, 6, 7),
    rglItem("requests", 0, 15, 12, 11, 4, 6),
    rglItem("mesh", 0, 26, 6, 9, 4, 6), rglItem("traffic", 6, 26, 6, 9, 4, 7),
  ];

  const rglApi = () =>
    (typeof window !== "undefined" && window.RGLCore) || (typeof globalThis !== "undefined" && globalThis.RGLCore) || null;

  function mergeSavedRglItem(def, saved) {
    if (!saved || !["x", "y", "w", "h"].every((k) => fin(saved[k]))) return Object.assign({}, def);
    return rglItem(def.i, Math.max(0, Math.round(saved.x)), Math.max(0, Math.round(saved.y)),
      Math.max(def.minW || 1, Math.round(saved.w)), Math.max(def.minH || 1, Math.round(saved.h)), def.minW, def.minH);
  }

  function loadStoredRglLayouts() {
    const defs = defaultRglLayouts();
    const raw = safeGetStorage(RGL_LAYOUTS_SLOT);
    if (!raw) return defs;
    try {
      const parsed = JSON.parse(raw);
      if (!parsed || typeof parsed !== "object") return defs;
      return Object.fromEntries(Object.entries(defs).map(([bp, list]) => {
        const saved = new Map((Array.isArray(parsed[bp]) ? parsed[bp] : [])
          .filter((s) => s && typeof s.i === "string").map((s) => [s.i, s]));
        return [bp, list.map((d) => mergeSavedRglItem(d, saved.get(d.i)))];
      }));
    } catch (e) {
      return defs;
    }
  }

  function saveRglLayouts() {
    if (rglLayouts) safeSetStorage(RGL_LAYOUTS_SLOT, JSON.stringify(rglLayouts));
  }

  function applyRglLock(locked) {
    rglLocked = Boolean(locked);
    safeSetStorage(RGL_LOCK_SLOT, rglLocked ? "1" : null);
    const grid = $("overview-rgl-grid");
    if (grid) grid.classList.toggle("is-locked", rglLocked);
    const btn = $("overview-rgl-lock");
    if (!btn) return;
    setPressed(btn, rglLocked);
    btn.setAttribute("title", rglLocked
      ? "Overview layout locked — click to unlock drag & resize"
      : "Overview layout unlocked — drag panel headers to move, corner to resize (click to lock)");
  }

  function getRglItemElements() {
    const grid = $("overview-rgl-grid");
    if (!grid) return new Map();
    const scoped = grid.querySelectorAll(".rgl-item[data-grid-id]");
    const nodes = scoped.length ? scoped : document.querySelectorAll(".rgl-item[data-grid-id]");
    return new Map(Array.from(nodes).filter((n) => n && n.dataset && n.dataset.gridId).map((n) => [n.dataset.gridId, n]));
  }

  function mergeVisibleBackIntoBp(bpLayout, visible) {
    const byId = new Map(visible.map((it) => [it.i, it]));
    return bpLayout.map((it) => (byId.has(it.i) ? Object.assign({}, it, byId.get(it.i)) : it));
  }

  function applyBoxStyle(node, pos) {
    if (!node || !pos) return;
    node.setAttribute("style",
      "width:" + Math.round(pos.width) + "px;height:" + Math.round(pos.height) + "px;" +
      "transform:translate3d(" + Math.round(pos.left) + "px," + Math.round(pos.top) + "px,0)");
  }

  function syncWideControls(panel, reqItem, reqPos, cols) {
    const isWide = Boolean(reqItem && ((cols >= 12 && reqItem.w >= 9) || (reqPos && reqPos.width >= 820)));
    if (panel) panel.classList.toggle("is-wide-panel", isWide);
    const btn = $("overview-req-wide-btn");
    if (!btn) return;
    const isFull = Boolean(reqItem && reqItem.w >= cols);
    setPressed(btn, isFull);
    btn.setAttribute("title", isFull ? "Return to side-by-side layout" : "Expand Live & Recent Requests full width");
  }

  function layoutOverviewGrid(redrawCharts, overrideActiveId, overrideBox) {
    const rgl = rglApi();
    const grid = $("overview-rgl-grid");
    if (!rgl || !grid) return null;
    if (!rglLayouts) rglLayouts = loadStoredRglLayouts();
    const width = Math.max(0, Math.round(grid.clientWidth || 0));
    if (width <= 0) return null;
    const bp = rgl.getBreakpointFromWidth(RGL_BREAKPOINTS, width);
    const cols = rgl.getColsFromBreakpoint(bp, RGL_COLS);
    rglActiveBp = bp;
    const itemsById = getRglItemElements();
    if (!rglLayouts[bp]) {
      rglLayouts[bp] = rgl.findOrGenerateResponsiveLayout(rglLayouts, RGL_BREAKPOINTS, bp, bp, cols, rgl.verticalCompactor);
    }
    const bpLayout = rglLayouts[bp];
    const visible = bpLayout.filter((item) => itemsById.get(item.i) && !itemsById.get(item.i).hidden)
      .map((item) => Object.assign({}, item));
    const validated = rgl.validateLayoutInput(visible, { cols });
    const compacted = rgl.verticalCompactor.compact(rgl.correctBounds(rgl.cloneLayout(validated), { cols }), cols);
    rglLayouts[bp] = mergeVisibleBackIntoBp(bpLayout, compacted);

    const posParams = {
      margin: RGL_MARGIN, containerPadding: RGL_PADDING, containerWidth: Math.max(320, width), cols,
      rowHeight: RGL_ROW_H, maxRows: Infinity,
    };
    const rows = rgl.bottom(compacted);
    const height = rows > 0 ? rows * RGL_ROW_H + Math.max(0, rows - 1) * RGL_MARGIN[1] + RGL_PADDING[1] * 2 : 320;
    const isMobileStack = width <= RGL_MOBILE_STACK_MAX_W;
    grid.classList.toggle("is-mobile-stack", isMobileStack);
    grid.classList.add("is-rgl-ready");
    if (isMobileStack) {
      grid.removeAttribute("style");
      for (const item of compacted) {
        const node = itemsById.get(item.i);
        if (node) node.removeAttribute("style");
      }
      syncWideControls(itemsById.get("requests"), null, null, cols);
      if (redrawCharts && activeTab === "overview") scheduleDraw("overviewCharts", redrawOverviewChartCanvasesOnly);
      return { bp, cols, posParams, compacted };
    }
    grid.setAttribute("style", "height:" + Math.round(height) + "px");

    let reqItem = null;
    let reqPos = null;
    for (const item of compacted) {
      const node = itemsById.get(item.i);
      if (!node) continue;
      const pos = rgl.calcGridItemPosition(posParams, item.x, item.y, item.w, item.h);
      applyBoxStyle(node, item.i === overrideActiveId && overrideBox ? overrideBox : pos);
      if (item.i === "requests") [reqItem, reqPos] = [item, pos];
    }
    syncWideControls(itemsById.get("requests"), reqItem, reqPos, cols);
    if (redrawCharts && activeTab === "overview") scheduleDraw("overviewCharts", redrawOverviewChartCanvasesOnly);
    return { bp, cols, posParams, compacted };
  }

  function toggleOverviewRequestsWide() {
    const rgl = rglApi();
    if (!rgl) return;
    if (!rglLayouts) rglLayouts = loadStoredRglLayouts();
    const cols = RGL_COLS[rglActiveBp] || 12;
    const current = rglLayouts[rglActiveBp] || defaultRglLayouts()[rglActiveBp] || defaultRglLayouts().lg;
    const item = rgl.getLayoutItem(current, "requests");
    const full = Boolean(item && item.w >= cols);
    if (rglActiveBp === "lg") rglLayouts.lg = full ? defaultRglLayouts().lg : wideRequestsRglLayoutLg();
    else if (item) {
      item.w = full ? Math.max(item.minW || 3, Math.floor(cols / 2)) : cols;
      item.x = 0;
    }
    saveRglLayouts();
    layoutOverviewGrid(true);
  }

  function resetOverviewGridLayout() {
    rglLayouts = defaultRglLayouts();
    saveRglLayouts();
    layoutOverviewGrid(true);
  }

  function startRglInteraction(kind, ev, itemEl) {
    if (rglLocked || rglInteracting) return;
    if (ev.button != null && ev.button !== 0) return;
    const rgl = rglApi();
    const id = itemEl && itemEl.dataset && itemEl.dataset.gridId;
    if (!rgl || !id) return;
    const state = layoutOverviewGrid(false);
    if (!state) return;
    const { bp, cols, posParams, compacted } = state;
    const startItem = rgl.getLayoutItem(compacted, id);
    if (!startItem) return;
    const grid = $("overview-rgl-grid");
    const placeholder = $("overview-rgl-placeholder");
    const posOf = (item) => rgl.calcGridItemPosition(posParams, item.x, item.y, item.w, item.h);
    const startPos = posOf(startItem);
    const { clientX: startX, clientY: startY } = ev;
    const activeCls = kind === "drag" ? "is-dragging" : "is-resizing";

    ev.preventDefault();
    rglInteracting = true;
    grid.classList.add("is-interacting");
    itemEl.classList.add(activeCls);
    if (placeholder) {
      placeholder.hidden = false;
      applyBoxStyle(placeholder, startPos);
    }
    let working = rgl.cloneLayout(compacted);
    let liveBox = Object.assign({}, startPos);

    const drag = (item, dx, dy, constraints) => {
      const left = Math.max(0, Math.min(posParams.containerWidth - startPos.width, startPos.left + dx));
      const top = Math.max(0, startPos.top + dy);
      liveBox = { left, top, width: startPos.width, height: startPos.height };
      const raw = rgl.calcXY(posParams, top, left, item.w, item.h);
      const c = rgl.applyPositionConstraints(rgl.defaultConstraints, item, raw.x, raw.y, constraints);
      const moved = rgl.moveElement(working, item, c.x, c.y, true, false, "vertical", cols, false);
      working = rgl.verticalCompactor.compact(moved, cols);
    };
    const resize = (item, dx, dy, constraints) => {
      const width = Math.max(120, startPos.width + dx);
      const height = Math.max(100, startPos.height + dy);
      liveBox = { left: startPos.left, top: startPos.top, width, height };
      const raw = rgl.calcWH(posParams, width, height, item.x, item.y, "se");
      const c = rgl.applySizeConstraints(rgl.defaultConstraints, item, raw.w, raw.h, "se", constraints);
      item.w = c.w;
      item.h = c.h;
      working = rgl.verticalCompactor.compact(rgl.correctBounds(working, { cols }), cols);
    };

    const onMove = (move) => {
      const item = rgl.getLayoutItem(working, id);
      if (!item) return;
      const constraints = {
        cols, maxRows: Infinity, containerWidth: posParams.containerWidth, containerHeight: 0,
        rowHeight: RGL_ROW_H, margin: RGL_MARGIN, layout: working,
      };
      (kind === "drag" ? drag : resize)(item, move.clientX - startX, move.clientY - startY, constraints);
      rglLayouts[bp] = mergeVisibleBackIntoBp(rglLayouts[bp], working);
      const updated = rgl.getLayoutItem(working, id);
      if (placeholder && updated) applyBoxStyle(placeholder, posOf(updated));
      layoutOverviewGrid(false, id, liveBox);
    };
    const onEnd = () => {
      window.removeEventListener("pointermove", onMove);
      window.removeEventListener("pointerup", onEnd);
      window.removeEventListener("pointercancel", onEnd);
      rglInteracting = false;
      grid.classList.remove("is-interacting");
      itemEl.classList.remove(activeCls);
      if (placeholder) placeholder.hidden = true;
      saveRglLayouts();
      layoutOverviewGrid(true);
    };
    on(window, "pointermove", onMove);
    on(window, "pointerup", onEnd);
    on(window, "pointercancel", onEnd);
  }

  function onGridPointerDown(ev) {
    const target = ev.target;
    const grid = $("overview-rgl-grid");
    if (rglLocked || (grid && grid.classList.contains("is-mobile-stack")) || !target || typeof target.closest !== "function") return;
    const resizeHandle = target.closest(".rgl-resize-handle");
    const handle = resizeHandle || target.closest(".rgl-drag-handle");
    if (!handle) return;
    if (!resizeHandle && target.closest("button, input, select, a, label, .seg-toggle, .follow-pill")) return;
    const itemEl = handle.closest(".rgl-item[data-grid-id]");
    if (itemEl) startRglInteraction(resizeHandle ? "resize" : "drag", ev, itemEl);
  }

  function initOverviewRglInteractions() {
    const grid = $("overview-rgl-grid");
    if (!grid) return;
    applyRglLock(rglLocked);
    layoutOverviewGrid(false);
    onId("overview-rgl-lock", "click", () => applyRglLock(!rglLocked));
    onId("overview-rgl-reset", "click", resetOverviewGridLayout);
    on(grid, "pointerdown", onGridPointerDown);
    if (typeof ResizeObserver !== "function") return;
    let timer = null;
    new ResizeObserver(() => {
      if (rglInteracting || activeTab !== "overview") return;
      if (timer) clearTimeout(timer);
      timer = setTimeout(() => layoutOverviewGrid(true), 40);
    }).observe(grid);
  }

  // ---- hover tooltips ----

  // describe(x) returns the tooltip text for a canvas x position, or null to hide it.
  function bindHover(canvasId, tipId, describe, onLeave) {
    const canvas = $(canvasId);
    const tip = $(tipId);
    if (!canvas || !tip) return;
    on(canvas, "mousemove", (ev) => {
      const text = describe(() => ev.clientX - canvas.getBoundingClientRect().left);
      if (text != null) tip.textContent = text;
      tip.hidden = text == null;
    });
    on(canvas, "mouseleave", () => {
      if (onLeave) onLeave();
      tip.hidden = true;
    });
  }

  function statsHoverText(getX) {
    const s = statsChartState;
    if (!s || !s.series.length) return null;
    const b = s.series[Math.floor((getX() - s.padL) / s.step)];
    if (!b) return null;
    const parts = [
      fmtBucketAxisLabel(b.ts, s.window),
      fmtInt(b.requests || 0) + " reqs",
      "cached " + fmtTokCompact(b.cached_tokens || 0),
      "uncached " + fmtTokCompact(b.uncached_tokens || 0),
      "out " + fmtTokCompact(b.completion_tokens || 0),
    ];
    if (s.isFiltered && b.attributed_active_wh != null) parts.push("~" + fmtEnergy(b.attributed_active_wh));
    else if (!s.isFiltered && b.avg_watts != null) parts.push(Math.round(b.avg_watts) + "W");
    return parts.join(" · ");
  }

  function nearest(list, distance, limit) {
    let best = -1;
    let bestDist = limit;
    list.forEach((item, i) => {
      const d = distance(item);
      if (d < bestDist) [best, bestDist] = [i, d];
    });
    return best;
  }

  function genHoverText(getX) {
    const s = genChartState;
    if (!s || !s.aggPts.length) return null;
    const x = getX();
    if (x < s.padL || x > s.padL + s.plotW) return null;
    const target = s.plotStart + ((x - s.padL) / s.plotW) * s.spanS;
    const best = s.aggPts[nearest(s.aggPts, (p) => Math.abs(p.t - target), Infinity)];
    if (!best) return null;
    const parts = [fmtClock(best.t), best.v.toFixed(1) + " tok/s"];
    if (s.mode === "node" && best.byNode) {
      const nodes = Object.entries(best.byNode).sort((a, b) => a[0].localeCompare(b[0]));
      parts.push(...nodes.map(([k, v]) => k + " " + v.toFixed(1)));
    }
    return parts.join(" · ");
  }

  function hoverPrompt(idx) {
    if (idx === promptHoverIdx) return;
    promptHoverIdx = idx;
    renderPromptSpeedChart();
  }

  function promptHoverText(getX) {
    const s = promptChartState;
    if (!s || !s.screenPts.length) return null;
    const x = getX();
    const idx = nearest(s.screenPts, (p) => Math.abs(p.x - x), 18);
    hoverPrompt(idx);
    if (idx < 0) return null;
    const p = promptChartState.screenPts[idx].pt;
    return [
      fmtClock(p.t), p.node, p.model || null, fmtInt(Math.round(p.tps)) + " tok/s",
      p.uncached > 0 ? fmtTokCompact(p.uncached) + " new" : null,
      p.ttftMs != null ? fmtMs(p.ttftMs) + " TTFT" : null,
    ].filter(Boolean).join(" · ");
  }

  // ---- events ----

  function onSessionFocus(inp) {
    if (statsFilter.session && inp.value && inp.value.includes(" · ")) {
      inp.value = statsFilter.session;
      if (typeof inp.select === "function") inp.select();
    }
    statsSessionComboIdx = -1;
    renderSessionComboList(inp.value);
  }

  function onSessionInput(inp) {
    statsSessionComboIdx = 0;
    renderSessionComboList(inp.value);
    if (inp.value.trim() || !statsFilter.session) return;
    setHidden("stats-session-clear", true);
    setFilter({ session: "" });
  }

  function onRateChange(inp) {
    const raw = inp.value.trim();
    const val = Number(raw);
    if (raw === "") {
      statsCustomRate = null;
      safeSetStorage(STATS_RATE_SLOT, null);
    } else if (fin(val) && val >= 0 && val <= 5) {
      statsCustomRate = val;
      safeSetStorage(STATS_RATE_SLOT, String(val));
    }
    renderStatsHistory(lastStatsHistory);
  }

  async function reloadAfterKeyChange(value) {
    saveKey(value);
    showKeyDrawer(false);
    showCreatedSecret("");
    setKeysError(null);
    const ok = await fetchAuthMe();
    if (!ok) return;
    refresh(pollStats, pollBackends, pollRequests, pollDisplay);
    if (activeTab === "stats") pollStatsHistory(true);
    if (activeTab === "keys" && isSuKeysAllowed()) pollKeys(true);
  }

  function onKeySubmit(ev) {
    ev.preventDefault();
    const inp = $("key-input");
    const val = inp ? inp.value.trim() : "";
    if (inp) inp.value = "";
    reloadAfterKeyChange(val || null);
  }

  function onAuthGateSubmit(ev) {
    ev.preventDefault();
    const inp = $("auth-gate-input");
    const val = inp ? inp.value.trim() : "";
    if (inp) inp.value = "";
    reloadAfterKeyChange(val || null);
  }

  // Delegated click on a container: run fn with the closest matching element's data value.
  function onPick(id, selector, key, fn) {
    onId(id, "click", (ev) => {
      const hit = ev.target && typeof ev.target.closest === "function" ? ev.target.closest(selector) : null;
      if (hit && hit.dataset[key]) fn(hit.dataset[key]);
    });
  }

  function initEvents() {
    for (const btn of document.querySelectorAll(".tab[data-tab]")) on(btn, "click", () => switchTab(btn.dataset.tab));
    for (const btn of document.querySelectorAll(".stats-subtab[data-entity-tab]")) {
      on(btn, "click", () => {
        statsEntityTab = btn.dataset.entityTab;
        statsEntityTabPinned = true;
        renderStatsHistory(lastStatsHistory);
      });
    }
    const clicks = {
      "theme-toggle": cycleTheme,
      "refresh-btn": pollAll,
      "key-btn": () => showKeyDrawer($("key-drawer") ? $("key-drawer").hidden : true),
      "req-key-prompt-btn": () => showKeyDrawer(true),
      "key-cancel": () => showKeyDrawer(false),
      "key-clear": () => reloadAfterKeyChange(null),
      "auth-gate-clear": () => reloadAfterKeyChange(null),
      "keys-copy-btn": copyCreatedSecret,
      "keys-dismiss-btn": () => showCreatedSecret(""),
      "display-auto-btn": () => selectLayout("auto"),
      "display-mirror-btn": toggleMirror,
      "overview-mirror-btn": toggleMirror,
      "stats-session-clear": () => applySessionFilter(""),
      "stats-filter-clear": clearStatsFilters,
      "overview-req-wide-btn": toggleOverviewRequestsWide,
    };
    for (const [id, fn] of Object.entries(clicks)) onId(id, "click", fn);
    onId("key-form", "submit", onKeySubmit);
    onId("auth-gate-form", "submit", onAuthGateSubmit);
    onId("keys-create-form", "submit", createKey);
    onPick("overview-pixo-modes", ".pixo-glyph-btn[data-layout]", "layout", selectLayout);
    onPick("display-gallery", ".gallery-tile[data-layout]", "layout", selectLayout);
    onPick("stats-window-group", ".stats-win-btn[data-window]", "window", setStatsWindow);
    onPick("overview-gen-mode", ".seg-btn[data-gen-mode]", "genMode", (mode) => {
      if (mode !== "aggregate" && mode !== "node") return;
      genSpeedMode = mode;
      renderGenSpeedChart();
    });
    onPick("overview-flow-window", ".seg-btn[data-flow-win]", "flowWin", setOverviewFlowWindow);
    onPick("overview-flow-metric", ".seg-btn[data-flow-metric]", "flowMetric", (metric) => {
      setFlowMetricToggle("overview-flow-metric", metric, overviewFlowView, (m) => { overviewFlowMetric = m; });
    });
    onPick("stats-flow-metric", ".seg-btn[data-flow-metric]", "flowMetric", (metric) => {
      setFlowMetricToggle("stats-flow-metric", metric, statsFlowView, (m) => { statsFlowMetric = m; });
    });

    overviewFlowView = createTrafficFlowView({
      tab: "overview",
      canvasId: "overview-flow-canvas",
      stageId: "overview-flow-stage",
      tipId: "overview-flow-tip",
      emptyId: "overview-flow-empty",
      subId: "overview-flow-sub",
      liveId: "overview-flow-live",
      defaultMetric: overviewFlowMetric,
      defaultHeight: 280,
      windowLabel: () => overviewFlowWindow,
    });
    overviewFlowView.bindEvents();

    statsFlowView = createTrafficFlowView({
      tab: "stats",
      canvasId: "stats-flow-canvas",
      stageId: "stats-flow-stage",
      tipId: "stats-flow-tip",
      emptyId: "stats-flow-empty",
      subId: "stats-flow-sub",
      liveId: "stats-flow-live",
      defaultMetric: statsFlowMetric,
      defaultHeight: 330,
      windowLabel: () => String((lastStatsHistory && lastStatsHistory.window) || statsWindow),
      onNodeClick(node) {
        if (node.col === 0 && node.apiKeyId) {
          setFilter({ apiKeyId: statsFilter.apiKeyId === node.apiKeyId ? "" : node.apiKeyId });
        } else if (node.col === 1 && node.routeKind === "swarm") {
          setFilter(Object.assign({ swarm: statsFilter.swarm === node.raw ? "" : node.raw }, NO_MEMBER));
        } else if (node.col === 3 && node.rawModel) {
          setFilter({ model: statsFilter.model === node.rawModel ? "" : node.rawModel, modelMissing: false });
        }
      },
    });
    statsFlowView.bindEvents();

    if (typeof document !== "undefined" && typeof document.addEventListener === "function") {
      document.addEventListener("keydown", (ev) => {
        if (ev && ev.key === "Escape" && overviewFlowView) overviewFlowView.clearPin();
      });
    }

    const model = $("stats-filter-model");
    on(model, "change", () => setFilter(decodeModelOption(model.value)));
    const swarm = $("stats-filter-swarm");
    on(swarm, "change", () => setFilter(Object.assign({ swarm: swarm.value }, NO_MEMBER)));
    const statsKey = $("stats-filter-key");
    on(statsKey, "change", () => setFilter({ apiKeyId: statsKey.value }));
    const reqKey = $("req-filter-key");
    on(reqKey, "change", () => setRequestsKeyFilter(reqKey.value));
    const session = $("stats-filter-session");
    on(session, "focus", () => onSessionFocus(session));
    on(session, "input", () => onSessionInput(session));
    on(session, "keydown", (ev) => onSessionKey(session, ev));
    on(session, "blur", closeSessionCombo);
    const rate = $("stats-rate-input");
    on(rate, "change", () => onRateChange(rate));
    const search = $("stats-entity-search");
    on(search, "input", () => {
      statsEntitySearch = search.value;
      redrawEntities();
    });

    bindHover("stats-series-canvas", "stats-chart-hover", statsHoverText);
    bindHover("overview-gen-canvas", "overview-gen-hover", genHoverText);
    bindHover("overview-pre-canvas", "overview-pre-hover", promptHoverText, () => hoverPrompt(-1));
    initOverviewRglInteractions();
    on(window, "resize", redrawVisibleCanvases);
  }

  // ---- lifecycle ----

  function pollAll() {
    if (!isDashboardAllowed()) return Promise.resolve();
    if (activeTab === "overview") pollOverviewFlow(false);
    if (activeTab === "stats") pollStatsHistory(false);
    if (activeTab === "keys" && isSuKeysAllowed()) pollKeys(false);
    return refresh(pollStats, pollBackends, pollRequests, pollDisplay);
  }

  function startPollTimer() {
    if (pollTimerId != null) return;
    pollTimerId = setInterval(onPollTick, POLL_MS);
  }

  function stopPollTimer() {
    if (pollTimerId == null) return;
    clearInterval(pollTimerId);
    pollTimerId = null;
  }

  function onPollTick() {
    if (document.hidden || !isDashboardAllowed()) return undefined;
    if (telemetryDirty) {
      telemetryDirty = false;
      guarded("telemetry history", recordTelemetry);
      dirty.add("telemetry");
    }
    statsPollCounter += 1;
    if (activeTab === "overview" && statsPollCounter % 3 === 0) pollOverviewFlow(false);
    if (activeTab === "stats" && statsPollCounter % 3 === 0) pollStatsHistory(false);
    return refresh(pollStats, pollBackends, pollRequests, pollDisplay);
  }

  if (typeof document !== "undefined" && typeof document.addEventListener === "function") {
    document.addEventListener("visibilitychange", () => {
      if (document.hidden) {
        cancelFollowUpPolls();
        cancelScheduledDraws();
        if (overviewFlowView) overviewFlowView.stopAnim();
        if (statsFlowView) statsFlowView.stopAnim();
      } else if (isDashboardAllowed()) {
        pollAll();
        scheduleDraw("tab", redrawVisibleCanvases);
        if (overviewFlowView) overviewFlowView.syncAnim();
        if (statsFlowView) statsFlowView.syncAnim();
      }
    });
  }
  if (typeof window !== "undefined" && typeof window.addEventListener === "function") {
    window.addEventListener("pagehide", () => {
      stopPollTimer();
      cancelFollowUpPolls();
      cancelScheduledDraws();
      if (overviewFlowView) overviewFlowView.stopAnim();
      if (statsFlowView) statsFlowView.stopAnim();
    });
    window.addEventListener("pageshow", () => {
      if (!document.hidden && isDashboardAllowed()) {
        startPollTimer();
        pollAll();
        if (overviewFlowView) overviewFlowView.syncAnim();
        if (statsFlowView) statsFlowView.syncAnim();
      }
    });
  }

  loadPreferences();
  applyTheme(memTheme);
  updateKeyButton();
  initEvents();
  const initialHash = (window.location.hash || "").replace(/^#/, "");
  switchTab(VALID_TABS.includes(initialHash) ? initialHash : "overview");
  fetchAuthMe().then((ok) => {
    if (ok) pollAll();
  });
  startPollTimer();
})();
