(function () {
  "use strict";

  const ROUTES = {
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

  const POLL_MS = 3000;
  const FETCH_TIMEOUT_MS = 8000;
  const KEY_SLOT = "mlx-router-key";
  const THEME_SLOT = "mlx-router-theme";
  const STATS_WIN_SLOT = "mlx-router-stats-window";
  const STATS_RATE_SLOT = "mlx-router-kwh-rate";
  const RGL_LAYOUTS_SLOT = "mlx-router-rgl-layouts-v1";
  const RGL_LOCK_SLOT = "mlx-router-rgl-locked";
  const LEASE_OWNER_SLOT = "mlx-router-lease-owner";
  const DEFAULT_LAYOUTS = ["rows", "cols", "quad", "spark", "focus"];
  const STATS_WINDOWS = ["5m", "15m", "1h", "8h", "1d", "7d", "30d", "90d", "365d", "lifetime"];

  const CHIP_PALETTE = [
    "#00c8ff", "#00e178", "#ffbe28", "#c77dff",
    "#ff6452", "#95adff", "#38bdf8", "#f472b6",
    "#a3e635", "#fb923c", "#2dd4bf", "#e879f9",
  ];

  let memKey = null;
  let memTheme = "auto";
  let activeTab = "overview";
  let lastStats = null;
  let lastBackends = null;
  let lastRequests = null;
  let lastDisplay = null;
  let lastRdmaPortsSig = "";
  let lastStatsHistory = null;
  let statsWindow = "7d";
  const statsFilter = { model: "", modelMissing: false, swarm: "", member: "", memberMissing: false, session: "" };
  let statsEntityTab = "swarms";
  let statsEntityTabPinned = false;
  let statsEntitySearch = "";
  const statsExpandedSwarms = new Set();
  let statsCustomRate = null;
  let statsHistorySeq = 0;
  let statsPollCounter = 0;
  let statsChartState = null;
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
  let telemetryDirty = false;
  let frameTick = 0;
  let pendingClusterMode = null;
  let clusterModeErr = null;
  let leaseFormNode = null;
  let leaseOwnerDraft = "";
  let leaseDurationDraft = "3600";
  function leaseKey(lay) {
    return {
      holder: lay && lay.holder != null ? lay.holder : null,
      start: lay && lay.start != null ? lay.start : null,
      cmd: lay && lay.cmd != null ? lay.cmd : null,
    };
  }

  const pendingLeaseNodes = new Map();
  const returningLeaseNodes = new Map();
  const leaseErrors = new Map();

  const openTails = new Map();
  const convLabelCache = new Map();
  const sourceErrors = new Map();
  const pendingDraws = new Map();
  let drawRafId = null;
  let pollTimerId = null;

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
  const clusterHist = {
    gpu: [],
    cpu: [],
    mem: [],
    watts: [],
    dec: [],
    pre: [],
  };
  const busy = {
    stats: false,
    statsHistory: false,
    backends: false,
    requests: false,
    display: false,
  };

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
    let wroteLocal = false;
    try {
      if (window.localStorage) {
        if (value == null || value === "") {
          window.localStorage.removeItem(slot);
        } else {
          window.localStorage.setItem(slot, value);
        }
        wroteLocal = true;
      }
    } catch (e) {
      /* localStorage unavailable; fall back to sessionStorage */
    }
    try {
      if (value == null || value === "") {
        window.sessionStorage.removeItem(slot);
      } else if (!wroteLocal) {
        window.sessionStorage.setItem(slot, value);
      }
    } catch (e) {
      /* sessionStorage unavailable; keep tab-memory fallback */
    }
  }

  memKey = safeGetStorage(KEY_SLOT);
  const storedTheme = safeGetStorage(THEME_SLOT);
  if (storedTheme === "light" || storedTheme === "dark" || storedTheme === "auto") {
    memTheme = storedTheme;
  }
  const storedStatsWin = safeGetStorage(STATS_WIN_SLOT);
  if (storedStatsWin && STATS_WINDOWS.includes(storedStatsWin)) {
    statsWindow = storedStatsWin;
  }
  const storedRateRaw = safeGetStorage(STATS_RATE_SLOT);
  if (storedRateRaw != null && storedRateRaw !== "") {
    const parsedRate = Number(storedRateRaw);
    if (Number.isFinite(parsedRate) && parsedRate >= 0 && parsedRate <= 5) {
      statsCustomRate = parsedRate;
    }
  }
  if (safeGetStorage(RGL_LOCK_SLOT) === "1") {
    rglLocked = true;
  }

  const RGL_BREAKPOINTS = { lg: 1080, sm: 0 };
  const RGL_COLS = { lg: 12, sm: 6 };
  const RGL_ROW_H = 28;
  const RGL_MARGIN = [18, 18];
  const RGL_PADDING = [0, 0];

  function defaultRglLayouts() {
    return {
      lg: [
        { i: "gen", x: 0, y: 0, w: 6, h: 6, minW: 3, minH: 5 },
        { i: "pre", x: 6, y: 0, w: 6, h: 6, minW: 3, minH: 5 },
        { i: "mesh", x: 0, y: 6, w: 6, h: 9, minW: 4, minH: 6 },
        { i: "traffic", x: 0, y: 15, w: 6, h: 9, minW: 4, minH: 7 },
        { i: "requests", x: 6, y: 6, w: 6, h: 18, minW: 4, minH: 6 },
      ],
      sm: [
        { i: "gen", x: 0, y: 0, w: 6, h: 6, minW: 3, minH: 5 },
        { i: "pre", x: 0, y: 6, w: 6, h: 6, minW: 3, minH: 5 },
        { i: "requests", x: 0, y: 12, w: 6, h: 12, minW: 3, minH: 6 },
        { i: "mesh", x: 0, y: 24, w: 6, h: 9, minW: 3, minH: 6 },
        { i: "traffic", x: 0, y: 33, w: 6, h: 9, minW: 3, minH: 7 },
      ],
    };
  }

  function wideRequestsRglLayoutLg() {
    return [
      { i: "gen", x: 0, y: 0, w: 6, h: 6, minW: 3, minH: 5 },
      { i: "pre", x: 6, y: 0, w: 6, h: 6, minW: 3, minH: 5 },
      { i: "requests", x: 0, y: 6, w: 12, h: 11, minW: 4, minH: 6 },
      { i: "mesh", x: 0, y: 17, w: 6, h: 9, minW: 4, minH: 6 },
      { i: "traffic", x: 6, y: 17, w: 6, h: 9, minW: 4, minH: 7 },
    ];
  }

  function rglApi() {
    return (typeof window !== "undefined" && window.RGLCore) || (typeof globalThis !== "undefined" && globalThis.RGLCore) || null;
  }

  function loadStoredRglLayouts() {
    const defs = defaultRglLayouts();
    const raw = safeGetStorage(RGL_LAYOUTS_SLOT);
    if (!raw) return defs;
    try {
      const parsed = JSON.parse(raw);
      if (!parsed || typeof parsed !== "object") return defs;
      const merged = {};
      for (const bp of Object.keys(defs)) {
        const defList = defs[bp];
        const savedList = Array.isArray(parsed[bp]) ? parsed[bp] : null;
        if (!savedList) {
          merged[bp] = defList.map((it) => Object.assign({}, it));
          continue;
        }
        const byId = new Map();
        for (const s of savedList) {
          if (s && typeof s.i === "string") byId.set(s.i, s);
        }
        merged[bp] = defList.map((d) => {
          const s = byId.get(d.i);
          if (!s || !Number.isFinite(s.x) || !Number.isFinite(s.y) || !Number.isFinite(s.w) || !Number.isFinite(s.h)) {
            return Object.assign({}, d);
          }
          return {
            i: d.i,
            x: Math.max(0, Math.round(s.x)),
            y: Math.max(0, Math.round(s.y)),
            w: Math.max(d.minW || 1, Math.round(s.w)),
            h: Math.max(d.minH || 1, Math.round(s.h)),
            minW: d.minW,
            minH: d.minH,
          };
        });
      }
      return merged;
    } catch (e) {
      return defs;
    }
  }

  function saveRglLayouts() {
    if (!rglLayouts) return;
    try {
      safeSetStorage(RGL_LAYOUTS_SLOT, JSON.stringify(rglLayouts));
    } catch (e) {
      /* ignore */
    }
  }

  function applyRglLock(locked) {
    rglLocked = Boolean(locked);
    safeSetStorage(RGL_LOCK_SLOT, rglLocked ? "1" : null);
    const grid = document.getElementById("overview-rgl-grid");
    if (grid) grid.classList.toggle("is-locked", rglLocked);
    const btn = document.getElementById("overview-rgl-lock");
    if (btn) {
      btn.classList.toggle("is-active", rglLocked);
      btn.setAttribute("aria-pressed", rglLocked ? "true" : "false");
      btn.setAttribute("title", rglLocked ? "Overview layout locked — click to unlock drag & resize" : "Overview layout unlocked — drag panel headers to move, corner to resize (click to lock)");
    }
  }

  function getRglItemElements() {
    const grid = document.getElementById("overview-rgl-grid");
    if (!grid) return new Map();
    const map = new Map();
    const nodes = grid.querySelectorAll(".rgl-item[data-grid-id]");
    const list = nodes.length ? nodes : document.querySelectorAll(".rgl-item[data-grid-id]");
    for (const n of list) {
      if (n && n.dataset && n.dataset.gridId) map.set(n.dataset.gridId, n);
    }
    return map;
  }

  function getRglPositionParams(width, cols) {
    return {
      margin: RGL_MARGIN,
      containerPadding: RGL_PADDING,
      containerWidth: Math.max(320, width),
      cols,
      rowHeight: RGL_ROW_H,
      maxRows: Infinity,
    };
  }

  function mergeVisibleBackIntoBp(bpLayout, visibleCompact) {
    const byId = new Map();
    for (const it of visibleCompact) byId.set(it.i, it);
    return bpLayout.map((it) => (byId.has(it.i) ? Object.assign({}, it, byId.get(it.i)) : it));
  }

  function applyBoxStyle(node, pos) {
    if (!node || !pos) return;
    const styleStr =
      "width:" + Math.round(pos.width) + "px;" +
      "height:" + Math.round(pos.height) + "px;" +
      "transform:translate3d(" + Math.round(pos.left) + "px," + Math.round(pos.top) + "px,0)";
    node.setAttribute("style", styleStr);
  }

  function layoutOverviewGrid(redrawCharts, overrideActiveId, overrideBox) {
    const rgl = rglApi();
    const grid = document.getElementById("overview-rgl-grid");
    if (!rgl || !grid) return null;
    if (!rglLayouts) rglLayouts = loadStoredRglLayouts();

    const width = Math.max(0, Math.round(grid.clientWidth || 0));
    if (width <= 0) return null;

    const bp = rgl.getBreakpointFromWidth(RGL_BREAKPOINTS, width);
    const cols = rgl.getColsFromBreakpoint(bp, RGL_COLS);
    rglActiveBp = bp;

    const itemsById = getRglItemElements();
    let bpLayout = rglLayouts[bp];
    if (!bpLayout) {
      bpLayout = rgl.findOrGenerateResponsiveLayout(rglLayouts, RGL_BREAKPOINTS, bp, bp, cols, rgl.verticalCompactor);
      rglLayouts[bp] = bpLayout;
    }

    const visibleRaw = [];
    for (const item of bpLayout) {
      const node = itemsById.get(item.i);
      if (node && !node.hidden) {
        visibleRaw.push(Object.assign({}, item));
      }
    }
    const validated = rgl.validateLayoutInput(visibleRaw, { cols });
    const bounded = rgl.correctBounds(rgl.cloneLayout(validated), { cols });
    const compacted = rgl.verticalCompactor.compact(bounded, cols);
    rglLayouts[bp] = mergeVisibleBackIntoBp(bpLayout, compacted);

    const posParams = getRglPositionParams(width, cols);
    const totalRows = rgl.bottom(compacted);
    const containerH = totalRows > 0
      ? (totalRows * RGL_ROW_H + Math.max(0, totalRows - 1) * RGL_MARGIN[1] + RGL_PADDING[1] * 2)
      : 320;
    grid.classList.add("is-rgl-ready");
    grid.setAttribute("style", "height:" + Math.round(containerH) + "px");

    let reqItem = null;
    let reqPos = null;
    for (const item of compacted) {
      const node = itemsById.get(item.i);
      if (!node) continue;
      const pos = rgl.calcGridItemPosition(posParams, item.x, item.y, item.w, item.h);
      if (item.i === overrideActiveId && overrideBox) {
        applyBoxStyle(node, overrideBox);
      } else {
        applyBoxStyle(node, pos);
      }
      if (item.i === "requests") {
        reqItem = item;
        reqPos = pos;
      }
    }

    const reqPanel = itemsById.get("requests");
    const isWide = Boolean(reqItem && ((cols >= 12 && reqItem.w >= 9) || (reqPos && reqPos.width >= 820)));
    if (reqPanel) reqPanel.classList.toggle("is-wide-panel", isWide);
    const wideBtn = document.getElementById("overview-req-wide-btn");
    if (wideBtn) {
      const isFull = Boolean(reqItem && reqItem.w >= cols);
      wideBtn.classList.toggle("is-active", isFull);
      wideBtn.setAttribute("aria-pressed", isFull ? "true" : "false");
      wideBtn.setAttribute("title", isFull ? "Return to side-by-side layout" : "Expand Live & Recent Requests full width");
    }

    if (redrawCharts && activeTab === "overview") {
      scheduleDraw("overviewCharts", () => redrawOverviewChartCanvasesOnly());
    }
    return { bp, cols, posParams, compacted };
  }

  function toggleOverviewRequestsWide() {
    const rgl = rglApi();
    if (!rgl) return;
    if (!rglLayouts) rglLayouts = loadStoredRglLayouts();
    const cols = RGL_COLS[rglActiveBp] || 12;
    const curLayout = rglLayouts[rglActiveBp] || defaultRglLayouts()[rglActiveBp] || defaultRglLayouts().lg;
    const reqItem = rgl.getLayoutItem(curLayout, "requests");
    const currentlyFull = Boolean(reqItem && reqItem.w >= cols);
    if (rglActiveBp === "lg") {
      rglLayouts.lg = currentlyFull ? defaultRglLayouts().lg : wideRequestsRglLayoutLg();
    } else if (reqItem) {
      reqItem.w = currentlyFull ? Math.max(reqItem.minW || 3, Math.floor(cols / 2)) : cols;
      reqItem.x = 0;
    }
    saveRglLayouts();
    layoutOverviewGrid(true);
  }

  function resetOverviewGridLayout() {
    rglLayouts = defaultRglLayouts();
    saveRglLayouts();
    layoutOverviewGrid(true);
  }

  function initOverviewRglInteractions() {
    const grid = document.getElementById("overview-rgl-grid");
    const placeholder = document.getElementById("overview-rgl-placeholder");
    if (!grid) return;

    applyRglLock(rglLocked);
    layoutOverviewGrid(false);

    const lockBtn = document.getElementById("overview-rgl-lock");
    if (lockBtn) {
      lockBtn.addEventListener("click", () => applyRglLock(!rglLocked));
    }
    const resetBtn = document.getElementById("overview-rgl-reset");
    if (resetBtn) {
      resetBtn.addEventListener("click", resetOverviewGridLayout);
    }

    const startInteraction = (kind, ev, itemEl) => {
      if (rglLocked || rglInteracting) return;
      if (ev.button != null && ev.button !== 0) return;
      const rgl = rglApi();
      if (!rgl) return;
      const id = itemEl && itemEl.dataset && itemEl.dataset.gridId;
      if (!id) return;

      const state = layoutOverviewGrid(false);
      if (!state) return;
      const { bp, cols, posParams, compacted } = state;
      const startItem = rgl.getLayoutItem(compacted, id);
      if (!startItem) return;
      const startPos = rgl.calcGridItemPosition(posParams, startItem.x, startItem.y, startItem.w, startItem.h);
      const startClientX = ev.clientX;
      const startClientY = ev.clientY;

      ev.preventDefault();
      rglInteracting = true;
      grid.classList.add("is-interacting");
      itemEl.classList.add(kind === "drag" ? "is-dragging" : "is-resizing");
      if (placeholder) {
        placeholder.hidden = false;
        applyBoxStyle(placeholder, startPos);
      }

      let working = rgl.cloneLayout(compacted);
      let lastLiveBox = Object.assign({}, startPos);

      const onMove = (moveEv) => {
        const dx = moveEv.clientX - startClientX;
        const dy = moveEv.clientY - startClientY;
        const curItem = rgl.getLayoutItem(working, id);
        if (!curItem) return;
        const constraintCtx = {
          cols,
          maxRows: Infinity,
          containerWidth: posParams.containerWidth,
          containerHeight: 0,
          rowHeight: RGL_ROW_H,
          margin: RGL_MARGIN,
          layout: working,
        };

        if (kind === "drag") {
          const liveLeft = Math.max(0, Math.min(posParams.containerWidth - startPos.width, startPos.left + dx));
          const liveTop = Math.max(0, startPos.top + dy);
          lastLiveBox = { left: liveLeft, top: liveTop, width: startPos.width, height: startPos.height };
          const rawXY = rgl.calcXY(posParams, liveTop, liveLeft, curItem.w, curItem.h);
          const constrained = rgl.applyPositionConstraints(rgl.defaultConstraints, curItem, rawXY.x, rawXY.y, constraintCtx);
          const moved = rgl.moveElement(working, curItem, constrained.x, constrained.y, true, false, "vertical", cols, false);
          working = rgl.verticalCompactor.compact(moved, cols);
        } else {
          const liveW = Math.max(120, startPos.width + dx);
          const liveH = Math.max(100, startPos.height + dy);
          lastLiveBox = { left: startPos.left, top: startPos.top, width: liveW, height: liveH };
          const rawWH = rgl.calcWH(posParams, liveW, liveH, curItem.x, curItem.y, "se");
          const constrained = rgl.applySizeConstraints(rgl.defaultConstraints, curItem, rawWH.w, rawWH.h, "se", constraintCtx);
          curItem.w = constrained.w;
          curItem.h = constrained.h;
          const bounded = rgl.correctBounds(working, { cols });
          working = rgl.verticalCompactor.compact(bounded, cols);
        }

        rglLayouts[bp] = mergeVisibleBackIntoBp(rglLayouts[bp], working);
        const updatedItem = rgl.getLayoutItem(working, id);
        if (placeholder && updatedItem) {
          const snapPos = rgl.calcGridItemPosition(posParams, updatedItem.x, updatedItem.y, updatedItem.w, updatedItem.h);
          applyBoxStyle(placeholder, snapPos);
        }
        layoutOverviewGrid(false, id, lastLiveBox);
      };

      const onEnd = () => {
        window.removeEventListener("pointermove", onMove);
        window.removeEventListener("pointerup", onEnd);
        window.removeEventListener("pointercancel", onEnd);
        rglInteracting = false;
        grid.classList.remove("is-interacting");
        itemEl.classList.remove("is-dragging");
        itemEl.classList.remove("is-resizing");
        if (placeholder) placeholder.hidden = true;
        saveRglLayouts();
        layoutOverviewGrid(true);
      };

      window.addEventListener("pointermove", onMove);
      window.addEventListener("pointerup", onEnd);
      window.addEventListener("pointercancel", onEnd);
    };

    grid.addEventListener("pointerdown", (ev) => {
      if (rglLocked) return;
      const target = ev.target;
      if (!target || typeof target.closest !== "function") return;
      const resizeHandle = target.closest(".rgl-resize-handle");
      if (resizeHandle) {
        const itemEl = resizeHandle.closest(".rgl-item[data-grid-id]");
        if (itemEl) startInteraction("resize", ev, itemEl);
        return;
      }
      const dragHandle = target.closest(".rgl-drag-handle");
      if (dragHandle) {
        if (target.closest("button, input, select, a, label, .seg-toggle, .follow-pill")) return;
        const itemEl = dragHandle.closest(".rgl-item[data-grid-id]");
        if (itemEl) startInteraction("drag", ev, itemEl);
      }
    });

    if (typeof ResizeObserver === "function") {
      let roTimer = null;
      const ro = new ResizeObserver(() => {
        if (rglInteracting || activeTab !== "overview") return;
        if (roTimer) clearTimeout(roTimer);
        roTimer = setTimeout(() => layoutOverviewGrid(true), 40);
      });
      ro.observe(grid);
    }
  }

  function loadKey() {
    return memKey;
  }

  function saveKey(value) {
    memKey = value || null;
    safeSetStorage(KEY_SLOT, memKey);
    updateKeyButton();
  }

  function authHeaders() {
    const k = loadKey();
    return k ? { Authorization: "Bearer " + k } : {};
  }

  function updateKeyButton() {
    const btn = document.getElementById("key-btn");
    const dot = document.getElementById("key-dot");
    const hasKey = Boolean(loadKey());
    if (btn) btn.title = hasKey ? "Router API key (set)" : "Configure router API key";
    if (dot) dot.hidden = !hasKey;
  }

  function applyTheme(mode) {
    memTheme = mode;
    safeSetStorage(THEME_SLOT, mode);
    const root = document.documentElement;
    if (mode === "light" || mode === "dark") {
      root.setAttribute("data-theme", mode);
    } else {
      root.removeAttribute("data-theme");
    }
    const label = mode === "light" ? "Light" : mode === "dark" ? "Dark" : "Auto";
    const btn = document.getElementById("theme-toggle");
    if (btn) btn.title = "Theme: " + label;
    const sr = document.getElementById("theme-toggle-text");
    if (sr) sr.textContent = "Theme: " + label;
    redrawVisibleCanvases();
  }

  function cycleTheme() {
    const order = ["auto", "light", "dark"];
    const next = order[(order.indexOf(memTheme) + 1) % order.length];
    applyTheme(next);
  }

  function el(tag, attrs, children) {
    const node = document.createElement(tag);
    if (attrs) {
      for (const [k, v] of Object.entries(attrs)) {
        if (v == null || v === false) continue;
        if (k === "className") node.className = v;
        else if (k === "textContent") node.textContent = String(v);
        else if (k === "dataset") {
          for (const [dk, dv] of Object.entries(v)) {
            node.dataset[dk] = String(dv);
          }
        } else if (k === "open" && v === true) {
          node.open = true;
        } else {
          node.setAttribute(k, v === true ? "" : String(v));
        }
      }
    }
    if (children != null) {
      const list = Array.isArray(children) ? children : [children];
      for (const c of list) {
        if (c == null || c === false) continue;
        node.appendChild(typeof c === "string" || typeof c === "number" ? document.createTextNode(String(c)) : c);
      }
    }
    return node;
  }

  function setBanner(source, message, level, action) {
    if (!message) {
      sourceErrors.delete(source);
    } else {
      sourceErrors.set(source, { message, level: level || "error", action: action || null });
    }
    renderBanners();
  }

  function makeAddKeyButton(label) {
    const btn = el("button", {
      type: "button",
      className: "btn btn-primary banner-action",
      textContent: label || "Add API key",
    });
    btn.addEventListener("click", () => showKeyDrawer(true));
    return btn;
  }

  function renderBanners() {
    const wrap = document.getElementById("banners");
    if (!wrap) return;
    const nodes = [];
    for (const [src, info] of sourceErrors.entries()) {
      const cls = info.level === "warn" ? "banner warn" : "banner";
      const children = [el("span", { textContent: src + ": " + info.message })];
      if (info.action === "key") {
        children.push(makeAddKeyButton(loadKey() ? "Update API key" : "Add API key"));
      }
      nodes.push(el("div", { className: cls }, children));
    }
    wrap.replaceChildren(...nodes);
  }

  function fmtDur(seconds) {
    if (seconds == null || !Number.isFinite(seconds)) return "—";
    const s = Math.max(0, Math.floor(seconds));
    const h = Math.floor(s / 3600);
    const m = Math.floor((s % 3600) / 60);
    const sec = s % 60;
    if (h > 0) return h + "h " + m + "m";
    if (m > 0) return m + "m " + sec + "s";
    return sec + "s";
  }

  function fmtAge(seconds) {
    if (seconds == null || !Number.isFinite(seconds)) return "—";
    if (seconds < 10) return seconds.toFixed(1) + "s";
    return fmtDur(seconds);
  }

  function fmtElapsedActive(seconds) {
    if (seconds == null || !Number.isFinite(seconds) || seconds < 0) return "—";
    if (seconds < 10) return seconds.toFixed(2) + " s";
    if (seconds < 60) return seconds.toFixed(1) + " s";
    return fmtDur(seconds);
  }

  function fmtMemBinary(bytes) {
    if (bytes == null || !Number.isFinite(bytes) || bytes < 0) return "—";
    if (bytes >= 1073741824) return (bytes / 1073741824).toFixed(2) + " GiB";
    if (bytes >= 1048576) return (bytes / 1048576).toFixed(1) + " MiB";
    if (bytes >= 1024) return Math.round(bytes / 1024) + " KiB";
    return Math.round(bytes) + " B";
  }

  function trimFixedZeros(s) {
    return s.indexOf(".") !== -1 ? s.replace(/\.?0+$/, "") : s;
  }

  function fmtTokAxis(v) {
    if (!Number.isFinite(v) || v <= 0) return "0";
    if (v >= 1e6) {
      const m = v / 1e6;
      const decimals = Math.abs(m - Math.round(m)) < 1e-6 ? 0 : 2;
      return trimFixedZeros(m.toFixed(decimals)) + "M";
    }
    if (v >= 1e3) {
      const k = v / 1e3;
      const decimals = Math.abs(k - Math.round(k)) < 1e-6 ? 0 : (Math.abs((k * 4) - Math.round(k * 4)) < 1e-6 ? 2 : 1);
      return trimFixedZeros(k.toFixed(decimals)) + "k";
    }
    return Number.isInteger(v) ? String(v) : trimFixedZeros(v.toFixed(1));
  }

  function fmtModelShort(raw) {
    const s = String(raw || "").trim();
    if (!s) return "";
    const ds = s.match(/^deepseek[-_ ]v?(\d+)\.(\d+)(?:[-_ ]flash)?(?:[-_ ](\d{4}))?(?:$|[-_ ])/i);
    if (ds) {
      return "DS" + ds[1] + ds[2] + (ds[3] ? "-" + ds[3] : "");
    }
    const stripped = s.replace(/-(?:\d{4,8}-)?(?:sushi|stq|mlx|gguf|awq|gptq|exl2|fp8|bf16|q\d+[_a-z0-9]*|\d+(?:\.\d+)?bpw).*$/i, "");
    return stripped || s;
  }

  function fmtContextLimit(n) {
    if (n == null || !Number.isFinite(n) || n <= 0) return "";
    if (n >= 1e6) return (n / 1e6).toFixed(2) + "M";
    if (n >= 1e3) return Math.round(n / 1e3) + "k";
    return fmtInt(n);
  }

  function niceAxisMax(rawMax, floor) {
    const baseFloor = floor || 10;
    if (!Number.isFinite(rawMax) || rawMax <= 0) return baseFloor;
    const target = Math.max(baseFloor, rawMax * 1.12);
    const exp = Math.pow(10, Math.floor(Math.log10(target)));
    const norm = target / exp;
    const mult = norm <= 1 ? 1 : norm <= 1.25 ? 1.25 : norm <= 2 ? 2 : norm <= 2.5 ? 2.5 : norm <= 5 ? 5 : 10;
    return mult * exp;
  }

  function fmtWindowAgoLabel(spanS) {
    if (!Number.isFinite(spanS) || spanS <= 0) return "-5m";
    if (spanS < 90) return "-" + Math.max(15, Math.round(spanS)) + "s";
    if (spanS < 5400) return "-" + Math.round(spanS / 60) + "m";
    if (spanS < 172800) return "-" + Math.round(spanS / 3600) + "h";
    return "-" + Math.round(spanS / 86400) + "d";
  }

  function fmtBytes(n) {
    if (n == null || !Number.isFinite(n)) return "—";
    if (n === 0) return "0 B";
    const units = ["B", "KB", "MB", "GB", "TB"];
    let i = 0;
    let v = n;
    while (v >= 1024 && i < units.length - 1) {
      v /= 1024;
      i += 1;
    }
    return (i === 0 ? v : v.toFixed(1)) + " " + units[i];
  }

  function fmtMs(v) {
    if (v == null || !Number.isFinite(v)) return "—";
    return v >= 1000 ? (v / 1000).toFixed(2) + "s" : Math.round(v) + "ms";
  }

  function fmtRateCompact(v) {
    if (v == null || !Number.isFinite(v)) return "—";
    if (v >= 10000) return Math.round(v / 1000) + "K";
    if (v >= 1000) return (v / 1000).toFixed(1) + "K";
    if (v >= 100) return Math.round(v) + "";
    if (v >= 10) return v.toFixed(0);
    return v > 0 ? v.toFixed(1) : "0";
  }

  function fmtTokCompact(n) {
    if (n == null || !Number.isFinite(n)) return "—";
    if (n >= 1000000000) return (n / 1000000000).toFixed(2) + "B";
    if (n >= 1000000) return (n / 1000000).toFixed(1) + "M";
    if (n >= 1000) return (n / 1000).toFixed(1) + "K";
    return String(Math.round(n));
  }

  function fmtInt(n) {
    if (n == null || !Number.isFinite(n)) return "—";
    return Math.round(n).toLocaleString();
  }

  function fmtEnergy(wh) {
    if (wh == null || !Number.isFinite(wh)) return "—";
    if (wh >= 1000) return (wh / 1000).toFixed(2) + " kWh";
    if (wh >= 100) return wh.toFixed(0) + " Wh";
    if (wh >= 10) return wh.toFixed(1) + " Wh";
    if (wh >= 0.1) return wh.toFixed(2) + " Wh";
    if (wh > 0) return (wh * 1000).toFixed(1) + " mWh";
    return "0 Wh";
  }

  function fmtUsd(v) {
    if (v == null || !Number.isFinite(v)) return "—";
    if (v >= 100) return "$" + v.toFixed(0);
    if (v >= 1) return "$" + v.toFixed(2);
    if (v >= 0.01) return "$" + v.toFixed(2);
    if (v > 0) return "$" + v.toFixed(4);
    return "$0.00";
  }

  function fmtRelTs(ts, now) {
    if (ts == null || !Number.isFinite(ts) || ts <= 0) return "—";
    const diff = Math.max(0, Math.floor((now || (Date.now() / 1000)) - ts));
    if (diff < 60) return diff + "s ago";
    if (diff < 3600) return Math.floor(diff / 60) + "m ago";
    if (diff < 86400) return Math.floor(diff / 3600) + "h ago";
    return Math.floor(diff / 86400) + "d ago";
  }

  function fmtDateShort(ts) {
    if (ts == null || !Number.isFinite(ts) || ts <= 0) return "—";
    const d = new Date(ts * 1000);
    const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    return months[d.getMonth()] + " " + d.getDate();
  }

  function fmtBucketAxisLabel(ts, win) {
    const d = new Date(ts * 1000);
    const pad = (n) => String(n).padStart(2, "0");
    if (win === "5m" || win === "15m" || win === "1h" || win === "8h" || win === "1d") {
      return pad(d.getHours()) + ":" + pad(d.getMinutes());
    }
    const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    if (win === "7d") {
      return months[d.getMonth()] + " " + d.getDate() + " " + pad(d.getHours()) + "h";
    }
    return months[d.getMonth()] + " " + d.getDate();
  }

  function fmtRate(v, unit) {
    if (v == null || !Number.isFinite(v)) return "—";
    return (v >= 100 ? v.toFixed(0) : v.toFixed(1)) + (unit ? " " + unit : "");
  }

  function fmtPctVal(v) {
    if (v == null || !Number.isFinite(v)) return "—";
    return v.toFixed(1) + "%";
  }

  function fmtRatioPct(v) {
    if (v == null || !Number.isFinite(v)) return "—";
    return (v * 100).toFixed(1) + "%";
  }

  function fmtTime(ts) {
    if (ts == null || !Number.isFinite(ts)) return "—";
    return new Date(ts * 1000).toLocaleTimeString();
  }

  function fmtClock(ts) {
    if (ts == null || !Number.isFinite(ts)) return "—";
    const d = new Date(ts * 1000);
    const pad = (n) => String(n).padStart(2, "0");
    return pad(d.getHours()) + ":" + pad(d.getMinutes()) + ":" + pad(d.getSeconds());
  }

  function computeRequestSpeeds(r) {
    const prompt = Number.isFinite(r.prompt_tokens) ? Math.max(0, r.prompt_tokens) : null;
    const comp = Number.isFinite(r.completion_tokens) ? Math.max(0, r.completion_tokens) : null;
    const cachedKnown = prompt != null && Number.isFinite(r.cached_tokens);
    const cached = cachedKnown ? Math.min(Math.max(0, r.cached_tokens), prompt) : null;
    const uncached = cachedKnown ? Math.max(0, prompt - cached) : null;
    const ttftMs = Number.isFinite(r.ttft_ms) ? r.ttft_ms : null;
    const ttfbMs = Number.isFinite(r.ttfb_ms) ? r.ttfb_ms : null;
    const durMs = Number.isFinite(r.dur_ms) ? r.dur_ms : null;
    const heldMs = Number.isFinite(r.held_ms) && r.held_ms > 0 ? r.held_ms : 0;
    const wallMs = (Number.isFinite(r.ts_start) && Number.isFinite(r.ts_end) && r.ts_end >= r.ts_start)
      ? (r.ts_end - r.ts_start) * 1000
      : null;
    const totalMs = Number.isFinite(r.total_ms)
      ? r.total_ms
      : (wallMs != null && heldMs > 0
          ? Math.max(wallMs, durMs != null ? durMs : 0)
          : (durMs != null ? durMs + heldMs : (heldMs > 0 ? heldMs : null)));
    const prefillTps = (cachedKnown && uncached > 0 && ttftMs != null && ttftMs >= 5)
      ? (uncached / (ttftMs / 1000))
      : null;
    const decMs = (durMs != null && ttftMs != null && durMs >= ttftMs)
      ? (durMs - ttftMs)
      : null;
    const decodeTps = (comp != null && comp >= 2 && decMs != null && decMs >= 10)
      ? ((comp - 1) / (decMs / 1000))
      : null;
    const cachePct = (cachedKnown && prompt > 0) ? Math.round((cached / prompt) * 100) : null;
    return {
      prompt, cached, cachedKnown, comp, uncached,
      ttftMs, ttfbMs, durMs, heldMs, totalMs,
      prefillTps, decodeTps, cachePct,
    };
  }

  function buildTraceMetaGrid(r, sp) {
    const items = [];
    const add = (label, val, cls) => {
      if (val == null || val === "") return;
      items.push(
        el("div", { className: "trace-meta-item" + (cls ? " " + cls : "") }, [
          el("span", { className: "trace-meta-k", textContent: label }),
          el("span", { className: "trace-meta-v", textContent: String(val) }),
        ])
      );
    };
    const ts = r.ts_end || r.ts_start;
    if (ts != null) add("Time", fmtTime(ts));
    if (r.model) add("Model", String(r.model));
    if (r.swarm) add("Swarm", String(r.swarm) + (r.member ? " / " + String(r.member) : ""));
    if (r.active_wh != null && Number.isFinite(r.active_wh)) add("Energy", "~" + fmtEnergy(r.active_wh));
    if (sp.totalMs != null || sp.ttftMs != null || sp.ttfbMs != null) {
      const parts = [];
      if (sp.totalMs != null) parts.push(fmtMs(sp.totalMs));
      if (sp.ttftMs != null) parts.push("TTFT " + fmtMs(sp.ttftMs));
      else if (sp.ttfbMs != null) parts.push("TTFB " + fmtMs(sp.ttfbMs));
      if (sp.heldMs > 0) parts.push("held " + fmtMs(sp.heldMs));
      add("Timing", parts.join(" · "));
    }
    if (sp.decodeTps != null || sp.prefillTps != null) {
      const parts = [];
      if (sp.decodeTps != null) parts.push("dec " + fmtRate(sp.decodeTps, "t/s"));
      if (sp.prefillTps != null) parts.push("pre " + fmtRate(sp.prefillTps, "t/s"));
      add("Speed", parts.join(" · "));
    }
    if (sp.prompt != null || sp.comp != null) {
      const pStr = sp.prompt != null ? fmtTokCompact(sp.prompt) : "?";
      const cStr = sp.cachePct != null ? " (" + sp.cachePct + "% cached)" : "";
      const gStr = sp.comp != null ? fmtTokCompact(sp.comp) : "?";
      add("Tokens", pStr + cStr + " → " + gStr);
    }
    if (r.bytes_in != null || r.bytes_out != null) {
      add("Size", fmtBytes(r.bytes_in || 0) + " in / " + fmtBytes(r.bytes_out || 0) + " out");
    }
    const routeParts = [(r.method || "POST") + " " + String(r.path || "")];
    if (r.mode) routeParts.push(String(r.mode).toUpperCase() + (r.N != null ? " N=" + r.N : ""));
    add("Route", routeParts.join(" · "));
    if (r.client || r.key) {
      const cParts = [];
      if (r.client) cParts.push(String(r.client));
      if (r.key) cParts.push("key " + String(r.key).slice(0, 8));
      add("Client", cParts.join(" · "));
    }
    if (r.fetch && r.fetch !== "none") {
      add("KV Fetch", r.fetch + (r.fetch_ms != null ? " (" + fmtMs(r.fetch_ms) + ")" : ""));
    }
    if (r.reason) {
      add("Reason", r.reason, "is-err");
    }
    return el("div", { className: "trace-meta-grid" }, items);
  }

  function fmtTok(prompt, cached, completion) {
    if (prompt == null && completion == null) return "—";
    const p = prompt == null ? "?" : String(prompt);
    const c = cached ? " (" + cached + " cached)" : "";
    const g = completion == null ? "?" : String(completion);
    return p + c + " → " + g;
  }

  function numOr(v, fallback) {
    if (v == null || v === "") return fallback;
    const n = Number(v);
    return Number.isFinite(n) ? n : fallback;
  }

  function sumObjCounts(v) {
    if (v == null) return 0;
    if (typeof v === "number") return Number.isFinite(v) ? v : 0;
    if (typeof v === "object" && !Array.isArray(v)) {
      let sum = 0;
      for (const val of Object.values(v)) {
        const n = Number(val);
        if (Number.isFinite(n)) sum += n;
      }
      return sum;
    }
    return 0;
  }

  function fmtThroughput(gbps, mbps, bps) {
    if (gbps != null && Number.isFinite(Number(gbps)) && Number(gbps) > 0) {
      const g = Number(gbps);
      return g >= 1 ? g.toFixed(2) + " GB/s" : (g * 1024).toFixed(1) + " MB/s";
    }
    if (mbps != null && Number.isFinite(Number(mbps)) && Number(mbps) > 0) {
      const m = Number(mbps);
      return m >= 1024 ? (m / 1024).toFixed(2) + " GB/s" : m.toFixed(1) + " MB/s";
    }
    if (bps != null && Number.isFinite(Number(bps)) && Number(bps) > 0) {
      const g = Number(bps) / (1024 * 1024 * 1024);
      return g >= 1 ? g.toFixed(2) + " GB/s" : (Number(bps) / (1024 * 1024)).toFixed(1) + " MB/s";
    }
    return "—";
  }

  function cssVar(name, fallback) {
    const val = getComputedStyle(document.documentElement).getPropertyValue(name).trim();
    return val || fallback;
  }

  function pushHist(arr, val, limit) {
    if (val == null || !Number.isFinite(val)) return;
    arr.push(val);
    if (arr.length > (limit || 24)) arr.shift();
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

  function drawMiniSpark(canvas, vals, color) {
    const view = setupCanvas(canvas, 46, 15);
    if (!view || !vals || vals.length < 2) return;
    const { ctx, width, height } = view;
    ctx.clearRect(0, 0, width, height);
    let min = Infinity;
    let max = -Infinity;
    for (const v of vals) {
      if (v < min) min = v;
      if (v > max) max = v;
    }
    const span = max - min || 1;
    ctx.strokeStyle = color;
    ctx.lineWidth = 1.4;
    ctx.beginPath();
    for (let i = 0; i < vals.length; i += 1) {
      const x = (i / (vals.length - 1)) * width;
      const y = height - 2 - ((vals[i] - min) / span) * (height - 4);
      if (i === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    }
    ctx.stroke();
  }

  function drawPixelFace(canvas, mood) {
    const view = setupCanvas(canvas, 38, 26);
    if (!view) return;
    const { ctx, width, height } = view;
    ctx.clearRect(0, 0, width, height);
    const sx = width / 19;
    const sy = height / 13;
    function px(x, y, w, h, color) {
      ctx.fillStyle = color;
      ctx.fillRect(Math.round(x * sx), Math.round(y * sy), Math.ceil(w * sx), Math.ceil(h * sy));
    }
    if (mood === "down") {
      px(4, 3, 1, 1, "#ff6452"); px(6, 3, 1, 1, "#ff6452");
      px(5, 4, 1, 1, "#ff6452");
      px(4, 5, 1, 1, "#ff6452"); px(6, 5, 1, 1, "#ff6452");
      px(12, 3, 1, 1, "#ff6452"); px(14, 3, 1, 1, "#ff6452");
      px(13, 4, 1, 1, "#ff6452");
      px(12, 5, 1, 1, "#ff6452"); px(14, 5, 1, 1, "#ff6452");
      px(6, 9, 7, 1, "#ff6452");
    } else if (mood === "burst") {
      px(3, 2, 3, 1, "#ffbe28"); px(6, 3, 2, 1, "#ffbe28");
      px(4, 4, 3, 2, "#00e178");
      px(13, 2, 3, 1, "#ffbe28"); px(11, 3, 2, 1, "#ffbe28");
      px(12, 4, 3, 2, "#00e178");
      px(4, 9, 2, 1, "#00c8ff"); px(6, 10, 2, 1, "#00c8ff");
      px(8, 9, 3, 1, "#00c8ff"); px(11, 10, 2, 1, "#00c8ff");
      px(13, 9, 2, 1, "#00c8ff");
    } else if (mood === "busy") {
      px(4, 4, 3, 2, "#00e178");
      px(12, 4, 3, 2, "#00e178");
      px(6, 9, 7, 1, "#f3f6f4");
      px(8, 10, 3, 1, "#00c8ff");
    } else {
      px(3, 6, 3, 1, "#9ea8a2");
      px(10, 6, 3, 1, "#9ea8a2");
      px(7, 9, 2, 1, "#9ea8a2");
      px(14, 2, 3, 1, "#00c8ff");
      px(15, 3, 1, 1, "#00c8ff");
      px(14, 4, 3, 1, "#00c8ff");
    }
  }

  function drawNodeSpark(canvas, decArr, gpuArr, preArr) {
    const view = setupCanvas(canvas, 0, 40);
    if (!view) return;
    const { ctx, width, height } = view;
    ctx.clearRect(0, 0, width, height);
    const dec = Array.isArray(decArr) ? decArr.slice(-36) : [];
    const gpu = Array.isArray(gpuArr) ? gpuArr.slice(-36) : [];
    const pre = Array.isArray(preArr) ? preArr.slice(-36) : [];
    const count = Math.max(dec.length, gpu.length, 1);
    let maxDec = 60;
    for (const v of dec) {
      if (v != null && Number.isFinite(v) && v > maxDec) maxDec = v;
    }
    let maxPre = 1000;
    for (const pv of pre) {
      if (pv != null && Number.isFinite(pv) && pv > maxPre) maxPre = pv;
    }
    const slotW = width / count;
    const barW = Math.max(2, slotW - 2);

    for (let i = 0; i < count; i += 1) {
      const pv = pre[i];
      if (pv != null && Number.isFinite(pv) && pv > 1) {
        const ph = Math.max(2, (pv / maxPre) * (height - 8));
        ctx.fillStyle = "rgba(255, 190, 40, 0.36)";
        ctx.fillRect(i * slotW + 1, height - ph, barW, ph);
        ctx.fillStyle = "#ffbe28";
        ctx.fillRect(i * slotW + 1, height - ph, barW, Math.min(2, ph));
      }
      const v = dec[i];
      if (v != null && Number.isFinite(v) && v > 0) {
        const bh = Math.max(1.5, (v / maxDec) * (height - 8));
        ctx.fillStyle = "rgba(0, 225, 120, 0.30)";
        ctx.fillRect(i * slotW + 1, height - bh, barW, bh);
      }
    }

    if (gpu.length > 0) {
      ctx.strokeStyle = "#00c8ff";
      ctx.lineWidth = 1.6;
      ctx.beginPath();
      let started = false;
      for (let i = 0; i < gpu.length; i += 1) {
        const g = gpu[i];
        if (g == null || !Number.isFinite(g)) {
          started = false;
          continue;
        }
        const x = i * slotW + slotW / 2;
        const y = height - 4 - (Math.min(100, Math.max(0, g)) / 100) * (height - 10);
        if (!started) {
          ctx.moveTo(x, y);
          started = true;
        } else {
          ctx.lineTo(x, y);
        }
      }
      ctx.stroke();
    }
  }

  function drawRing(canvas, frac, color) {
    const view = setupCanvas(canvas, 14, 14);
    if (!view) return;
    const { ctx } = view;
    ctx.clearRect(0, 0, 14, 14);
    ctx.lineWidth = 2;
    ctx.strokeStyle = "#2b312e";
    ctx.beginPath();
    ctx.arc(7, 7, 5, 0, Math.PI * 2);
    ctx.stroke();
    if (frac != null && Number.isFinite(frac) && frac > 0) {
      const clamped = Math.min(1, Math.max(0, frac));
      ctx.strokeStyle = color || "#00e178";
      ctx.beginPath();
      ctx.arc(7, 7, 5, -Math.PI / 2, -Math.PI / 2 + clamped * Math.PI * 2);
      ctx.stroke();
    }
  }

  function drawLayoutGlyph(canvas, layout, color) {
    const view = setupCanvas(canvas, 12, 10);
    if (!view) return;
    const { ctx } = view;
    ctx.clearRect(0, 0, 12, 10);
    const fill = color || "#9ba59f";
    ctx.fillStyle = fill;
    if (layout === "rows") {
      ctx.fillRect(1, 1, 10, 1.5);
      ctx.fillRect(1, 4, 8, 1.5);
      ctx.fillRect(1, 7, 6, 1.5);
    } else if (layout === "cols") {
      ctx.fillRect(1, 2, 2, 7);
      ctx.fillRect(4, 4, 2, 5);
      ctx.fillRect(7, 1, 2, 8);
      ctx.fillRect(10, 5, 1.5, 4);
    } else if (layout === "quad") {
      ctx.fillRect(1, 1, 4.5, 3.5);
      ctx.fillRect(6.5, 1, 4.5, 3.5);
      ctx.fillRect(1, 5.5, 4.5, 3.5);
      ctx.fillRect(6.5, 5.5, 4.5, 3.5);
    } else if (layout === "spark") {
      ctx.strokeStyle = fill;
      ctx.lineWidth = 1.4;
      ctx.beginPath();
      ctx.moveTo(1, 7);
      ctx.lineTo(3.5, 4);
      ctx.lineTo(6, 6);
      ctx.lineTo(8.5, 2);
      ctx.lineTo(11, 4.5);
      ctx.stroke();
    } else if (layout === "focus") {
      ctx.fillRect(1, 1, 10, 4.5);
      ctx.fillRect(1, 7, 2.8, 2);
      ctx.fillRect(4.6, 7, 2.8, 2);
      ctx.fillRect(8.2, 7, 2.8, 2);
    }
  }

  function drawSeriesBars(canvas, series, heightPx) {
    const view = setupCanvas(canvas, 0, heightPx || 140);
    if (!view) return;
    const { ctx, width, height } = view;
    ctx.clearRect(0, 0, width, height);

    const reqs = (series && Array.isArray(series.requests) && series.requests.length) ? series.requests : new Array(60).fill(0);
    const errs = (series && Array.isArray(series.errors) && series.errors.length) ? series.errors : new Array(60).fill(0);
    const ttfbs = (series && Array.isArray(series.ttfb_p90_ms)) ? series.ttfb_p90_ms : null;
    const count = Math.max(reqs.length, errs.length, 1);

    let rawPeak = 0;
    for (let i = 0; i < count; i += 1) {
      const tot = Math.max(reqs[i] || 0, errs[i] || 0);
      if (tot > rawPeak) rawPeak = tot;
    }
    const peak = Math.max(1, rawPeak);

    let maxTtfb = 0;
    let hasTtfb = false;
    if (ttfbs) {
      for (let i = 0; i < Math.min(count, ttfbs.length); i += 1) {
        const v = ttfbs[i];
        if (v != null && Number.isFinite(v) && v >= 0) {
          hasTtfb = true;
          if (v > maxTtfb) maxTtfb = v;
        }
      }
    }

    const lgTtfb = document.getElementById("overview-series-lg-ttfb");
    if (lgTtfb) lgTtfb.hidden = !hasTtfb;

    const padL = 42;
    const padR = hasTtfb ? 44 : 8;
    const padT = 10;
    const padB = 10;
    const axisEl = document.getElementById("overview-series-axis");
    if (axisEl && canvas && canvas.id === "overview-cluster-canvas") {
      axisEl.setAttribute("style", "padding-left:" + padL + "px;padding-right:" + padR + "px");
    }

    const plotW = Math.max(10, width - padL - padR);
    const plotH = Math.max(10, height - padT - padB);
    const slotW = plotW / count;
    const barW = Math.max(2, slotW - 2);

    ctx.strokeStyle = "#1d221f";
    ctx.lineWidth = 1;
    const gridBands = plotH < 64 ? 2 : 4;
    for (let g = 0; g <= gridBands; g += 1) {
      const gy = Math.round(padT + (plotH / gridBands) * g) + 0.5;
      ctx.beginPath();
      ctx.moveTo(padL, gy);
      ctx.lineTo(padL + plotW, gy);
      ctx.stroke();
    }

    // Left Y-axis labels (requests/min: peak, mid, 0)
    ctx.font = "9.5px ui-monospace, SFMono-Regular, Menlo, monospace";
    ctx.fillStyle = "#8b958f";
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    if (rawPeak > 0) {
      ctx.fillText([rawPeak, "m"].join("/"), padL - 6, padT + 2);
      if (plotH >= 52) {
        const midVal = Math.round(rawPeak / 2);
        if (midVal > 0 && midVal < rawPeak) {
          const midY = padT + plotH - (midVal / peak) * plotH;
          ctx.fillText([midVal, "m"].join("/"), padL - 6, midY);
        }
      }
    }
    ctx.fillText("0", padL - 6, padT + plotH);

    // Bars with stacked proportional red error segments at the base
    for (let i = 0; i < count; i += 1) {
      const r = reqs[i] || 0;
      const e = errs[i] || 0;
      const tot = Math.max(r, e);
      const x = padL + i * slotW + 1;
      if (tot > 0) {
        const rh = Math.max(2, (tot / peak) * plotH);
        const yTop = padT + plotH - rh;
        if (e < tot) {
          ctx.fillStyle = tot / peak > 0.78 ? "#7c8a83" : "#45504a";
          ctx.fillRect(x, yTop, barW, rh);
        }
        if (e > 0) {
          const eh = e >= tot ? rh : Math.max(2, Math.min(rh, (e / tot) * rh));
          ctx.fillStyle = "#ff6452";
          ctx.fillRect(x, padT + plotH - eh, barW, eh);
        }
      }
    }

    // Real per-minute p90 TTFB line (cyan) + right Y-axis when data is available
    if (hasTtfb) {
      const ttfbScale = maxTtfb <= 10 ? 10
        : maxTtfb <= 50 ? 50
        : maxTtfb <= 100 ? 100
        : maxTtfb <= 200 ? 200
        : Math.ceil(maxTtfb / 100) * 100;

      ctx.fillStyle = "rgba(0, 200, 255, 0.78)";
      ctx.textAlign = "left";
      ctx.textBaseline = "middle";
      ctx.fillText(fmtMs(ttfbScale), padL + plotW + 6, padT + 2);
      if (plotH >= 52) {
        ctx.fillText(fmtMs(Math.round(ttfbScale / 2)), padL + plotW + 6, padT + plotH / 2);
      }

      ctx.strokeStyle = "#00c8ff";
      ctx.fillStyle = "#00c8ff";
      ctx.lineWidth = 1.6;
      let run = [];
      const flushRun = () => {
        if (run.length === 1) {
          ctx.beginPath();
          ctx.arc(run[0][0], run[0][1], 1.8, 0, Math.PI * 2);
          ctx.fill();
        } else if (run.length > 1) {
          ctx.beginPath();
          for (let j = 0; j < run.length; j += 1) {
            if (j === 0) ctx.moveTo(run[j][0], run[j][1]);
            else ctx.lineTo(run[j][0], run[j][1]);
          }
          ctx.stroke();
        }
        run = [];
      };
      for (let i = 0; i < count; i += 1) {
        const v = i < ttfbs.length ? ttfbs[i] : null;
        if (v != null && Number.isFinite(v) && v >= 0) {
          const x = padL + i * slotW + 1 + barW / 2;
          const y = padT + plotH - Math.min(1, v / ttfbScale) * plotH;
          run.push([x, y]);
        } else {
          flushRun();
        }
      }
      flushRun();
    }
  }

  function drawLineChart(canvas, seriesList, options) {
    const view = setupCanvas(canvas, 0, (options && options.height) || 88);
    if (!view) return;
    const { ctx, width, height } = view;
    ctx.clearRect(0, 0, width, height);

    const padL = 34;
    const padR = 8;
    const padT = 8;
    const padB = 12;
    const plotW = Math.max(10, width - padL - padR);
    const plotH = Math.max(10, height - padT - padB);

    let minVal = options && options.min != null ? options.min : Infinity;
    let maxVal = options && options.max != null ? options.max : -Infinity;
    let maxLen = 0;

    for (const s of seriesList) {
      const arr = Array.isArray(s.data) ? s.data : [];
      if (arr.length > maxLen) maxLen = arr.length;
      for (const v of arr) {
        if (v != null && Number.isFinite(v)) {
          if (v < minVal) minVal = v;
          if (v > maxVal) maxVal = v;
        }
      }
    }

    if (!Number.isFinite(minVal) || !Number.isFinite(maxVal)) {
      minVal = 0;
      maxVal = options && options.defaultMax != null ? options.defaultMax : 1;
    }
    if (options && options.min != null) minVal = Math.min(minVal, options.min);
    if (maxVal <= minVal) {
      maxVal = minVal + (options && options.defaultSpan != null ? options.defaultSpan : 1);
    }

    ctx.strokeStyle = "#222724";
    ctx.lineWidth = 1;
    ctx.fillStyle = "#8b958f";
    ctx.font = "10px ui-monospace, monospace";
    ctx.textBaseline = "middle";

    for (let g = 0; g <= 2; g += 1) {
      const frac = g / 2;
      const y = Math.round(padT + plotH * (1 - frac)) + 0.5;
      ctx.beginPath();
      ctx.moveTo(padL, y);
      ctx.lineTo(padL + plotW, y);
      ctx.stroke();

      const labelVal = minVal + (maxVal - minVal) * frac;
      const txt = labelVal >= 100 ? String(Math.round(labelVal)) : labelVal.toFixed(1).replace(/\.0$/, "");
      ctx.fillText(txt, 4, y);
    }

    if (maxLen === 0) return;

    for (const s of seriesList) {
      const arr = Array.isArray(s.data) ? s.data : [];
      if (!arr.length) continue;
      ctx.strokeStyle = s.color;
      ctx.lineWidth = 1.75;
      ctx.beginPath();
      let penDown = false;
      const denom = Math.max(1, arr.length - 1);
      for (let i = 0; i < arr.length; i += 1) {
        const v = arr[i];
        if (v == null || !Number.isFinite(v)) {
          penDown = false;
          continue;
        }
        const x = padL + (arr.length === 1 ? plotW / 2 : (i / denom) * plotW);
        const y = padT + (1 - (v - minVal) / (maxVal - minVal)) * plotH;
        if (!penDown) {
          ctx.moveTo(x, y);
          penDown = true;
        } else {
          ctx.lineTo(x, y);
        }
        if (arr.length === 1) {
          ctx.arc(x, y, 2, 0, Math.PI * 2);
        }
      }
      ctx.stroke();
    }
  }

  function isLastTxSuccess(tx) {
    if (!tx || typeof tx !== "object") return false;
    if (tx.outcome != null && tx.outcome !== "") {
      const out = String(tx.outcome).toLowerCase();
      if (out !== "imported" && out !== "ok" && out !== "success") return false;
    }
    return true;
  }

  function drawMeshCanvas(canvas, nodeNames, leader, lastTx, borrowedSet, drainingSet, tp4Active, rdmaEdges, rdmaLinkCount, formedGroups) {
    const view = setupCanvas(canvas, 0, 170);
    if (!view) return;
    const { ctx, width, height } = view;
    ctx.clearRect(0, 0, width, height);

    const names = Array.isArray(nodeNames) && nodeNames.length ? nodeNames.slice() : [];
    if (!names.length) {
      ctx.fillStyle = "#859089";
      ctx.font = "11px ui-monospace, monospace";
      ctx.textAlign = "center";
      ctx.textBaseline = "middle";
      ctx.fillText("no cluster nodes", width / 2, height / 2);
      return;
    }

    const coords = [];
    if (names.length === 1) {
      coords.push([width * 0.50, height * 0.50]);
    } else if (names.length === 2) {
      coords.push([width * 0.24, height * 0.50], [width * 0.76, height * 0.50]);
    } else if (names.length <= 4) {
      const grid = [
        [width * 0.20, height * 0.26],
        [width * 0.80, height * 0.26],
        [width * 0.20, height * 0.74],
        [width * 0.80, height * 0.74],
      ];
      for (let i = 0; i < names.length; i += 1) coords.push(grid[i]);
    } else {
      const rx = width * 0.36;
      const ry = height * 0.34;
      for (let i = 0; i < names.length; i += 1) {
        const ang = -Math.PI / 2 + (i * Math.PI * 2) / names.length;
        coords.push([width * 0.50 + Math.cos(ang) * rx, height * 0.50 + Math.sin(ang) * ry]);
      }
    }

    const pos = new Map();
    for (let i = 0; i < names.length; i += 1) {
      pos.set(names[i], coords[i]);
    }

    // Track formed TP groups (TP2 pairs, TP4 ring, etc.) so active group links light up
    const formedEdgeSet = new Set();
    const formedNodeInfo = new Map();
    if (Array.isArray(formedGroups)) {
      for (const fg of formedGroups) {
        if (!fg || !Array.isArray(fg.members) || fg.members.length < 2) continue;
        const members = fg.members.map(String);
        const gLeader = fg.leader != null ? String(fg.leader) : members[0];
        for (const m of members) {
          formedNodeInfo.set(m, { size: members.length, isLeader: m === gLeader });
        }
        for (let i = 0; i < members.length; i += 1) {
          for (let j = i + 1; j < members.length; j += 1) {
            formedEdgeSet.add([members[i], members[j]].sort().join("<>"));
          }
        }
      }
    }

    // Draw only explicitly configured RDMA mesh edges (never invent edges from node count).
    // Group parallel links between the same pair so multi-wire TB5 bundles render as offset lanes.
    const edgesByKey = new Map();
    const configuredEdgeSet = new Set();
    if (Array.isArray(rdmaEdges) && rdmaEdges.length > 0) {
      for (const pair of rdmaEdges) {
        if (!pair) continue;
        const aName = Array.isArray(pair) ? pair[0] : pair.a;
        const bName = Array.isArray(pair) ? pair[1] : pair.b;
        const status = (!Array.isArray(pair) && pair.status) ? String(pair.status) : "unknown";
        const preferred = Boolean(!Array.isArray(pair) && pair.preferred);
        if (aName && bName && aName !== bName && pos.has(aName) && pos.has(bName)) {
          const ordered = aName < bName ? [aName, bName] : [bName, aName];
          const edgeKey = ordered[0] + "<>" + ordered[1];
          let bucket = edgesByKey.get(edgeKey);
          if (!bucket) {
            bucket = { a: pos.get(ordered[0]), b: pos.get(ordered[1]), edgeKey, links: [] };
            edgesByKey.set(edgeKey, bucket);
          }
          bucket.links.push({ status, preferred });
          configuredEdgeSet.add(edgeKey);
        }
      }
    }

    const edgesToDraw = [];
    const multiWireBadges = [];
    for (const bucket of edgesByKey.values()) {
      const count = bucket.links.length;
      const dx = bucket.b[0] - bucket.a[0];
      const dy = bucket.b[1] - bucket.a[1];
      const len = Math.hypot(dx, dy) || 1;
      const nx = -dy / len;
      const ny = dx / len;
      const spacing = count > 2 ? 4.0 : 5.0;
      bucket.links.sort((x, y) => Number(y.preferred) - Number(x.preferred));
      for (let idx = 0; idx < count; idx += 1) {
        const offset = count > 1 ? (idx - (count - 1) / 2) * spacing : 0;
        const aPt = [bucket.a[0] + nx * offset, bucket.a[1] + ny * offset];
        const bPt = [bucket.b[0] + nx * offset, bucket.b[1] + ny * offset];
        edgesToDraw.push([aPt, bPt, bucket.edgeKey, bucket.links[idx].status, bucket.links[idx].preferred]);
      }
      if (count > 1) {
        const hasDown = bucket.links.some((l) => l.status === "down");
        const hasDegraded = bucket.links.some((l) => l.status === "degraded");
        const allUp = bucket.links.every((l) => l.status === "up");
        multiWireBadges.push({
          edgeKey: bucket.edgeKey,
          mx: (bucket.a[0] + bucket.b[0]) / 2,
          my: (bucket.a[1] + bucket.b[1]) / 2,
          count,
          status: hasDown ? "down" : (hasDegraded ? "degraded" : (allUp ? "up" : "unknown")),
        });
      }
    }

    // Paint healthy/unknown links underneath, then active TP/degraded, then down (red) on top so a broken diagonal is never hidden.
    const edgeRank = (status, activeEdge) => {
      if (status === "down") return 3;
      if (status === "degraded") return 2;
      if (activeEdge) return 1;
      return 0;
    };
    edgesToDraw.sort((x, y) => edgeRank(x[3], tp4Active || formedEdgeSet.has(x[2])) - edgeRank(y[3], tp4Active || formedEdgeSet.has(y[2])));

    for (const [a, b, edgeKey, status, preferred] of edgesToDraw) {
      const activeEdge = tp4Active || formedEdgeSet.has(edgeKey);
      if (status === "down") {
        ctx.strokeStyle = "rgba(255, 93, 93, 0.80)";
        ctx.lineWidth = 2.0;
      } else if (status === "degraded") {
        ctx.strokeStyle = "rgba(255, 190, 40, 0.55)";
        ctx.lineWidth = 1.7;
      } else if (activeEdge) {
        ctx.strokeStyle = preferred ? "rgba(0, 240, 140, 0.78)" : "rgba(0, 225, 120, 0.58)";
        ctx.lineWidth = preferred ? 2.4 : 2.1;
      } else if (status === "up") {
        ctx.strokeStyle = "rgba(0, 210, 125, 0.28)";
        ctx.lineWidth = preferred ? 1.9 : 1.5;
      } else {
        ctx.strokeStyle = "#2f3632";
        ctx.lineWidth = 1.4;
      }
      ctx.beginPath();
      ctx.moveTo(a[0], a[1]);
      ctx.lineTo(b[0], b[1]);
      ctx.stroke();
    }

    // Highlight active/last successful transfer ONLY along a configured RDMA edge (never draw failed attempts or unconfigured relay links)
    const txOk = isLastTxSuccess(lastTx);
    const txEdgeKey = txOk && lastTx.src && lastTx.dst ? [lastTx.src, lastTx.dst].sort().join("<>") : null;
    const isRdmaTx = txOk && String(lastTx.transport || "rdma").toLowerCase() !== "relay";

    // Draw compact Nx badges on multi-wire pairs (yield midpoint to an active transfer pill on the same edge).
    for (const badge of multiWireBadges) {
      if (txEdgeKey && isRdmaTx && txEdgeKey === badge.edgeKey) continue;
      const activeEdge = tp4Active || formedEdgeSet.has(badge.edgeKey);
      const txt = badge.count + "×";
      const bw = 22;
      const bh = 14;
      ctx.fillStyle = "#0e1513";
      ctx.fillRect(badge.mx - bw / 2, badge.my - bh / 2, bw, bh);
      ctx.strokeStyle = badge.status === "down"
        ? "rgba(255, 93, 93, 0.85)"
        : (badge.status === "degraded"
          ? "rgba(255, 190, 40, 0.75)"
          : (activeEdge ? "rgba(0, 225, 120, 0.80)" : "rgba(0, 210, 125, 0.45)"));
      ctx.lineWidth = 1;
      if (ctx.strokeRect) ctx.strokeRect(badge.mx - bw / 2, badge.my - bh / 2, bw, bh);
      ctx.fillStyle = badge.status === "down"
        ? "#ff8b8b"
        : (badge.status === "degraded" ? "#ffd266" : "#6ff5b3");
      ctx.font = "600 9px ui-monospace, monospace";
      ctx.textAlign = "center";
      ctx.textBaseline = "middle";
      ctx.fillText(txt, badge.mx, badge.my + 0.5);
    }

    if (txEdgeKey && isRdmaTx && configuredEdgeSet.has(txEdgeKey)) {
      const a = pos.get(lastTx.src);
      const b = pos.get(lastTx.dst);
      ctx.strokeStyle = "#00c8ff";
      ctx.lineWidth = 2.6;
      if (ctx.setLineDash) ctx.setLineDash([6, 3]);
      ctx.beginPath();
      ctx.moveTo(a[0], a[1]);
      ctx.lineTo(b[0], b[1]);
      ctx.stroke();
      if (ctx.setLineDash) ctx.setLineDash([]);

      const mx = (a[0] + b[0]) / 2;
      const my = (a[1] + b[1]) / 2;
      const rate = fmtThroughput(lastTx.gb_per_s, lastTx.mb_per_s, lastTx.bytes_per_s);
      const dx = b[0] - a[0];
      const dy = b[1] - a[1];
      const flowLabel = dx < -1
        ? lastTx.dst + "←" + lastTx.src
        : (dx > 1
          ? lastTx.src + "→" + lastTx.dst
          : (dy > 1 ? lastTx.src + "↓" + lastTx.dst : (dy < -1 ? lastTx.src + "↑" + lastTx.dst : lastTx.src + "→" + lastTx.dst)));
      const pillTxt = flowLabel + (rate !== "—" ? " · " + rate : "");
      const pw = Math.min(width - 20, Math.max(96, pillTxt.length * 6.8 + 16));
      ctx.fillStyle = "#0e1a20";
      ctx.fillRect(mx - pw / 2, my - 11, pw, 22);
      ctx.strokeStyle = "#00c8ff";
      ctx.lineWidth = 1;
      ctx.strokeRect ? ctx.strokeRect(mx - pw / 2, my - 11, pw, 22) : null;
      ctx.fillStyle = "#7be5ff";
      ctx.font = "600 10px ui-monospace, monospace";
      ctx.textAlign = "center";
      ctx.textBaseline = "middle";
      ctx.fillText(pillTxt, mx, my);
    }

    // Draw nodes
    for (let i = 0; i < names.length; i += 1) {
      const nm = names[i];
      const [cx, cy] = coords[i];
      const fInfo = formedNodeInfo.get(nm) || null;
      const isLeader = fInfo ? fInfo.isLeader : (leader && String(leader) === nm);
      const isTx = txOk && (lastTx.src === nm || lastTx.dst === nm);
      const isWarn = borrowedSet.has(nm) || drainingSet.has(nm);

      ctx.beginPath();
      ctx.arc(cx, cy, 22, 0, Math.PI * 2);
      ctx.fillStyle = isLeader ? "#111b15" : isTx ? "#101a20" : "#151816";
      if (ctx.fill) ctx.fill();
      ctx.lineWidth = 1.8;
      ctx.strokeStyle = isWarn ? "#ffbe28" : isLeader ? "#00e178" : isTx ? "#00c8ff" : fInfo ? "rgba(0, 225, 120, 0.55)" : "#444d47";
      ctx.stroke();

      ctx.fillStyle = "#ffffff";
      ctx.font = "600 11px ui-monospace, monospace";
      ctx.textAlign = "center";
      ctx.textBaseline = "middle";
      ctx.fillText(nm, cx, cy - 3);

      let sub;
      if (isWarn) {
        sub = "DRAIN";
      } else if (fInfo) {
        sub = fInfo.size >= 4
          ? (fInfo.isLeader ? "LEADER" : "TP" + fInfo.size)
          : (fInfo.isLeader ? "TP" + fInfo.size + " LDR" : "TP" + fInfo.size);
      } else if (isLeader) {
        sub = "LEADER";
      } else if (txOk && lastTx.src === nm) {
        sub = "TX";
      } else if (txOk && lastTx.dst === nm) {
        sub = "RX";
      } else {
        sub = tp4Active ? "TP4" : "OK";
      }
      ctx.fillStyle = isWarn ? "#ffbe28" : isLeader ? "#00e178" : isTx ? "#7be5ff" : fInfo ? "#7fe8b0" : "#8e9791";
      ctx.font = "500 8px ui-monospace, monospace";
      ctx.fillText(sub, cx, cy + 9);
    }
  }

  function sessionChip(key) {
    if (!key) return el("span", { className: "sess-chip", title: "No session key" });
    const s = String(key);
    let h1 = 5381;
    let h2 = 33;
    for (let i = 0; i < s.length; i += 1) {
      h1 = ((h1 << 5) + h1 + s.charCodeAt(i)) >>> 0;
      h2 = ((h2 << 3) + h2 + s.charCodeAt(i) * 7) >>> 0;
    }
    const c1 = CHIP_PALETTE[h1 % CHIP_PALETTE.length];
    const c2 = CHIP_PALETTE[h2 % CHIP_PALETTE.length];
    return el("span", { className: "sess-chip", title: "sticky " + s }, [
      el("span", { style: "background:" + c1 }),
      el("span", { style: "background:" + c2 }),
      el("span", { style: "background:" + c2 }),
      el("span", { style: "background:" + c1 }),
    ]);
  }

  function makeCell(label, value, sub) {
    return el("div", { className: "cell" }, [
      el("div", { className: "tile-label", textContent: label }),
      el("div", { className: "tile-val", textContent: value }),
      el("div", { className: "tile-sub", textContent: sub || "" }),
    ]);
  }

  function buildTable(tableEl, headers, rowNodes, emptyMsg, colCount) {
    const thead = el("thead", null, el("tr", null, headers.map((h) => el("th", { textContent: h }))));
    const tbody = el("tbody");
    if (rowNodes.length) {
      for (const r of rowNodes) tbody.appendChild(r);
    } else {
      tbody.appendChild(
        el("tr", null, el("td", { className: "empty-cell", colspan: colCount || headers.length, textContent: emptyMsg }))
      );
    }
    tableEl.replaceChildren(thead, tbody);
  }

  function clusterBadgeCls(val) {
    const s = String(val || "").toLowerCase();
    if (s === "tp4" || s === "tp2") return "st-tp4";
    if (s === "rdma" || s === "serving" || s === "ok" || s === "active") return "st-ok";
    if (s === "failed" || s === "stalled" || s === "down" || s === "err" || s === "error") return "st-err";
    return "st-warn";
  }

  function formatTpModeLabel(mode) {
    const m = String(mode || "").toLowerCase();
    if (m === "auto") return "Auto";
    return m.toUpperCase();
  }

  function formatLiveAllocation(modeRaw, formedGroups, liveSoloCount) {
    const counts = new Map();
    if (Array.isArray(formedGroups)) {
      for (const fg of formedGroups) {
        if (!fg || !Array.isArray(fg.members) || fg.members.length < 2) continue;
        const sz = fg.members.length;
        counts.set(sz, (counts.get(sz) || 0) + 1);
      }
    }
    const solo = Math.max(0, liveSoloCount);
    if (counts.size > 0) {
      const sizes = Array.from(counts.keys()).sort((a, b) => b - a);
      const parts = sizes.map((sz) => {
        const cnt = counts.get(sz);
        return cnt > 1 ? ("TP" + sz + "×" + cnt) : ("TP" + sz);
      });
      if (solo > 0) parts.push("TP1×" + solo);
      return parts.join(" + ");
    }
    if (modeRaw === "tp1") return "TP1×" + solo;
    return modeRaw.toUpperCase();
  }

  function evaluatePinState(manualMode, modeRaw, formedGroups, sw) {
    if (!manualMode || manualMode === "auto") return "reached";
    if (manualMode === "tp1") {
      const hasFormed = Array.isArray(formedGroups) && formedGroups.some((fg) => fg && Array.isArray(fg.members) && fg.members.length > 1);
      return (modeRaw === "tp1" && !hasFormed) ? "reached" : "switching";
    }
    const width = parseInt(manualMode.slice(2), 10);
    if (!Number.isFinite(width) || width < 2) {
      return modeRaw === manualMode ? "reached" : "switching";
    }
    const swGroups = sw && sw.groups && typeof sw.groups === "object" ? sw.groups : null;
    const desiredNames = sw && Array.isArray(sw.desired) ? sw.desired : null;
    if (!swGroups || !desiredNames) {
      return modeRaw === manualMode ? "reached" : "switching";
    }
    const desiredAtWidth = desiredNames.filter((nm) => swGroups[nm] && swGroups[nm].size === width);
    if (desiredAtWidth.length === 0) {
      return "degraded";
    }
    const desiredFormed = desiredAtWidth.filter((nm) => swGroups[nm].formed === true);
    if (desiredFormed.length < desiredAtWidth.length) {
      return "switching";
    }
    // Distinguish a fully formed single-pair cluster from a multi-pair cluster where a disjoint pair was blocked/omitted from desired.
    const coveredMembers = new Set();
    for (const nm of desiredFormed) {
      for (const m of (swGroups[nm].members || [])) coveredMembers.add(String(m));
    }
    const hasBlockedDisjointPair = Object.keys(swGroups).some((nm) => {
      const g = swGroups[nm];
      if (!g || g.size !== width || g.formed === true) return false;
      const members = Array.isArray(g.members) ? g.members : [];
      return members.length > 0 && members.every((m) => !coveredMembers.has(String(m)));
    });
    return hasBlockedDisjointPair ? "partial" : "reached";
  }

  function collectLayoutBoxes(lay) {
    const borrowed = new Set();
    const draining = new Set();
    if (!lay || typeof lay !== "object") return { borrowed: [], draining: [] };

    if (Array.isArray(lay.borrowed)) {
      for (const b of lay.borrowed) if (b) borrowed.add(String(b));
    }
    if (Array.isArray(lay.draining)) {
      for (const b of lay.draining) if (b) draining.add(String(b));
    }
    if (Array.isArray(lay.drained)) {
      for (const b of lay.drained) if (b) draining.add(String(b));
    }

    const mapObj = (lay.boxes && typeof lay.boxes === "object" && !Array.isArray(lay.boxes)) ? lay.boxes : lay;
    for (const [k, v] of Object.entries(mapObj)) {
      if (!v || typeof v !== "object" || Array.isArray(v)) continue;
      if (v.borrowed) borrowed.add(k);
      if (v.drained || v.draining) draining.add(k);
    }
    return {
      borrowed: Array.from(borrowed).sort(),
      draining: Array.from(draining).sort(),
    };
  }

  function findDisplayNode(name, boxName) {
    if (!lastDisplay || !Array.isArray(lastDisplay.nodes)) return null;
    for (const n of lastDisplay.nodes) {
      if (boxName && n.name === boxName) return n;
      if (n.name === name) return n;
    }
    return null;
  }

  function buildSegmentedMeter(pctVal, color, activeSegs, maxSegs) {
    const total = Math.max(1, maxSegs || 8);
    const active = Math.max(1, Math.min(total, activeSegs || total));
    const pct = pctVal != null && Number.isFinite(pctVal) ? Math.min(100, Math.max(0, pctVal)) : 0;
    const filledUnits = (pct / 100) * active;
    const cells = [];
    for (let i = 0; i < total; i += 1) {
      if (i >= active) {
        cells.push(el("span", { className: "seg-cell is-stop" }));
      } else {
        const fillFrac = Math.min(1, Math.max(0, filledUnits - i));
        const inner = fillFrac > 0.02
          ? el("span", { className: "seg-cell-fill", style: "width:" + (fillFrac * 100).toFixed(0) + "%;background:" + color })
          : null;
        cells.push(el("span", { className: "seg-cell" }, inner));
      }
    }
    return el("div", { className: "seg-meter" }, cells);
  }

  function renderTelemetryStrip(recordHistory) {
    const strip = document.getElementById("overview-telemetry-strip");
    const kpisWrap = document.getElementById("overview-cluster-kpis");
    if (!kpisWrap) return;

    const hasDisplay = Boolean(lastDisplay && Array.isArray(lastDisplay.nodes));
    if (strip) strip.classList.toggle("no-pixoticker", !hasDisplay);

    const backends = (lastBackends && lastBackends.backends) || {};
    const bNames = Object.keys(backends).sort();
    const dispNodes = hasDisplay ? lastDisplay.nodes : [];

    // Deduplicate host-level measurements/capacities by box so multiple backends on one host are never multiplied
    const hosts = new Map();
    let decSum = 0, decN = 0;
    let preSum = 0, preN = 0;
    let preBurstSum = 0;
    let freshestPreLast = null;
    let activeNodes = 0, prefillNodes = 0;
    const countedDispDecHosts = new Set();

    for (const name of bNames) {
      const b = backends[name] || {};
      const l = b.latest || {};
      const liveSampler = Boolean(backendsPollOk && b.ok === true);
      const hostKey = b.box || name;
      let h = hosts.get(hostKey);
      if (!h) {
        const dn = findDisplayNode(name, b.box);
        h = {
          dn,
          backends: [],
          gpu: dn && dn.gpu != null && Number.isFinite(dn.gpu) ? dn.gpu : null,
          cpu: dn && dn.cpu != null && Number.isFinite(dn.cpu) ? dn.cpu : null,
          watts: dn && dn.watts != null && Number.isFinite(dn.watts) ? dn.watts : null,
          temp: dn && dn.temp != null && Number.isFinite(dn.temp) ? dn.temp : null,
          dispMemPct: dn && dn.mem != null && Number.isFinite(dn.mem) ? dn.mem : null,
          dispMemFromAgent: Boolean(dn && dn.source === "agent" && dn.mem != null && Number.isFinite(dn.mem)),
          memUsed: 0,
          hasMemUsed: false,
          memCap: null,
          cpuCores: null,
          gpuCores: null,
          chip: null,
        };
        hosts.set(hostKey, h);
      }
      h.backends.push(name);
      if (liveSampler && h.gpu == null && l.gpu_pct != null && Number.isFinite(l.gpu_pct)) h.gpu = l.gpu_pct;
      if (liveSampler && l.memory_gb != null && Number.isFinite(l.memory_gb)) {
        h.memUsed += l.memory_gb;
        h.hasMemUsed = true;
      }
      const dn = h.dn;
      const bMemTotal = (b.mem_total_gb != null && Number.isFinite(b.mem_total_gb) && b.mem_total_gb > 0)
        ? b.mem_total_gb
        : (dn && dn.mem_total_gb != null && Number.isFinite(dn.mem_total_gb) && dn.mem_total_gb > 0 ? dn.mem_total_gb : null);
      if (h.memCap == null && bMemTotal != null) {
        h.memCap = bMemTotal;
      }
      if (h.cpuCores == null) h.cpuCores = b.cpu_cores || (dn && dn.cpu_cores) || null;
      if (h.gpuCores == null) h.gpuCores = b.gpu_cores || (dn && dn.gpu_cores) || null;
      if (h.chip == null) h.chip = b.chip || (dn && dn.chip) || null;
      const isTpFollower = dn && dn.tp != null;
      let decRate = liveSampler && l.decode_tps != null && Number.isFinite(l.decode_tps) ? l.decode_tps : null;
      let preRate = liveSampler && l.prefill_tps != null && Number.isFinite(l.prefill_tps) ? l.prefill_tps : null;
      if ((decRate == null || preRate == null) && dn && !countedDispDecHosts.has(hostKey)) {
        countedDispDecHosts.add(hostKey);
        if (decRate == null && dn.dec != null && Number.isFinite(dn.dec)) decRate = dn.dec;
        if (preRate == null && dn.pre != null && Number.isFinite(dn.pre)) preRate = dn.pre;
      }
      if (!isTpFollower) {
        if (decRate != null) { decSum += decRate; decN += 1; }
        if (preRate != null) { preSum += preRate; preN += 1; }
        if (liveSampler && l.prefill_last != null && Number.isFinite(l.prefill_last) && l.prefill_last > 0) {
          const pAge = l.prefill_last_age != null && Number.isFinite(l.prefill_last_age) ? Math.max(0, l.prefill_last_age) : 0;
          if (pAge <= 30 && (!freshestPreLast || pAge < freshestPreLast.age)) {
            freshestPreLast = { val: l.prefill_last, age: pAge };
          }
          if ((preRate == null || preRate <= 0) && pAge <= 2.5) {
            preBurstSum += l.prefill_last;
          }
        }
      }
      const runningCount = liveSampler ? (l.running || 0) : 0;
      const prefillCount = liveSampler ? (l.prefilling || 0) : 0;
      if (runningCount > 0 || (decRate || 0) > 0.5) activeNodes += 1;
      if (prefillCount > 0 || (preRate || 0) > 50) prefillNodes += 1;
    }

    let gpuSum = 0, gpuN = 0;
    let cpuSum = 0, cpuN = 0;
    let memMatchedUsed = 0, memMatchedCap = 0, memAnyUsed = 0;
    let dispMemPctSum = 0, dispMemPctN = 0;
    let wattsSum = 0, wattsN = 0, tempSum = 0, tempN = 0;
    let cpuCoresTot = 0, gpuCoresTot = 0;
    const chipCounts = new Map();

    if (hosts.size > 0) {
      for (const h of hosts.values()) {
        if (h.gpu != null) { gpuSum += h.gpu; gpuN += 1; }
        if (h.cpu != null) { cpuSum += h.cpu; cpuN += 1; }
        if (h.watts != null) { wattsSum += h.watts; wattsN += 1; }
        if (h.temp != null) { tempSum += h.temp; tempN += 1; }
        if (h.cpuCores) cpuCoresTot += h.cpuCores;
        if (h.gpuCores) gpuCoresTot += h.gpuCores;
        if (h.chip) chipCounts.set(h.chip, (chipCounts.get(h.chip) || 0) + 1);
        const hostUsed = (h.dispMemFromAgent && h.memCap != null && h.memCap > 0)
          ? (h.memCap * h.dispMemPct) / 100
          : (h.hasMemUsed ? h.memUsed : null);
        if (hostUsed != null) {
          memAnyUsed += hostUsed;
          if (h.memCap != null) {
            memMatchedUsed += hostUsed;
            memMatchedCap += h.memCap;
          }
        }
      }
    } else if (dispNodes.length) {
      for (const dn of dispNodes) {
        if (dn.gpu != null) { gpuSum += dn.gpu; gpuN += 1; }
        if (dn.cpu != null) { cpuSum += dn.cpu; cpuN += 1; }
        if (dn.mem != null) { dispMemPctSum += dn.mem; dispMemPctN += 1; }
        if (dn.watts != null) { wattsSum += dn.watts; wattsN += 1; }
        if (dn.temp != null) { tempSum += dn.temp; tempN += 1; }
        if (dn.cpu_cores) cpuCoresTot += dn.cpu_cores;
        if (dn.gpu_cores) gpuCoresTot += dn.gpu_cores;
        if (dn.chip) chipCounts.set(dn.chip, (chipCounts.get(dn.chip) || 0) + 1);
        if (!dn.tp && dn.dec != null && Number.isFinite(dn.dec)) { decSum += dn.dec; decN += 1; }
        if (!dn.tp && dn.pre != null && Number.isFinite(dn.pre)) { preSum += dn.pre; preN += 1; }
      }
    }

    const avgGpu = gpuN ? gpuSum / gpuN : null;
    const avgCpu = cpuN ? cpuSum / cpuN : null;
    // Match memory numerator & denominator strictly when backend hosts are present; only use display % in display-only mode
    const avgMem = hosts.size > 0
      ? (memMatchedCap > 0 ? Math.min(100, (100 * memMatchedUsed) / memMatchedCap) : null)
      : (dispMemPctN > 0 ? dispMemPctSum / dispMemPctN : null);
    const avgTemp = tempN ? tempSum / tempN : null;
    const decTotal = decN > 0 ? decSum : null;
    const preTotal = preN > 0 ? preSum : null;
    const preHistSample = preTotal != null ? Math.max(preTotal, preBurstSum) : (preBurstSum > 0 ? preBurstSum : null);

    if (recordHistory) {
      pushHist(clusterHist.gpu, avgGpu);
      pushHist(clusterHist.cpu, avgCpu);
      pushHist(clusterHist.mem, avgMem);
      pushHist(clusterHist.watts, wattsN ? wattsSum : null);
      pushHist(clusterHist.dec, decTotal);
      pushHist(clusterHist.pre, preHistSample);
    }

    const hostCount = hosts.size || dispNodes.length;
    const chipParts = Array.from(chipCounts.entries()).map(([ch, cnt]) => cnt + "× " + ch);
    const chipSub = chipParts.length ? chipParts.join(" + ") : (hostCount ? hostCount + " nodes" : "—");
    const coreSub = cpuCoresTot || gpuCoresTot ? (cpuCoresTot + "c / " + gpuCoresTot + "g") : (cpuN ? "host avg" : "agent off");
    const memSub = memMatchedCap > 0
      ? (Math.round(memMatchedUsed) + " / " + Math.round(memMatchedCap) + " GB")
      : (memAnyUsed > 0 ? Math.round(memAnyUsed) + " GB" : "—");
    const pwrSub = avgTemp != null ? ("avg " + avgTemp.toFixed(1) + "°C") : "agent off";

    const specs = [
      { label: "GPU", val: avgGpu != null ? Math.round(avgGpu) : "—", unit: avgGpu != null ? "%" : "", sub: chipSub, color: "#00c8ff", hist: clusterHist.gpu },
      { label: "CPU", val: avgCpu != null ? Math.round(avgCpu) : "—", unit: avgCpu != null ? "%" : "", sub: coreSub, color: "#95adff", hist: clusterHist.cpu },
      { label: "Memory", val: avgMem != null ? Math.round(avgMem) : "—", unit: avgMem != null ? "%" : "", sub: memSub, color: "#c77dff", hist: clusterHist.mem },
      { label: "Power", val: wattsN ? Math.round(wattsSum) : "—", unit: wattsN ? "W" : "", sub: pwrSub, color: "#cfd6e0", hist: clusterHist.watts },
      { label: "Decode", val: decTotal != null ? fmtRateCompact(decTotal) : "—", unit: decTotal != null ? "tok/s" : "", sub: decTotal != null ? activeNodes + " active" : "no sample", color: "#00e178", valColor: "#00e178", hist: clusterHist.dec },
      {
        label: "Prefill",
        val: (preTotal != null && preTotal > 0)
          ? fmtRateCompact(preTotal)
          : (freshestPreLast ? fmtRateCompact(freshestPreLast.val) : (preTotal != null ? fmtRateCompact(preTotal) : "—")),
        unit: (preTotal != null || freshestPreLast) ? "tok/s" : "",
        sub: (preTotal != null && preTotal > 0)
          ? (prefillNodes ? prefillNodes + " burst" : "live")
          : (freshestPreLast
              ? ("last " + (freshestPreLast.age < 1 ? "now" : (Math.round(freshestPreLast.age) + "s ago")))
              : (preTotal != null ? "quiet" : "no sample")),
        color: "#ffbe28",
        valColor: (preTotal != null && preTotal > 0) ? "#ffbe28" : (freshestPreLast ? "rgba(255, 190, 40, 0.72)" : "#ffbe28"),
        hist: clusterHist.pre,
      },
    ];

    const items = [];
    const sparkDraws = [];
    for (const s of specs) {
      const c = el("canvas", { className: "ckpi-spark", width: "46", height: "15" });
      sparkDraws.push([c, s.hist, s.color]);
      items.push(
        el("div", { className: "ckpi" }, [
          el("span", { className: "ckpi-label" }, [
            el("span", { className: "ckpi-dot", style: "background:" + s.color }),
            s.label,
          ]),
          el("span", { className: "ckpi-val", style: s.valColor ? "color:" + s.valColor : null }, [
            String(s.val),
            s.unit ? el("span", { className: "unit", textContent: s.unit }) : null,
          ]),
          el("div", { className: "ckpi-spark-row" }, [
            el("span", { className: "ckpi-sub", textContent: s.sub }),
            c,
          ]),
        ])
      );
    }
    releaseCanvases(kpisWrap);
    kpisWrap.replaceChildren(...items);
    if (activeTab === "overview") {
      scheduleDraw("telemetry", () => {
        for (const [c, hist, color] of sparkDraws) drawMiniSpark(c, hist, color);
      });
    }

    // Optional Pixoticker inline control strip (Carbon #6: pixel-art layout glyphs)
    if (hasDisplay) {
      const mirror = lastDisplay.mirror || {};
      const mBtn = document.getElementById("overview-mirror-btn");
      if (mBtn) {
        const on = Boolean(mirror.enabled);
        mBtn.classList.toggle("is-on", on);
        mBtn.textContent = on ? "● Mirror" : "○ Off";
        mBtn.dataset.enabled = on ? "1" : "0";
      }
      const layouts = Array.isArray(lastDisplay.layouts) && lastDisplay.layouts.length ? lastDisplay.layouts : DEFAULT_LAYOUTS;
      const pinned = lastDisplay.layout || "auto";
      const current = lastDisplay.current || layouts[0];
      const modesWrap = document.getElementById("overview-pixo-modes");
      if (modesWrap) {
        const btns = [];
        const autoB = el("button", {
          type: "button",
          className: "pixo-glyph-btn" + (pinned === "auto" ? " is-active" : ""),
          title: "Auto rotate layouts",
          dataset: { layout: "auto" },
          textContent: "A",
        });
        btns.push(autoB);
        const glyphDraws = [];
        for (const lName of layouts) {
          const isPinned = pinned === lName;
          const isAutoCur = pinned === "auto" && current === lName;
          const gc = el("canvas", { width: "12", height: "10" });
          const glyphColor = isPinned ? "#070908" : isAutoCur ? "#00c8ff" : "#9ba59f";
          glyphDraws.push([gc, lName, glyphColor]);
          btns.push(
            el("button", {
              type: "button",
              className: "pixo-glyph-btn" + (isPinned ? " is-active" : isAutoCur ? " is-current" : ""),
              title: "Layout: " + lName + (isAutoCur ? " (auto active)" : ""),
              dataset: { layout: lName },
            }, gc)
          );
        }
        releaseCanvases(modesWrap);
        modesWrap.replaceChildren(...btns);
        scheduleDraw("glyphs", () => {
          for (const [gc, lName, glyphColor] of glyphDraws) drawLayoutGlyph(gc, lName, glyphColor);
        });
      }
      const img = document.getElementById("overview-pixo-img");
      if (img && activeTab === "overview" && !document.hidden) {
        img.src = ROUTES.displayFrame + "?layout=" + encodeURIComponent(current) + "&t=" + frameTick;
      }
    }
  }

  function formatModelCounts(countsMap, limit) {
    const entries = Array.from(countsMap.entries()).sort((a, b) => b[1] - a[1]);
    if (!entries.length) return "";
    if (entries.length === 1) return entries[0][0];
    const shown = limit ? entries.slice(0, limit) : entries;
    const text = shown.map(([m, n]) => (n > 1 ? m + " ×" + n : m)).join(", ");
    return limit && entries.length > limit ? text + ", …" : text;
  }

  function collectNodeRequestActivity(targetNode) {
    const reqModels = new Map();
    const reqClients = new Map();
    let recentModel = null;
    if (!lastRequests || typeof lastRequests !== "object") {
      return { reqModels, reqClients, recentModel };
    }
    const inflight = Array.isArray(lastRequests.inflight) ? lastRequests.inflight : [];
    for (const r of inflight) {
      if (!r || r.group !== targetNode) continue;
      if (r.model) {
        const m = String(r.model);
        reqModels.set(m, (reqModels.get(m) || 0) + 1);
      }
      const cl = [r.ua, r.client].filter(Boolean)[0];
      if (cl) {
        const cs = String(cl);
        reqClients.set(cs, (reqClients.get(cs) || 0) + 1);
      }
    }
    const recent = Array.isArray(lastRequests.recent) ? lastRequests.recent : [];
    for (const r of recent) {
      if (r && r.group === targetNode && r.model) {
        recentModel = String(r.model);
        break;
      }
    }
    return { reqModels, reqClients, recentModel };
  }

  function renderOverviewNodes(force) {
    const wrap = document.getElementById("overview-nodes");
    if (!wrap) return;

    const groups = (lastStats && lastStats.groups) || {};
    const backends = (lastBackends && lastBackends.backends) || {};
    const names = Array.from(new Set([...Object.keys(groups), ...Object.keys(backends)])).sort();

    if (leaseFormNode !== null) {
      const clCheck = (lastStats && lastStats.cluster) || {};
      const layoutMapCheck = (lastStats && lastStats.layout && typeof lastStats.layout === "object")
        ? lastStats.layout
        : ((clCheck && clCheck.layout && typeof clCheck.layout === "object") ? clCheck.layout : {});
      const formG = groups[leaseFormNode] || {};
      const formB = backends[leaseFormNode] || {};
      const formLay = layoutMapCheck[leaseFormNode] || layoutMapCheck[formB.box || formG.box || leaseFormNode] || null;
      const formBorrowed = Boolean((formLay && formLay.borrowed) || formG.borrowed || formG.state === "borrowed");
      if (!names.includes(leaseFormNode) || formBorrowed) {
        leaseFormNode = null;
      } else if (!force) {
        return;
      }
    }

    // Exception-only header anomaly pill (Carbon #7: router health only, never sampler failures)
    const anomalyEl = document.getElementById("header-anomaly");
    if (anomalyEl) {
      const downNames = names.filter((n) => {
        const g = groups[n] || {};
        return Boolean(g.down || g.state === "down");
      });
      if (downNames.length > 0) {
        anomalyEl.textContent = (names.length - downNames.length) + "/" + names.length + " · " + downNames.join(", ") + " down";
        anomalyEl.hidden = false;
      } else {
        anomalyEl.hidden = true;
      }
    }

    if (!names.length) {
      wrap.replaceChildren(el("div", { className: "panel empty-state", textContent: "No backends configured" }));
      return;
    }

    // Compute max hardware capacities across nodes for segmented tier geometry (Carbon #3)
    let maxGpuCores = 0;
    let maxCpuCores = 0;
    let maxMemGb = 0;
    for (const n of names) {
      const b = backends[n] || {};
      const g = groups[n] || {};
      const dn = findDisplayNode(n, b.box || g.box || n);
      const gc = b.gpu_cores || (dn && dn.gpu_cores) || 0;
      const cc = b.cpu_cores || (dn && dn.cpu_cores) || 0;
      const mt = b.mem_total_gb || (dn && dn.mem_total_gb) || 0;
      if (gc > maxGpuCores) maxGpuCores = gc;
      if (cc > maxCpuCores) maxCpuCores = cc;
      if (mt > maxMemGb) maxMemGb = mt;
    }

    const cl = (lastStats && lastStats.cluster) || {};
    const leaseEnabled = Boolean(cl.lease_enabled);
    const sw = (cl.switcher && typeof cl.switcher === "object") ? cl.switcher : ((cl.switch && typeof cl.switch === "object") ? cl.switch : {});
    const modeRaw = String(cl.mode || sw.mode || "tp1").toLowerCase();
    const clusterLeader = cl.leader || sw.leader || null;

    // Detect active formed TP2 / TP4 groups so linked studios render as a unified hardware unit
    // and follower cards inherit live decode/prefill/mood state instead of looking idle.
    const formedUnits = [];
    const memberToGroup = new Map();
    const formedList = Array.isArray(sw.formed) ? sw.formed : [];
    for (const fg of formedList) {
      const members = Array.isArray(fg && fg.members) ? fg.members.filter((m) => names.includes(m)) : [];
      if (members.length < 2) continue;
      const leaderName = members[0];
      const info = {
        groupName: String((fg && (fg.group || fg.name)) || ("TP" + members.length)),
        width: members.length,
        leaderName,
        members,
      };
      formedUnits.push(info);
      for (const m of members) memberToGroup.set(m, info);
    }
    if (formedUnits.length === 0 && modeRaw === "tp4" && clusterLeader && names.includes(String(clusterLeader))) {
      const liveMembers = names.filter((n) => {
        const g = groups[n] || {};
        return !g.down && g.state !== "down";
      });
      if (liveMembers.length >= 2) {
        const ordered = [String(clusterLeader), ...liveMembers.filter((n) => n !== String(clusterLeader))];
        const info = {
          groupName: "TP4",
          width: ordered.length,
          leaderName: String(clusterLeader),
          members: ordered,
        };
        formedUnits.push(info);
        for (const m of ordered) memberToGroup.set(m, info);
      }
    }

    // Precompute per-node raw live metrics so TP followers can inherit their leader's live activity
    const layoutMap = (lastStats && lastStats.layout && typeof lastStats.layout === "object")
      ? lastStats.layout
      : ((cl && cl.layout && typeof cl.layout === "object") ? cl.layout : {});
    const fmtLeaseDur = (secs) => {
      if (secs == null || !Number.isFinite(secs) || secs < 0) return "";
      const s = Math.floor(secs);
      if (s < 60) return s + "s";
      if (s < 3600) return Math.floor(s / 60) + "m";
      const h = Math.floor(s / 3600);
      const m = Math.floor((s % 3600) / 60);
      return m > 0 ? (h + "h" + m + "m") : (h + "h");
    };
    const rawMetrics = new Map();
    for (const name of names) {
      const g = groups[name] || {};
      const b = backends[name] || {};
      const l = b.latest || {};
      const s = b.series || {};
      const w5 = b.window_5m || {};
      const boxName = b.box || g.box || name;
      const dn = findDisplayNode(name, boxName);
      const lay = layoutMap[name] || layoutMap[boxName] || null;
      const dnLatch = (dn && dn.latch && typeof dn.latch === "object") ? dn.latch : null;
      const latchJobs = Array.isArray(dnLatch && dnLatch.jobs)
        ? dnLatch.jobs.filter((j) => j && j.state !== "complete")
        : [];
      const runningGpuLatchJob = latchJobs.find((j) => j.state === "running" && j.gpu !== false) || null;
      const runningLatchJob = latchJobs.find((j) => j.state === "running") || null;
      const activeLatchJob = runningGpuLatchJob || runningLatchJob || latchJobs[0] || null;
      const isBorrowed = Boolean((lay && lay.borrowed) || g.borrowed || g.state === "borrowed");
      const latchJobRunning = Boolean(activeLatchJob && activeLatchJob.state === "running");
      const latchJobGpu = activeLatchJob && typeof activeLatchJob.gpu === "boolean" ? activeLatchJob.gpu : null;
      const isLeased = isBorrowed
        || Boolean(dnLatch && (dnLatch.isolated || dnLatch.gpu_reserved))
        || Boolean(runningGpuLatchJob);
      const isCpuLatch = !isLeased && latchJobRunning && latchJobGpu === false;
      const isQueuedLatch = !isLeased && !isCpuLatch && Boolean(activeLatchJob);
      const hasAnyLatch = isLeased || isCpuLatch || isQueuedLatch;
      const leaseWho = (lay && (lay.owner || lay.lessee))
        || (activeLatchJob && (activeLatchJob.owner || activeLatchJob.name))
        || (lay && lay.hold)
        || (lay && lay.holder != null ? "pid " + lay.holder : null)
        || (hasAnyLatch ? "latch" : null);
      let leaseElapsed = null;
      let leaseMax = null;
      if (lay && Number.isFinite(lay.start)) {
        leaseElapsed = Math.max(0, Math.floor(Date.now() / 1000 - lay.start));
        if (Number.isFinite(lay.max_s) && lay.max_s > 0) leaseMax = lay.max_s;
      } else if (activeLatchJob && Number.isFinite(activeLatchJob.elapsed_s)) {
        leaseElapsed = Math.max(0, Math.floor(activeLatchJob.elapsed_s));
      }
      const leaseDurText = leaseElapsed != null
        ? (leaseMax != null ? (fmtLeaseDur(leaseElapsed) + " / " + fmtLeaseDur(leaseMax)) : fmtLeaseDur(leaseElapsed))
        : "";
      const leaseTipParts = [];
      if (isLeased) {
        if (leaseWho) leaseTipParts.push((latchJobGpu === true || (dnLatch && dnLatch.gpu_reserved)) ? ("GPU Latch: " + leaseWho) : ("Leased by: " + leaseWho));
      } else if (isCpuLatch) {
        leaseTipParts.push("CPU-only Latch job: " + (leaseWho || "latch") + " (cluster inference unaffected)");
      } else if (isQueuedLatch) {
        leaseTipParts.push((latchJobGpu === false ? "CPU-only" : "Latch") + " job queued: " + (leaseWho || "latch"));
      }
      if (lay && lay.hold && lay.hold !== leaseWho) leaseTipParts.push("hold: " + lay.hold);
      if (lay && lay.phase) leaseTipParts.push("phase: " + lay.phase);
      if (lay && lay.holder != null) leaseTipParts.push("pid: " + lay.holder);
      if (leaseDurText) leaseTipParts.push("elapsed: " + leaseDurText);
      if (activeLatchJob) {
        const resParts = [];
        if (activeLatchJob.gpu === true) resParts.push("GPU");
        else if (activeLatchJob.gpu === false) resParts.push("CPU-only");
        if (Number.isFinite(activeLatchJob.cpu_cores)) resParts.push(activeLatchJob.cpu_cores + "c");
        if (Number.isFinite(activeLatchJob.memory_mib) && activeLatchJob.memory_mib > 0) {
          resParts.push(Math.round(activeLatchJob.memory_mib / 1024) + "G");
        }
        if (activeLatchJob.mode) resParts.push(activeLatchJob.mode);
        if (resParts.length) leaseTipParts.push(resParts.join(" · "));
        if (activeLatchJob.blocked_by) leaseTipParts.push("blocked: " + activeLatchJob.blocked_by);
        if (activeLatchJob.name && activeLatchJob.name !== leaseWho) {
          leaseTipParts.push("latch job: " + activeLatchJob.name + " (" + activeLatchJob.state + ")");
        }
      }
      if (lay && lay.cmd) leaseTipParts.push("cmd: " + lay.cmd);
      const leaseTooltip = leaseTipParts.join(" · ");

      const isDown = Boolean(g.down || g.state === "down");
      const isLeasedOffline = isDown && isLeased;
      const isHardDown = isDown && !isLeased;
      const samplerDown = Boolean(!isDown && lastBackends && Object.prototype.hasOwnProperty.call(backends, name) && b.ok === false);
      const liveSampler = Boolean(backendsPollOk && b.ok === true);
      const dec = dn && dn.dec != null ? dn.dec : (liveSampler ? l.decode_tps : null);
      const pre = dn && dn.pre != null ? dn.pre : (liveSampler ? l.prefill_tps : null);
      const preLastAge = liveSampler && l.prefill_last_age != null && Number.isFinite(l.prefill_last_age) ? Math.max(0, l.prefill_last_age) : null;
      const preLast = liveSampler && l.prefill_last != null && Number.isFinite(l.prefill_last) && l.prefill_last > 0 && (preLastAge == null || preLastAge <= 30)
        ? l.prefill_last
        : null;
      const running = liveSampler && l.running != null ? l.running : (g.inflight || 0);
      const waiting = (liveSampler && Number.isFinite(l.waiting)) ? l.waiting : null;
      const prefilling = liveSampler ? (l.prefilling || 0) : 0;
      const isBurst = !isDown && (prefilling > 0 || (pre != null && pre > 100));
      const isActive = !isDown && (running > 0 || (waiting != null && waiting > 0) || isBurst || (dec != null && dec > 0.5));
      const mood = isHardDown ? "down" : isLeasedOffline ? "sleep" : isBurst ? "burst" : isActive ? "busy" : "sleep";
      const gpuPct = dn && dn.gpu != null ? dn.gpu : (liveSampler ? l.gpu_pct : null);
      const cpuPct = dn && dn.cpu != null ? dn.cpu : null;
      const memGb = liveSampler ? l.memory_gb : null;
      const memTotal = b.mem_total_gb || (dn && dn.mem_total_gb) || null;
      const nodeChip = b.chip || (dn && dn.chip) || null;
      const nodeCpuCores = b.cpu_cores || (dn && dn.cpu_cores) || null;
      const nodeGpuCores = b.gpu_cores || (dn && dn.gpu_cores) || null;
      const hostMemPct = (dn && dn.mem != null && Number.isFinite(dn.mem)) ? dn.mem : null;
      const hostMemGb = (hostMemPct != null && memTotal != null && memTotal > 0) ? (memTotal * hostMemPct) / 100 : null;
      const dispMemGb = hostMemGb != null ? hostMemGb : memGb;
      const memPct = hostMemPct != null ? hostMemPct : (memGb != null && memTotal ? Math.min(100, (100 * memGb) / memTotal) : null);
      const scBox = (lastStats && lastStats.sidecar && lastStats.sidecar.enabled && lastStats.sidecar.boxes)
        ? lastStats.sidecar.boxes[name] || null
        : null;
      const scOwner = scBox && scBox.owner ? String(scBox.owner) : "primary";
      const scLoaded = (scBox && Array.isArray(scBox.loaded_models)) ? scBox.loaded_models.filter(Boolean).map(String) : [];
      const scInflight = (scBox && Number.isFinite(scBox.sidecar_inflight)) ? scBox.sidecar_inflight : 0;
      const scIdleS = (scBox && Number.isFinite(scBox.idle_s)) ? scBox.idle_s : null;
      const hasSidecar = Boolean(scBox && (scOwner !== "primary" || scLoaded.length > 0 || scInflight > 0));
      const temp = dn && dn.temp != null ? dn.temp : null;
      const watts = dn && dn.watts != null ? dn.watts : null;
      const hitRate = w5.cache_hit_rate != null ? w5.cache_hit_rate : null;
      const sessions = Array.isArray(b.sessions) ? b.sessions : [];
      const stickyCount = g.sessions || sessions.length || 0;

      rawMetrics.set(name, {
        g, b, l, s, w5, boxName, dn, dnLatch,
        isBorrowed, isDown, isHardDown, isLeased, isLeasedOffline, isCpuLatch, isQueuedLatch, hasAnyLatch, latchJobGpu,
        leaseWho, leaseDurText, leaseTooltip, lay,
        samplerDown, liveSampler,
        dec, pre, preLast, preLastAge, running, waiting, prefilling, isBurst, isActive, mood,
        gpuPct, cpuPct, memGb, hostMemGb, dispMemGb, hostMemPct, memTotal, memPct, nodeChip, nodeCpuCores, nodeGpuCores, temp, watts, hitRate,
        scOwner, scLoaded, scInflight, scIdleS, hasSidecar,
        sessions, stickyCount,
      });
    }

    const draws = [];

    const buildNodeCard = (name) => {
      const rm = rawMetrics.get(name);
      const tpInfo = memberToGroup.get(name) || null;
      const isTpFollower = Boolean(tpInfo && tpInfo.leaderName !== name && !rm.isDown);
      const isTpLeader = Boolean(tpInfo && tpInfo.leaderName === name && !rm.isDown);
      const leadRm = isTpFollower ? rawMetrics.get(tpInfo.leaderName) : null;

      const {
        g, b, s, boxName, dnLatch, isBorrowed, isDown, isHardDown, isLeased, isLeasedOffline,
        isCpuLatch, isQueuedLatch, hasAnyLatch, latchJobGpu,
        leaseWho, leaseDurText, leaseTooltip, lay,
        gpuPct, cpuPct, memGb, hostMemGb, dispMemGb, hostMemPct, memTotal, memPct, nodeChip, nodeCpuCores, nodeGpuCores, temp, watts,
        scOwner, scLoaded, scInflight, scIdleS, hasSidecar,
      } = rm;
      const samplerDown = isTpFollower ? false : rm.samplerDown;
      const dec = isTpFollower && leadRm ? leadRm.dec : rm.dec;
      const pre = isTpFollower && leadRm ? leadRm.pre : rm.pre;
      const preLast = isTpFollower && leadRm ? leadRm.preLast : rm.preLast;
      const preLastAge = isTpFollower && leadRm ? leadRm.preLastAge : rm.preLastAge;
      const running = isTpFollower && leadRm ? leadRm.running : rm.running;
      const waiting = isTpFollower && leadRm ? leadRm.waiting : rm.waiting;
      const prefilling = isTpFollower && leadRm ? leadRm.prefilling : rm.prefilling;
      const isActive = isTpFollower && leadRm ? leadRm.isActive : rm.isActive;
      const mood = isTpFollower && leadRm ? (leadRm.isDown ? "sleep" : leadRm.mood) : rm.mood;
      const hitRate = isTpFollower && leadRm ? leadRm.hitRate : rm.hitRate;
      const sparkSeries = isTpFollower && leadRm
        ? { decode_tps: leadRm.s.decode_tps, prefill_tps: leadRm.s.prefill_tps, gpu_pct: s.gpu_pct }
        : s;

      // Compact silicon spec line (honoring user's explicit CPU/GPU core spec request!)
      const specParts = [];
      if (nodeChip) specParts.push(nodeChip);
      if (nodeCpuCores || nodeGpuCores) {
        specParts.push((nodeCpuCores ? nodeCpuCores + "c" : "?") + "/" + (nodeGpuCores ? nodeGpuCores + "g" : "?"));
      }
      if (memTotal) specParts.push(Math.round(memTotal) + "G");
      const fullSpecTitle = [
        nodeChip || null,
        nodeCpuCores ? nodeCpuCores + " CPU cores" : null,
        nodeGpuCores ? nodeGpuCores + " GPU cores" : null,
        memTotal ? Math.round(memTotal) + " GB unified" : null,
        b.at || g.at || null,
      ].filter(Boolean).join(" · ");

      const segMax = 8;
      const gpuSegs = maxGpuCores && nodeGpuCores ? Math.max(2, Math.round((nodeGpuCores / maxGpuCores) * segMax)) : segMax;
      const cpuSegs = maxCpuCores && nodeCpuCores ? Math.max(2, Math.round((nodeCpuCores / maxCpuCores) * segMax)) : segMax;
      const memSegs = maxMemGb && memTotal ? Math.max(2, Math.round((memTotal / maxMemGb) * segMax)) : segMax;

      const faceCanvas = el("canvas", { className: "pixel-face-canvas", width: "38", height: "26" });
      const sparkCanvas = el("canvas", { className: "node-spark-canvas", height: "40" });
      const ringCanvas = el("canvas", { className: "ring-canvas", width: "14", height: "14" });
      draws.push({ faceCanvas, mood, sparkCanvas, s: sparkSeries, ringCanvas, hitRate });

      // Model summary (requested inflight > active session > loaded backend > recent requested) + client summary
      const targetNode = isTpFollower && tpInfo ? tpInfo.leaderName : name;
      const reqAct = collectNodeRequestActivity(targetNode);
      const sessions = isTpFollower && leadRm ? leadRm.sessions : rm.sessions;
      const stickyCount = isTpFollower && leadRm ? leadRm.stickyCount : rm.stickyCount;
      const sessModels = new Map();
      const clientCounts = new Map();
      for (const sess of sessions) {
        if (sess.model) {
          const sm = String(sess.model);
          sessModels.set(sm, (sessModels.get(sm) || 0) + 1);
        }
        const cn = sess.client || "";
        if (cn) clientCounts.set(cn, (clientCounts.get(cn) || 0) + 1);
      }
      const loadedModel = (isTpFollower && leadRm ? leadRm.b.model : null) || b.model || null;

      let modelLabel = "";
      let modelTitle = "";
      let modelState = "empty";
      if (!isDown && reqAct.reqModels.size > 0) {
        modelLabel = formatModelCounts(reqAct.reqModels, 2);
        modelState = "active";
        modelTitle = "Requested: " + formatModelCounts(reqAct.reqModels, 0)
          + (loadedModel && (reqAct.reqModels.size > 1 || !reqAct.reqModels.has(String(loadedModel)))
            ? " · Loaded: " + String(loadedModel)
            : "");
      } else if (!isDown && sessModels.size > 0) {
        modelLabel = formatModelCounts(sessModels, 2);
        modelState = "active";
        modelTitle = "Active: " + formatModelCounts(sessModels, 0);
      } else if (loadedModel) {
        modelLabel = String(loadedModel);
        modelState = (!isDown && isActive) ? "active" : "idle";
        modelTitle = "Loaded: " + String(loadedModel)
          + (reqAct.recentModel && reqAct.recentModel !== String(loadedModel)
            ? " · Last requested: " + reqAct.recentModel
            : "");
      } else if (reqAct.recentModel) {
        modelLabel = reqAct.recentModel;
        modelState = "idle";
        modelTitle = "Last requested: " + reqAct.recentModel;
      }

      const activeClients = clientCounts.size > 0 ? clientCounts : reqAct.reqClients;
      let clientLabel = "";
      if (isLeasedOffline) {
        const whoText = leaseWho || "latch";
        clientLabel = "latch: " + whoText + (leaseDurText ? " · " + leaseDurText : "");
      } else if (isDown) {
        clientLabel = g.last_error || b.note || "offline";
      } else if (isTpFollower && tpInfo) {
        clientLabel = "TP" + tpInfo.width + " linked → " + tpInfo.leaderName;
      } else if (activeClients.size > 0) {
        clientLabel = Array.from(activeClients.entries())
          .map(([c, n]) => (n > 1 ? c + " ×" + n : c))
          .slice(0, 2)
          .join(", ");
      } else if (hasAnyLatch && leaseWho) {
        const prefix = isCpuLatch ? "cpu: " : isQueuedLatch ? "queued: " : "latch: ";
        clientLabel = prefix + leaseWho + (leaseDurText ? " · " + leaseDurText : "");
      }

      const waitingCount = waiting != null ? waiting : 0;
      const pipCount = Math.max(4, Math.min(8, Math.max(running + prefilling + waitingCount, stickyCount)));
      const pips = [];
      let remWait = waitingCount;
      let remPre = prefilling;
      let remDec = Math.max(0, running - prefilling);
      let remWarm = Math.max(0, stickyCount - running);
      for (let p = 0; p < pipCount; p += 1) {
        if (remWait > 0) { pips.push(el("span", { className: "pip wait", title: "Queued (waiting)" })); remWait -= 1; }
        else if (remPre > 0) { pips.push(el("span", { className: "pip pre", title: "Prefilling" })); remPre -= 1; }
        else if (remDec > 0) { pips.push(el("span", { className: "pip dec", title: "Decoding" })); remDec -= 1; }
        else if (remWarm > 0) { pips.push(el("span", { className: "pip warm", title: "Warm sticky prefix" })); remWarm -= 1; }
        else { pips.push(el("span", { className: "pip", title: "Free slot" })); }
      }

      const tempCls = temp != null ? (temp >= 85 ? "temp-hot" : temp >= 70 ? "temp-warm" : "") : "";
      const headBadges = [];
      if (isTpLeader && tpInfo) {
        headBadges.push(el("span", { className: "badge st-ok", textContent: "TP" + tpInfo.width + " Leader" }));
      } else if (isTpFollower && tpInfo) {
        headBadges.push(el("span", {
          className: "badge " + (isActive ? "st-ok" : "st-info"),
          title: "Tensor-parallel rank linked to " + tpInfo.leaderName,
          textContent: "TP" + tpInfo.width + " → " + tpInfo.leaderName,
        }));
      } else if (clusterLeader && String(clusterLeader) === name) {
        headBadges.push(el("span", { className: "badge st-ok", textContent: "Leader" }));
      }
      if (!isTpFollower && waiting != null && waiting > 0) {
        headBadges.push(
          el("span", {
            className: "badge " + (waiting >= 3 ? "st-err" : "st-warn"),
            title: waiting + " queued · " + running + " running · " + prefilling + " prefilling",
            textContent: "Q " + waiting,
          })
        );
      }
      const shortWho = leaseWho && leaseWho.length > 18 ? leaseWho.slice(0, 16) + "…" : leaseWho;
      if (isLeasedOffline) {
        headBadges.push(el("span", {
          className: "badge st-lease",
          title: leaseTooltip || "Node leased via Latch",
          textContent: "LEASED",
        }));
      } else if (isHardDown) {
        headBadges.push(el("span", { className: "badge st-err", textContent: "DOWN" }));
      } else {
        if (isLeased) {
          const prefix = (latchJobGpu === true || (dnLatch && dnLatch.gpu_reserved)) ? "LATCH GPU" : "LATCH";
          headBadges.push(el("span", {
            className: "badge st-lease",
            title: leaseTooltip || "Exclusive Latch lease on this node",
            textContent: shortWho ? (prefix + " · " + shortWho) : prefix,
          }));
        } else if (isCpuLatch) {
          headBadges.push(el("span", {
            className: "badge st-latch-cpu",
            title: leaseTooltip || "CPU-only Latch job on this node",
            textContent: shortWho ? ("CPU · " + shortWho) : "LATCH CPU",
          }));
        } else if (isQueuedLatch) {
          const prefix = latchJobGpu === false ? "CPU Q" : "LATCH Q";
          headBadges.push(el("span", {
            className: "badge st-latch-queued",
            title: leaseTooltip || "Queued Latch job on this node",
            textContent: shortWho ? (prefix + " · " + shortWho) : prefix,
          }));
        }
        if (hasSidecar) {
          const scLabel = (scOwner === "switching_to_sidecar" || scOwner === "switching_to_primary")
            ? "Switching"
            : (scInflight > 0 ? ("Sidecar · " + scInflight + "r") : "Sidecar");
          const scTipParts = ["Sidecar (" + scOwner + ")"];
          if (scLoaded.length) scTipParts.push("Loaded: " + scLoaded.join(", "));
          if (scIdleS != null) scTipParts.push("idle " + Math.round(scIdleS) + "s");
          headBadges.push(el("span", {
            className: "badge st-sidecar",
            title: scTipParts.join(" · "),
            textContent: scLabel,
          }));
        }
        if (samplerDown) {
          headBadges.push(el("span", { className: "badge st-warn", title: b.note || "Metrics sampler unavailable", textContent: "metrics off" }));
        }
      }

      const primaryUnloaded = scOwner === "sidecar" && memGb != null && memGb < 32;
      const showSidecarChip = scLoaded.length > 0 && !primaryUnloaded;
      const effectiveModelLabel = primaryUnloaded && scLoaded.length ? scLoaded.join(" + ") : (modelLabel || "—");
      const effectiveModelTitle = primaryUnloaded && scLoaded.length
        ? ("Sidecar loaded: " + scLoaded.join(", "))
        : (modelTitle || modelLabel || "");
      const effectiveModelState = primaryUnloaded && scLoaded.length
        ? (scInflight > 0 ? "active" : "idle")
        : modelState;

      let memRowTitle = "Unified memory";
      if (hostMemGb != null && memTotal != null) {
        const parts = ["Host RAM: " + Math.round(hostMemGb) + " / " + Math.round(memTotal) + " GB (" + Math.round(hostMemPct) + "%)"];
        if (memGb != null) {
          parts.push("Primary engine: " + Math.round(memGb) + " GB");
          const otherGb = Math.round(hostMemGb - memGb);
          if (otherGb >= 2) {
            parts.push((scLoaded.length ? "Sidecar + OS" : "Other / OS") + ": ~" + otherGb + " GB" + (scLoaded.length ? " (" + scLoaded.join(", ") + ")" : ""));
          }
        }
        memRowTitle = parts.join(" · ");
      } else if (memGb != null) {
        memRowTitle = "Primary engine: " + Math.round(memGb) + (memTotal ? " / " + Math.round(memTotal) + " GB" : " GB");
      }

      const cardCls = "node-card"
        + (isLeasedOffline ? " is-leased" : isHardDown ? " is-down" : !isActive ? " is-idle" : "")
        + (isLeased && !isLeasedOffline ? " is-leased" : "")
        + (tpInfo ? " is-tp-member" : "")
        + (isTpFollower ? " is-tp-follower" : "");
      const pendingLeaseAct = pendingLeaseNodes.get(name) || null;
      const retEntry = returningLeaseNodes.get(name) || null;
      const curKey = leaseKey(lay);
      const isReturning = Boolean(
        retEntry
        && isBorrowed
        && Date.now() - retEntry.since <= 180000
        && retEntry.holder === curKey.holder
        && retEntry.start === curKey.start
        && retEntry.cmd === curKey.cmd
      );
      if (retEntry && !isReturning) returningLeaseNodes.delete(name);
      const leaseErrMsg = leaseErrors.get(name) || null;
      const leaseBarChildren = [];
      if (leaseEnabled) {
        const isUiLease = Boolean(lay && lay.ui_lease);
        if (isBorrowed) {
          const ph = lay && lay.phase ? String(lay.phase) : "leased";
          const statusText = pendingLeaseAct === "release"
            ? "releasing…"
            : isReturning
              ? "returning to service…"
              : !isUiLease
                ? "CLI lease (" + ph + ")"
                : ph === "stopped"
                  ? "unloaded · RAM free"
                  : ph === "drain"
                    ? "draining…"
                    : ph === "hold"
                      ? "holding Latch…"
                      : "leased";
          const relBtn = isUiLease ? el("button", {
            type: "button",
            className: "node-lease-btn is-release",
            disabled: pendingLeaseAct !== null || isReturning,
            textContent: pendingLeaseAct === "release"
              ? "Releasing…"
              : isReturning
                ? "Returning…"
                : "Release",
            title: isReturning
              ? "Reloading model and returning " + name + " to service"
              : "Release Latch lease and return " + name + " to service",
          }) : null;
          if (relBtn) relBtn.addEventListener("click", () => { releaseNodeLease(name, lay); });
          leaseBarChildren.push(el("div", { className: "node-lease-row" }, [
            el("span", { className: "node-lease-state mono", textContent: statusText }),
            relBtn,
          ]));
        } else if (leaseFormNode === name) {
          const ownerInput = el("input", {
            type: "text",
            className: "node-lease-input mono",
            placeholder: "owner (optional)",
            maxlength: "48",
            "aria-label": "Lease owner label",
            value: leaseOwnerDraft,
          });
          ownerInput.value = leaseOwnerDraft;
          ownerInput.addEventListener("input", () => { leaseOwnerDraft = ownerInput.value; });

          const durSelect = el("select", {
            className: "node-lease-select mono",
            "aria-label": "Lease duration",
          }, [
            el("option", { value: "900", textContent: "15m" }),
            el("option", { value: "3600", textContent: "1h" }),
            el("option", { value: "14400", textContent: "4h" }),
            el("option", { value: "0", textContent: "Manual (24h max)" }),
          ]);
          durSelect.value = leaseDurationDraft;
          durSelect.addEventListener("change", () => { leaseDurationDraft = durSelect.value; });

          const submitBtn = el("button", {
            type: "button",
            className: "node-lease-btn is-primary",
            disabled: pendingLeaseAct !== null,
            textContent: pendingLeaseAct === "acquire" ? "Leasing…" : "Lease node",
          });
          submitBtn.addEventListener("click", () => {
            acquireNodeLease(name, leaseOwnerDraft, Number(leaseDurationDraft));
          });

          const cancelBtn = el("button", {
            type: "button",
            className: "node-lease-btn",
            disabled: pendingLeaseAct !== null,
            textContent: "Cancel",
          });
          cancelBtn.addEventListener("click", () => {
            leaseFormNode = null;
            leaseErrors.delete(name);
            renderOverviewNodes(true);
          });

          leaseBarChildren.push(el("div", { className: "node-lease-form" }, [
            el("div", { className: "node-lease-fields" }, [ownerInput, durSelect]),
            el("div", {
              className: "node-lease-note",
              textContent: "Unloads sushi & sidecar models (frees RAM) and holds Latch until released or expired.",
            }),
            el("div", { className: "node-lease-actions" }, [submitBtn, cancelBtn]),
          ]));
        } else {
          const leaseBtn = el("button", {
            type: "button",
            className: "node-lease-btn",
            disabled: pendingLeaseAct !== null,
            textContent: pendingLeaseAct === "acquire" ? "Leasing…" : "Lease",
            title: "Unload model to free RAM and hold Latch on " + name,
          });
          leaseBtn.addEventListener("click", () => {
            leaseFormNode = name;
            leaseOwnerDraft = safeGetStorage(LEASE_OWNER_SLOT) || "";
            leaseErrors.delete(name);
            renderOverviewNodes(true);
          });
          leaseBarChildren.push(el("div", { className: "node-lease-row is-idle" }, [leaseBtn]));
        }
      }
      if (leaseErrMsg) {
        leaseBarChildren.push(el("div", { className: "node-lease-err", textContent: leaseErrMsg }));
      }
      const leaseBarNode = leaseBarChildren.length
        ? el("div", { className: "node-lease-bar" }, leaseBarChildren)
        : null;

      return el("article", { className: cardCls }, [
          el("div", { className: "node-head", title: fullSpecTitle }, [
            el("div", { className: "node-head-top" }, [
              el("div", { className: "node-ident" }, [
                el("span", { className: "node-tag", textContent: name }),
                el("span", { className: "node-host", textContent: boxName }),
              ]),
              headBadges.length ? el("div", { className: "panel-pills" }, headBadges) : null,
            ]),
            specParts.length
              ? el("div", { className: "node-spec", textContent: specParts.join(" · ") })
              : el("div", { className: "node-spec", textContent: b.at || g.at || "—" }),
            el("div", { className: "node-model-row" }, [
              el("div", {
                className: "node-model" + (effectiveModelState === "empty" ? " is-empty" : effectiveModelState === "idle" ? " is-idle" : ""),
                title: effectiveModelTitle,
                textContent: effectiveModelLabel,
              }),
              showSidecarChip
                ? el("span", {
                    className: "node-sidecar-tag",
                    title: "Sidecar loaded: " + scLoaded.join(", "),
                    textContent: "+ " + scLoaded.map(fmtModelShort).join(", "),
                  })
                : null,
            ]),
          ]),

          el("div", { className: "node-oled" }, [
            el("div", { className: "oled-hero" }, [
              el("div", { className: "oled-rates" }, isLeasedOffline ? [
                el("div", { className: "rate-block", title: leaseTooltip || "Node leased via Latch" }, [
                  el("span", { className: "rate-label pre", textContent: "Latch Lease" }),
                  el("span", { className: "rate-num is-lease", textContent: shortWho || "held" }),
                ]),
                el("div", { className: "rate-block", title: leaseTooltip || "" }, [
                  el("span", { className: "rate-label", textContent: lay && lay.phase ? lay.phase : "Elapsed" }),
                  el("span", { className: "rate-num is-lease", textContent: leaseDurText || "active" }),
                ]),
              ] : [
                el("div", { className: "rate-block" }, [
                  el("span", { className: "rate-label dec", textContent: isTpFollower ? "TP Decode" : "Decode" }),
                  el("span", { className: "rate-num" }, [
                    isDown ? "OFF" : fmtRateCompact(dec),
                    !isDown && dec != null ? el("span", { className: "rate-unit", textContent: "t/s" }) : null,
                  ]),
                ]),
                el("div", {
                  className: "rate-block",
                  title: (!isDown && !(pre != null && pre > 0) && preLast != null)
                    ? ("Last prefill: " + fmtInt(Math.round(preLast)) + " tok/s (" + (preLastAge != null && preLastAge >= 1 ? Math.round(preLastAge) + "s ago" : "just now") + ")")
                    : "",
                }, [
                  el("span", { className: "rate-label pre", textContent: isTpFollower ? "TP Prefill" : "Prefill" }),
                  el("span", { className: "rate-num" + (!isDown && !(pre != null && pre > 0) && preLast != null ? " is-last" : "") }, [
                    isDown ? "—" : ((pre != null && pre > 0) ? fmtRateCompact(pre) : (preLast != null ? fmtRateCompact(preLast) : fmtRateCompact(pre))),
                    !isDown && (pre != null || preLast != null) ? el("span", { className: "rate-unit", textContent: "t/s" }) : null,
                  ]),
                ]),
              ]),
              el("div", { className: "pixel-face-box " + mood, title: mood }, faceCanvas),
            ]),

            el("div", { className: "node-spark-wrap" }, sparkCanvas),

            el("div", { className: "hw-bars" }, [
              el("div", { className: "hw-row", title: "GPU utilization" }, [
                el("span", { className: "hw-key gpu", textContent: "G" }),
                buildSegmentedMeter(gpuPct, "#00c8ff", gpuSegs, segMax),
                el("span", { className: "hw-val", textContent: gpuPct != null ? Math.round(gpuPct) + "%" : "—" }),
              ]),
              el("div", { className: "hw-row", title: "CPU utilization" }, [
                el("span", { className: "hw-key cpu", textContent: "C" }),
                buildSegmentedMeter(cpuPct, "#95adff", cpuSegs, segMax),
                el("span", { className: "hw-val", textContent: cpuPct != null ? Math.round(cpuPct) + "%" : "—" }),
              ]),
              el("div", { className: "hw-row", title: memRowTitle }, [
                el("span", { className: "hw-key mem", textContent: "M" }),
                buildSegmentedMeter(memPct, memPct != null && memPct > 90 ? "#ff6452" : "#c77dff", memSegs, segMax),
                el("span", { className: "hw-val" }, [
                  memPct != null ? Math.round(memPct) + "% " : "",
                  el("span", { className: "dim", textContent: dispMemGb != null ? Math.round(dispMemGb) + "G" : "—" }),
                ]),
              ]),
            ]),

            el("div", { className: "oled-foot" }, [
              el("div", { className: "oled-env" }, [
                el("span", { className: tempCls, textContent: temp != null ? Math.round(temp) + "°C" : "—" }),
                el("span", { textContent: watts != null ? Math.round(watts) + "W" : "—" }),
              ]),
              el("div", { className: "cache-ring-wrap", title: "5m prefix cache hit rate" }, [
                ringCanvas,
                el("span", { textContent: hitRate != null ? (hitRate * 100).toFixed(1) + "%" : "—" }),
              ]),
            ]),
          ]),

          el("div", { className: "node-chassis-foot" }, [
            el("span", {
              className: "node-client" + (clientLabel ? "" : " is-empty") + (isLeased ? " is-leased" : isCpuLatch ? " is-latch-cpu" : isTpFollower ? " is-tp-link" : ""),
              title: hasAnyLatch && leaseTooltip ? leaseTooltip : (clientLabel || ""),
              textContent: clientLabel || "—",
            }),
            el("div", { className: "node-slots-wrap" }, [
              (!isDown && (running > 0 || (waiting != null && waiting > 0)))
                ? el("span", {
                    className: "node-q-stat" + (waiting != null && waiting >= 3 ? " is-hot" : waiting != null && waiting > 0 ? " is-warm" : ""),
                    title: running + " running" + (waiting != null ? " · " + waiting + " queued" : ""),
                    textContent: waiting != null && waiting > 0 ? (running + "r · " + waiting + "q") : (running + "r"),
                  })
                : null,
              el("div", { className: "slot-pips", title: running + " active" + (waiting != null ? " · " + waiting + " queued" : "") + " · " + stickyCount + " sticky" }, pips),
            ]),
          ]),
          leaseBarNode,
        ]);
    };

    const gridItems = [];
    const emittedGroups = new Set();
    for (const name of names) {
      const grp = memberToGroup.get(name);
      if (grp) {
        if (emittedGroups.has(grp)) continue;
        emittedGroups.add(grp);
        const leadRm = rawMetrics.get(grp.leaderName);
        const grpActive = Boolean(leadRm && leadRm.isActive);
        const grpWatts = grp.members.reduce((acc, m) => {
          const rm = rawMetrics.get(m);
          return rm && rm.watts != null ? acc + rm.watts : acc;
        }, 0);
        const hasWatts = grp.members.some((m) => {
          const rm = rawMetrics.get(m);
          return rm && rm.watts != null;
        });
        const gpuVals = grp.members
          .map((m) => rawMetrics.get(m))
          .filter((rm) => rm && rm.gpuPct != null)
          .map((rm) => rm.gpuPct);
        const avgGpu = gpuVals.length ? Math.round(gpuVals.reduce((a, b) => a + b, 0) / gpuVals.length) : null;
        const metaParts = [];
        if (leadRm && leadRm.dec != null && leadRm.dec > 0.5) metaParts.push(fmtRateCompact(leadRm.dec) + " t/s");
        else if (leadRm && leadRm.pre != null && leadRm.pre > 10) metaParts.push("prefill " + fmtRateCompact(leadRm.pre) + " t/s");
        if (avgGpu != null) metaParts.push(avgGpu + "% GPU");
        if (hasWatts) metaParts.push(Math.round(grpWatts) + "W");
        if (leadRm && leadRm.running > 0) metaParts.push(leadRm.running + " active");

        const railTitle = "TP" + grp.width + " LINKED"
          + (grp.groupName && grp.groupName !== ("TP" + grp.width) ? " · " + grp.groupName : "")
          + " · " + grp.members.join(" + ");

        gridItems.push(
          el("div", {
            className: "tp-group-chassis is-tp" + grp.width + (grpActive ? " is-active" : " is-quiet"),
            dataset: { tpGroup: grp.groupName },
          }, [
            el("div", { className: "tp-group-rail mono" }, [
              el("span", { className: "tp-group-rail-left" }, [
                el("span", { className: "tp-link-dot" }),
                el("span", { textContent: railTitle }),
              ]),
              metaParts.length
                ? el("span", { className: "tp-group-rail-right", textContent: metaParts.join(" · ") })
                : el("span", { className: "tp-group-rail-right", textContent: "formed · ready" }),
            ]),
            el("div", { className: "tp-group-cards is-cols-" + grp.members.length }, grp.members.map(buildNodeCard)),
          ])
        );
      } else {
        gridItems.push(buildNodeCard(name));
      }
    }

    releaseCanvases(wrap);
    wrap.replaceChildren(...gridItems);
    if (activeTab === "overview") {
      scheduleDraw("nodes", () => {
        for (const d of draws) {
          drawPixelFace(d.faceCanvas, d.mood);
          drawNodeSpark(d.sparkCanvas, d.s.decode_tps, d.s.gpu_pct, d.s.prefill_tps);
          drawRing(d.ringCanvas, d.hitRate, "#00e178");
        }
      });
    }
  }

  function renderClusterStrip(d) {
    const card = document.getElementById("overview-cluster-card");
    if (!card) return;
    const prevHidden = card.hidden;
    const cl = d && typeof d.cluster === "object" ? d.cluster : null;
    if (!cl || !cl.enabled) {
      card.hidden = true;
      if (!prevHidden) layoutOverviewGrid(false);
      return;
    }
    card.hidden = false;
    if (prevHidden) layoutOverviewGrid(false);

    const sw = (cl.switcher && typeof cl.switcher === "object") ? cl.switcher : ((cl.switch && typeof cl.switch === "object") ? cl.switch : {});
    const adm = (cl.admission && typeof cl.admission === "object") ? cl.admission : null;
    const pf = (cl.peer_fetch && typeof cl.peer_fetch === "object") ? cl.peer_fetch : {};
    const mv = (cl.mover && typeof cl.mover === "object") ? cl.mover : {};
    const wd = (cl.watchdog && typeof cl.watchdog === "object") ? cl.watchdog : {};
    const lay = (cl.layout && typeof cl.layout === "object") ? cl.layout : ((d.layout && typeof d.layout === "object") ? d.layout : {});

    const modeRaw = String(cl.mode || sw.mode || "tp1").toLowerCase();
    const manualMode = String(sw.manual_mode || "auto").toLowerCase();
    const availModes = Array.isArray(sw.available_modes)
      ? sw.available_modes.map((m) => String(m).toLowerCase()).filter(Boolean)
      : [];
    const formedGroups = Array.isArray(sw.formed) ? sw.formed : [];
    const modeLabel = modeRaw.toUpperCase();
    const isTp4 = modeRaw === "tp4";
    const canControlMode = sw.enabled !== false && availModes.length > 1;
    const nVal = cl.N != null ? cl.N : (sw.N != null ? sw.N : (cl.n != null ? cl.n : sw.n));
    const swState = String(cl.state || sw.state || "idle");
    const leader = cl.leader != null ? cl.leader : sw.leader;
    const upBlocker = cl.up_blocker != null ? cl.up_blocker : sw.up_blocker;
    const switchesUp = numOr(sw.switches_up != null ? sw.switches_up : cl.switches_up, 0);
    const switchesDown = numOr(sw.switches_down != null ? sw.switches_down : cl.switches_down, 0);
    const aborts = numOr(sw.aborts != null ? sw.aborts : cl.aborts, 0);
    const transport = String(pf.transport || cl.transport || "auto");

    const wdStalled = numOr(wd.stalled != null ? wd.stalled : (wd.stalls != null ? wd.stalls : wd.stall_count), 0);
    const wdRestarted = numOr(
      wd.restarted != null ? wd.restarted
        : (wd.restarts != null ? wd.restarts
          : (wd.restarts_ordered != null ? wd.restarts_ordered : sw.restarts_ordered)),
      0
    );

    const wdDot = document.getElementById("overview-wd-dot");
    if (wdDot) {
      wdDot.className = "wd-dot" + (wdStalled > 0 ? " is-err" : (mv.enabled === false && wd.enabled === false ? " is-warn" : ""));
      wdDot.title = "Watchdog: " + wdStalled + " stalled · " + wdRestarted + " restarted";
    }

    const metaEl = document.getElementById("overview-cluster-meta");
    if (metaEl) {
      const parts = ["N=" + (nVal != null ? nVal : 0)];
      if (leader) parts.push("leader " + String(leader));
      metaEl.textContent = parts.join(" · ");
    }

    const badgesEl = document.getElementById("overview-cluster-badges");
    if (badgesEl) {
      const bList = [
        el("span", { className: "badge " + clusterBadgeCls(modeRaw), textContent: modeLabel }),
      ];
      if (manualMode && manualMode !== "auto") {
        bList.push(el("span", { className: "badge st-warn", textContent: "PIN " + manualMode.toUpperCase() }));
      }
      if (swState !== "idle" && swState !== "ok") {
        bList.push(el("span", { className: "badge " + clusterBadgeCls(swState), textContent: swState }));
      }
      if (wdStalled > 0) {
        bList.push(el("span", { className: "badge st-err", textContent: wdStalled + " stalled" }));
      }
      badgesEl.replaceChildren(...bList);
    }

    const admHolding = adm ? (adm.holding === true || adm.holding === "yes" || adm.holding === "true") : false;
    const admText = adm
      ? ("Admission Queue: holding " + (admHolding ? (adm.down_draining ? "yes (draining)" : "yes") : "no") +
        " · " + numOr(adm.waiters, 0) + " waiters · " + numOr(adm.recovery_waiters, 0) + " recovery")
      : "Admission Queue: —";

    const rdmaLinksRaw = pf.rdma_links != null ? pf.rdma_links : cl.rdma_links;
    const rdmaLinks = Array.isArray(rdmaLinksRaw) ? rdmaLinksRaw.length : (rdmaLinksRaw != null ? numOr(rdmaLinksRaw, null) : null);
    const rdmaCount = numOr(pf.rdma, 0);
    const relayCount = numOr(pf.relay, 0);
    const fallbackPf = numOr(pf.fallback, 0);
    const bytesPf = numOr(pf.bytes_total != null ? pf.bytes_total : pf.bytes, 0);
    const activePf = numOr(pf.active != null ? pf.active : (pf.inflight != null ? pf.inflight : pf.in_flight), 0);
    const failedPf = numOr(pf.failed != null ? pf.failed : pf.failures, 0);
    const lastTx = (pf.last && typeof pf.last === "object") ? pf.last
      : (pf.last_transfer && typeof pf.last_transfer === "object") ? pf.last_transfer
      : (Array.isArray(pf.recent) && pf.recent.length && typeof pf.recent[0] === "object" ? pf.recent[0] : null);

    const avgRateStr = fmtThroughput(pf.gb_per_s, pf.mb_per_s, pf.bytes_per_s != null ? pf.bytes_per_s : pf.throughput_bps);

    // Build proportional 3-segment phase bar for last KV transfer (Carbon #4)
    let phaseNodes = [];
    if (lastTx) {
      const route = (lastTx.src || "?") + "→" + (lastTx.dst || "?");
      const txRate = fmtThroughput(lastTx.gb_per_s, lastTx.mb_per_s, lastTx.bytes_per_s);
      const txBytes = lastTx.bytes != null ? fmtBytes(numOr(lastTx.bytes, 0)) : "";
      let offMs = null, xferMs = null, attMs = null, totalMs = null;
      if (lastTx.stage_ms && typeof lastTx.stage_ms === "object") {
        offMs = numOr(lastTx.stage_ms.offer, null);
        xferMs = numOr(lastTx.stage_ms.transfer, null);
        attMs = numOr(lastTx.stage_ms.attach, null);
        totalMs = numOr(lastTx.stage_ms.total != null ? lastTx.stage_ms.total : lastTx.total_ms, null);
      } else {
        totalMs = numOr(lastTx.stage_ms != null ? lastTx.stage_ms : lastTx.total_ms, null);
      }
      const txOk = isLastTxSuccess(lastTx);
      const sumStages = (offMs || 0) + (xferMs || 0) + (attMs || 0);
      const stageStr = (offMs != null || xferMs != null || attMs != null)
        ? ("off " + fmtMs(offMs) + "/xfer " + fmtMs(xferMs) + "/att " + fmtMs(attMs))
        : "";
      const summaryLine = [route, txBytes, txRate !== "—" ? txRate : null, totalMs != null ? fmtMs(totalMs) : null, lastTx.outcome || null].filter(Boolean).join(" · ");

      let barParts;
      if (!txOk) {
        barParts = [
          el("div", { className: "seg-part", style: "width:100%;background:rgba(255,93,93,0.55)", title: String(lastTx.outcome || "failed") }),
        ];
      } else if (sumStages > 0) {
        const wOff = Math.max(4, ((offMs || 0) / sumStages) * 100);
        const wAtt = Math.max(4, ((attMs || 0) / sumStages) * 100);
        const wXfer = Math.max(10, 100 - wOff - wAtt);
        barParts = [
          el("div", { className: "seg-part", style: "width:" + wOff.toFixed(1) + "%;background:#ffbe28", title: "offer " + fmtMs(offMs) }),
          el("div", { className: "seg-part", style: "width:" + wXfer.toFixed(1) + "%;background:#00c8ff", title: "transfer " + fmtMs(xferMs) }),
          el("div", { className: "seg-part", style: "width:" + wAtt.toFixed(1) + "%;background:#00e178", title: "attach " + fmtMs(attMs) }),
        ];
      } else {
        barParts = [
          el("div", { className: "seg-part", style: "width:100%;background:#00c8ff", title: "transfer " + fmtMs(totalMs) }),
        ];
      }

      phaseNodes = [
        el("div", { className: "phase-block", title: stageStr || String(lastTx.outcome || "") }, [
          el("div", { className: "micro-head" }, [
            el("span", { textContent: "Last KV" }),
            el("strong", { textContent: summaryLine, title: summaryLine }),
          ]),
          el("div", { className: "seg-bar" }, barParts),
          stageStr ? el("div", { className: "cluster-inline-stats" }, [el("span", { textContent: stageStr })]) : null,
        ]),
      ];
    }

    const mvActive = numOr(mv.active != null ? mv.active : mv.queued, 0);
    const mvCompleted = numOr(mv.moved != null ? mv.moved : mv.completed, 0);
    const mvEvac = numOr(mv.evacuations, 0);
    const layBoxes = collectLayoutBoxes(lay);
    const borrowedSet = new Set(layBoxes.borrowed);
    const drainingSet = new Set(layBoxes.draining);

    const totalTx = rdmaCount + relayCount;
    const rdmaPct = totalTx > 0 ? Math.round((rdmaCount / totalTx) * 100) : 100;

    const meshCanvas = el("canvas", { className: "mesh-canvas", height: "170" });
    const groupsObj = (d && d.groups) || {};
    const nodeNames = Object.keys(groupsObj).sort();
    const boxToNode = new Map();
    for (const nm of nodeNames) {
      boxToNode.set(nm, nm);
      const bx = groupsObj[nm] && groupsObj[nm].box;
      if (bx) boxToNode.set(String(bx), nm);
    }
    const rdmaPortsByNode = new Map();
    if (lastDisplay && Array.isArray(lastDisplay.nodes)) {
      for (const dn of lastDisplay.nodes) {
        if (!dn || !dn.name || !dn.rdma_ports || typeof dn.rdma_ports !== "object") continue;
        const st = String(dn.state || "").toLowerCase();
        if (st !== "live" && st !== "idle") continue;
        const boxName = String(dn.name);
        rdmaPortsByNode.set(boxName, dn.rdma_ports);
        const mapped = boxToNode.get(boxName);
        if (mapped) rdmaPortsByNode.set(mapped, dn.rdma_ports);
      }
    }
    const rawSpecs = Array.isArray(cl.rdma_link_specs) && cl.rdma_link_specs.length > 0
      ? cl.rdma_link_specs
      : (Array.isArray(cl.rdma_pairs)
        ? cl.rdma_pairs
        : (Array.isArray(rdmaLinksRaw) ? rdmaLinksRaw : null));
    let resolvedEdges = null;
    let knownLinkCount = 0;
    let upLinkCount = 0;
    let downLinkCount = 0;
    const meshTooltipDown = [];
    const meshTooltipOther = [];
    if (rawSpecs) {
      resolvedEdges = [];
      for (const item of rawSpecs) {
        let a = null, b = null, aBox = null, bBox = null, aDev = null, bDev = null, preferred = false;
        if (Array.isArray(item) && item.length >= 2) {
          aBox = String(item[0]);
          bBox = String(item[1]);
          a = boxToNode.get(aBox) || aBox;
          b = boxToNode.get(bBox) || bBox;
        } else if (item && typeof item === "object" && item.a && item.b) {
          aBox = String(item.a);
          bBox = String(item.b);
          a = boxToNode.get(aBox) || aBox;
          b = boxToNode.get(bBox) || bBox;
          aDev = item.a_dev ? String(item.a_dev) : null;
          bDev = item.b_dev ? String(item.b_dev) : null;
          preferred = Boolean(item.preferred);
        }
        if (!a || !b) continue;
        let status = "unknown";
        let aState = null, bState = null;
        if (aDev && bDev) {
          const aPorts = rdmaPortsByNode.get(aBox) || rdmaPortsByNode.get(a);
          const bPorts = rdmaPortsByNode.get(bBox) || rdmaPortsByNode.get(b);
          aState = aPorts && typeof aPorts[aDev] === "string" ? aPorts[aDev].toLowerCase() : null;
          bState = bPorts && typeof bPorts[bDev] === "string" ? bPorts[bDev].toLowerCase() : null;
          if (aState === "down" || bState === "down") {
            status = "down";
          } else if (aState === "active" && bState === "active") {
            status = "up";
          } else if ((aState && aState !== "active") || (bState && bState !== "active")) {
            status = "degraded";
          }
        }
        let prefTag = preferred ? " [preferred]" : "";
        const missingIpTag = (cl.rdma_topology_source === "discovered" && item && typeof item === "object" && (!item.a_ip || !item.b_ip))
          ? " [no IPv4]"
          : "";
        const devLabel = aDev && bDev ? " (" + aDev + "↔" + bDev + ")" : "";
        if (status !== "unknown") {
          knownLinkCount += 1;
          if (status === "up") upLinkCount += 1;
          if (status === "down") {
            downLinkCount += 1;
            meshTooltipDown.push(
              a + "↔" + b + prefTag + ": DOWN (" +
              aBox + ":" + aDev + "=" + (aState || "?") + ", " +
              bBox + ":" + bDev + "=" + (bState || "?") + ")"
            );
          } else {
            meshTooltipOther.push(a + "↔" + b + devLabel + prefTag + missingIpTag + ": " + status);
          }
        }
        resolvedEdges.push({ a, b, status, preferred });
      }
    }
    if (knownLinkCount > 0) {
      const tipLines = meshTooltipDown.slice();
      if (meshTooltipOther.length) tipLines.push(meshTooltipOther.join(" · "));
      meshCanvas.title = tipLines.join("\n");
    }

    // Interactive TP allocation selector (Auto | TP1 | TP2 | TP4) when switcher supports modes, else read-only rocker
    const selectedMode = pendingClusterMode || manualMode || "auto";
    const nodeCount = nodeNames.length || 4;
    const coveredMembers = new Set();
    for (const fg of formedGroups) {
      if (!fg || !Array.isArray(fg.members) || fg.members.length < 2) continue;
      for (const m of fg.members) {
        coveredMembers.add(boxToNode.get(String(m)) || String(m));
      }
    }
    let liveSoloCount = 0;
    if (nodeNames.length > 0) {
      for (const nm of nodeNames) {
        if (coveredMembers.has(nm)) continue;
        const g = groupsObj[nm] || {};
        const bx = g.box ? String(g.box) : null;
        const isDown = Boolean(g.down || g.state === "down");
        const isBorrowed = Boolean(g.borrowed || g.state === "borrowed" || borrowedSet.has(nm) || (bx && borrowedSet.has(bx)));
        const isDrained = Boolean(g.drained || g.draining || g.state === "drained" || g.state === "draining" || drainingSet.has(nm) || (bx && drainingSet.has(bx)));
        if (!isDown && !isBorrowed && !isDrained) {
          liveSoloCount += 1;
        }
      }
    } else {
      liveSoloCount = Math.max(0, nodeCount - coveredMembers.size);
    }
    const pinState = pendingClusterMode
      ? "requesting"
      : evaluatePinState(manualMode, modeRaw, formedGroups, sw);
    const isPendingVisual = pinState === "requesting" || pinState === "switching";
    const liveLabel = formatLiveAllocation(modeRaw, formedGroups, liveSoloCount);
    let modeControlNode;
    if (canControlMode) {
      let statusText;
      if (pinState === "requesting") {
        statusText = "Requesting " + formatTpModeLabel(pendingClusterMode) + "…";
      } else if (pinState === "switching") {
        statusText = "Live " + liveLabel + " → " + formatTpModeLabel(manualMode);
      } else if (pinState === "partial") {
        statusText = "Live " + liveLabel + " (partial " + formatTpModeLabel(manualMode) + ")";
      } else if (pinState === "degraded") {
        statusText = "Live " + liveLabel + " (" + formatTpModeLabel(manualMode) + " unavailable)";
      } else {
        statusText = "Live " + liveLabel;
      }
      modeControlNode = el("div", { className: "tp-mode-block" }, [
        el("div", { className: "tp-mode-head" }, [
          el("span", { className: "tp-mode-label", textContent: manualMode === "auto" ? "Allocation · Auto" : "Allocation · Manual" }),
          el("span", { className: "tp-mode-live" + (isPendingVisual || pinState === "degraded" || pinState === "partial" ? " is-pending" : ""), textContent: statusText }),
        ]),
        el("div", { className: "tp-seg-group", role: "group", "aria-label": "Cluster TP mode" }, availModes.map((m) => {
          const isSelected = selectedMode === m;
          const isLive = m !== "auto" && m === modeRaw;
          const isPending = isSelected && isPendingVisual;
          const cls = "tp-seg-btn" +
            (isSelected ? " is-selected" : "") +
            (isPending ? " is-pending" : "");
          const btnTitle = m === "auto"
            ? "Return to automatic demand-driven TP switching"
            : ("Reallocate cluster to " + formatTpModeLabel(m) + " (resets to Auto on router restart)");
          const btn = el("button", {
            type: "button",
            className: cls,
            disabled: pendingClusterMode !== null,
            title: btnTitle,
            "aria-pressed": isSelected ? "true" : "false",
          }, [
            el("span", { textContent: formatTpModeLabel(m) }),
            isLive ? el("i", { className: "tp-live-dot", title: "Currently active on cluster" }) : null,
          ]);
          btn.addEventListener("click", () => setClusterMode(m));
          return btn;
        })),
      ]);
    } else {
      modeControlNode = el("div", { className: "tp-rocker" }, [
        el("span", { className: "tp-side" + (!isTp4 ? " is-on" : ""), textContent: "TP1 ×" + nodeCount }),
        el("div", { className: "tp-track" }, el("div", { className: "tp-knob" + (isTp4 ? " is-tp4" : "") })),
        el("span", { className: "tp-side" + (isTp4 ? " is-on" : ""), textContent: "TP4 ×1" }),
      ]);
    }

    const controlsCol = el("div", { className: "mesh-controls" }, [
      el("div", { className: "tp-rocker-wrap" }, [
        modeControlNode,
        clusterModeErr ? el("div", { className: "cluster-mode-err", textContent: clusterModeErr }) : null,
        el("div", { className: "tp-meta-line" }, [
          el("span", { textContent: "up " + switchesUp + " · down " + switchesDown + " · abort " + aborts }),
          el("span", { textContent: admText }),
        ]),
        upBlocker ? el("div", { className: "cluster-blocker", textContent: String(upBlocker) }) : null,
      ]),
      ...phaseNodes,
      el("div", { className: "cluster-inline-stats" }, [
        el("span", {
          textContent:
            (rdmaLinks != null
              ? (knownLinkCount > 0
                ? (upLinkCount + "/" + rdmaLinks + " RDMA links" + (cl.rdma_topology_source === "discovered" ? " (auto)" : "") + (downLinkCount > 0 ? " (" + downLinkCount + " down)" : "") + " · ")
                : (rdmaLinks + " RDMA links" + (cl.rdma_topology_source === "discovered" ? " (auto)" : "") + " · "))
              : "") +
            rdmaPct + "% (" + "rdma " + rdmaCount + " · relay " + relayCount + (fallbackPf ? " · fb " + fallbackPf : "") + ")" +
            (bytesPf > 0 ? " · " + fmtBytes(bytesPf) : "") +
            (avgRateStr !== "—" ? " · " + avgRateStr : "") +
            (activePf ? " · " + activePf + " active" : ""),
        }),
        el("span", {
          textContent:
            mvActive + " queued · " + mvCompleted + " moved" +
            (mvEvac ? " · " + mvEvac + " evac" : "") +
            " · " + wdStalled + " stalled · " + wdRestarted + " restarted" +
            (failedPf ? " · " + failedPf + " fail" : ""),
        }),
      ]),
    ]);

    const resolvedFormed = formedGroups.map((fg) => {
      if (!fg || !Array.isArray(fg.members)) return fg;
      return {
        members: fg.members.map((m) => boxToNode.get(String(m)) || String(m)),
        leader: fg.leader != null ? (boxToNode.get(String(fg.leader)) || String(fg.leader)) : null,
      };
    });

    const bodyEl = document.getElementById("overview-cluster-body");
    if (bodyEl) {
      releaseCanvases(bodyEl);
      bodyEl.replaceChildren(
        el("div", { className: "mesh-split" }, [
          el("div", { className: "mesh-stage" }, meshCanvas),
          controlsCol,
        ])
      );
      if (activeTab === "overview") {
        scheduleDraw("mesh", () => drawMeshCanvas(meshCanvas, nodeNames, leader, lastTx, borrowedSet, drainingSet, isTp4, resolvedEdges, rdmaLinks, resolvedFormed));
      }
    }

    const footEl = document.getElementById("overview-cluster-foot");
    if (footEl) {
      const boxes = (sw.boxes && typeof sw.boxes === "object") ? sw.boxes : ((cl.boxes && typeof cl.boxes === "object") ? cl.boxes : null);
      const boxEntries = boxes ? Object.entries(boxes).sort((a, b) => a[0].localeCompare(b[0])) : [];
      if (boxEntries.length) {
        const boxSummaries = boxEntries.map(([name, info]) => {
          const b = info && typeof info === "object" ? info : {};
          return name + ": " + (b.mode || "?") + "/" + (b.state || (b.poll_ok === false ? "unreachable" : "?"));
        });
        const extra = [];
        if (layBoxes.borrowed.length) extra.push("Borrowed: " + layBoxes.borrowed.join(", "));
        if (layBoxes.draining.length) extra.push("Draining: " + layBoxes.draining.join(", "));
        const footNodes = [el("span", { textContent: boxSummaries.join(" · ") })];
        if (extra.length) footNodes.push(el("span", { textContent: extra.join(" · ") }));
        footEl.replaceChildren(...footNodes);
        footEl.hidden = false;
      } else {
        footEl.replaceChildren();
        footEl.hidden = true;
      }
    }
  }

  function renderWhiskers(wins) {
    const wrap = document.getElementById("overview-whiskers");
    if (!wrap) return;

    const labels = ["1m", "5m", "1h"];
    let maxMs = 200;
    for (const k of labels) {
      const t = (wins[k] || {}).ttfb_ms || {};
      for (const v of [t.p50, t.p90, t.p99]) {
        if (v != null && Number.isFinite(v) && v > maxMs) maxMs = v;
      }
    }
    const scaleMax = maxMs <= 200 ? 200 : maxMs <= 500 ? 500 : Math.ceil(maxMs / 250) * 250;
    const ticks = scaleMax === 200 ? [50, 100, 200] : [Math.round(scaleMax * 0.25), Math.round(scaleMax * 0.5), scaleMax];

    const nodes = [
      el("div", { className: "whisker-legend-row" }, [
        el("span", { textContent: "TTFB percentiles" }),
        el("span", { className: "whisker-legend-items" }, [
          el("span", { className: "whisker-lg-item" }, [el("i", { className: "w-lg-dot w-lg-p50" }), "p50"]),
          el("span", { className: "whisker-lg-item" }, [el("i", { className: "w-lg-dot w-lg-p90" }), "p90"]),
          el("span", { className: "whisker-lg-item" }, [el("i", { className: "w-lg-dot w-lg-p99" }), "p99"]),
        ]),
      ]),
      el("div", { className: "whisker-axis-row" }, [
        el("span", { textContent: "TTFB" }),
        el("div", { className: "whisker-axis-ticks" }, ticks.map((t) => {
          const pct = Math.min(98, (t / scaleMax) * 100);
          return el("span", { className: "whisker-tick-label", style: "left:" + pct.toFixed(1) + "%", textContent: fmtMs(t) });
        })),
        el("span", { style: "text-align:right", textContent: "p90" }),
      ]),
    ];

    for (const k of labels) {
      const w = wins[k] || {};
      const t = w.ttfb_ms || {};
      const p50 = t.p50 != null && Number.isFinite(t.p50) ? t.p50 : null;
      const p90 = t.p90 != null && Number.isFinite(t.p90) ? t.p90 : null;
      const p99 = t.p99 != null && Number.isFinite(t.p99) ? t.p99 : null;
      const tip = k + ": " + (w.requests || 0) + " req · p50 " + fmtMs(p50) + " · p90 " + fmtMs(p90) + " · p99 " + fmtMs(p99);

      const trackChildren = ticks.map((tk) =>
        el("span", { className: "w-grid-tick", style: "left:" + ((tk / scaleMax) * 100).toFixed(1) + "%" })
      );
      if (p50 != null && (p99 != null || p90 != null)) {
        const leftPct = Math.min(98, (p50 / scaleMax) * 100);
        const rightVal = p99 != null ? p99 : p90;
        const widthPct = Math.max(1, Math.min(99 - leftPct, ((rightVal - p50) / scaleMax) * 100));
        trackChildren.push(el("span", { className: "w-range", style: "left:" + leftPct.toFixed(1) + "%;width:" + widthPct.toFixed(1) + "%" }));
      }
      if (p50 != null) trackChildren.push(el("span", { className: "w-p50", style: "left:" + Math.min(97, (p50 / scaleMax) * 100).toFixed(1) + "%" }));
      if (p90 != null) trackChildren.push(el("span", { className: "w-p90", style: "left:" + Math.min(97, (p90 / scaleMax) * 100).toFixed(1) + "%" }));
      if (p99 != null) trackChildren.push(el("span", { className: "w-p99", style: "left:" + Math.min(98, (p99 / scaleMax) * 100).toFixed(1) + "%" }));

      nodes.push(
        el("div", { className: "whisker-row", title: tip }, [
          el("span", { className: "w-win", textContent: k }),
          el("div", { className: "w-track" }, trackChildren),
          el("span", { className: "w-p90-val", textContent: fmtMs(p90) }),
        ])
      );
    }

    wrap.replaceChildren(...nodes);
  }

  function renderOverview(d) {
    lastStats = d;
    const title = d.title || "mlx-router";
    document.title = title;
    const h1 = document.getElementById("router-title");
    if (h1) h1.textContent = title;
    const sub = document.getElementById("router-sub");
    if (sub) sub.hidden = title.toLowerCase() === "mlx-router";
    const meta = document.getElementById("header-meta");
    if (meta) {
      meta.textContent = "Up " + fmtDur(d.uptime_s);
    }

    const t = d.total || {};
    const wins = t.windows || {};
    const series = t.series_1h || {};
    const reqSum = (series.requests || []).reduce((a, b) => a + (b || 0), 0);
    const errSum = (series.errors || []).reduce((a, b) => a + (b || 0), 0);
    const peak = Math.max(0, ...(series.requests || [0]));
    const errPct = reqSum > 0 ? ((errSum / reqSum) * 100).toFixed(1) + "%" : "0.0%";

    // Carbon #5: Compact directional summary line
    const sMeta = document.getElementById("overview-series-meta");
    if (sMeta) {
      sMeta.textContent =
        reqSum + " req (↑" + peak + "/m) · " +
        errSum + " err (" + errPct + ") · " +
        "↑" + fmtBytes(t.bytes_out || 0) + " ↓" + fmtBytes(t.bytes_in || 0);
    }

    if (activeTab === "overview") {
      const c = document.getElementById("overview-cluster-canvas");
      drawSeriesBars(c, series, measureGrowCanvasHeight(c, 140));
    }

    renderWhiskers(wins);
    renderClusterStrip(d);
    renderOverviewNodes();
    renderTelemetryStrip(false);
    renderGenSpeedChart();
    renderPromptSpeedChart();
    renderActiveRequests();
  }

  function normalizeActiveStep(phase) {
    const p = String(phase || "").trim().toLowerCase();
    if (p === "generating" || p === "decode" || p === "decoding" || p === "streaming") {
      return { label: "Generating", short: "Gen", cls: "is-gen" };
    }
    if (p === "prefilling" || p === "prefill" || p === "prompt") {
      return { label: "Prefilling", short: "Pre", cls: "is-pre" };
    }
    if (p === "queued" || p === "waiting" || p === "hold") {
      return { label: "Queued", short: "Q", cls: "is-queued" };
    }
    return { label: "Routing", short: "Rte", cls: "is-route" };
  }

  function shortReqId(raw) {
    const s = String(raw || "").trim();
    if (!s) return "—";
    if (s.length <= 8) return s;
    return s.slice(0, 6);
  }

  function collectActiveRequests(reqData, backendsData) {
    const inflight = (reqData && Array.isArray(reqData.inflight)) ? reqData.inflight : [];
    const backends = (backendsPollOk && backendsData && backendsData.backends && typeof backendsData.backends === "object")
      ? backendsData.backends
      : {};

    const poolByBackend = new Map();
    const allPool = [];
    for (const [bName, b] of Object.entries(backends)) {
      if (!b || b.ok !== true || !Array.isArray(b.sessions) || !b.sessions.length) continue;
      const list = [];
      for (let i = 0; i < b.sessions.length; i += 1) {
        const s = b.sessions[i];
        if (!s || typeof s !== "object") continue;
        // Skip idle cached KV entries reported by mlx-serve (not active in-flight requests)
        if (String(s.phase || "").trim().toLowerCase() === "cached") continue;
        const entry = { backendName: bName, backend: b, sess: s, used: false, idx: i };
        list.push(entry);
        allPool.push(entry);
      }
      if (list.length) poolByBackend.set(bName, list);
    }

    const matchSession = (r) => {
      const rid = r && r.id != null ? String(r.id) : "";
      const grp = r && r.group ? String(r.group) : "";
      const candidates = grp ? (poolByBackend.get(grp) || []) : allPool;
      // 1) Exact match by router_id or id
      if (rid) {
        for (const c of candidates) {
          if (c.used) continue;
          const sRid = c.sess.router_id != null ? String(c.sess.router_id) : "";
          const sId = c.sess.id != null ? String(c.sess.id) : "";
          if ((sRid && sRid === rid) || (sId && sId === rid)) {
            c.used = true;
            return c;
          }
        }
      }
      if (!grp || !candidates.length) return null;
      const rModel = r.model ? String(r.model) : "";
      const rClients = [r.ua, r.client].filter(Boolean).map(String);
      const rStepCls = normalizeActiveStep(r.phase || "").cls;
      // 2) Same backend + matching phase, model, or client
      let best = null;
      let bestScore = -1;
      for (const c of candidates) {
        if (c.used) continue;
        let score = 0;
        if (rStepCls !== "is-route" && normalizeActiveStep(c.sess.phase || "").cls === rStepCls) score += 3;
        if (rModel && c.sess.model && String(c.sess.model) === rModel) score += 2;
        if (c.sess.client && rClients.some((rc) => rc === String(c.sess.client))) score += 1;
        if (score > bestScore) {
          bestScore = score;
          best = c;
        }
      }
      if (best) {
        best.used = true;
        return best;
      }
      return null;
    };

    const inflightByNode = new Map();
    for (const r of inflight) {
      if (r.group) inflightByNode.set(r.group, (inflightByNode.get(r.group) || 0) + 1);
    }

    const rows = [];
    for (const r of inflight) {
      const matched = matchSession(r);
      const sess = matched ? matched.sess : null;
      const b = matched ? matched.backend : (r.group ? backends[r.group] : null);
      const requestedModel = r.model ? String(r.model) : "";
      const loadedModel = (sess && sess.model) ? String(sess.model) : (b && b.model ? String(b.model) : "");
      const displayModel = requestedModel || loadedModel;

      const rPhase = r.phase ? String(r.phase) : "";
      const sPhase = sess && sess.phase ? String(sess.phase) : "";
      const effectivePhase = (rPhase === "generating" || !sPhase) ? (rPhase || (r.group ? "prefilling" : "routing")) : sPhase;
      let step = normalizeActiveStep(effectivePhase);
      let stepNote = "";

      const elapsedS = Number.isFinite(r.age_s)
        ? Math.max(0, r.age_s)
        : (sess && Number.isFinite(sess.elapsed_s) ? Math.max(0, sess.elapsed_s) : null);

      const bLatest = (backendsPollOk && b && b.ok === true && b.latest) ? b.latest : null;
      const bLivePre = (bLatest && Number.isFinite(bLatest.prefill_tokens_live) && bLatest.prefill_tokens_live >= 0)
        ? bLatest.prefill_tokens_live
        : null;
      const bExpPre = (bLatest && Number.isFinite(bLatest.prefill_tokens_expected) && bLatest.prefill_tokens_expected > 0)
        ? bLatest.prefill_tokens_expected
        : null;
      const soleInflightOnNode = !r.group || (inflightByNode.get(r.group) || 0) <= 1;
      const backendActivelyPrefilling = Boolean(
        (sess && normalizeActiveStep(sPhase).cls === "is-pre")
        || (soleInflightOnNode && bLatest && ((bLatest.prefilling || 0) > 0 || (bLivePre != null && bLivePre > 0) || bExpPre != null))
      );

      if (step.cls === "is-pre" && bLatest && !backendActivelyPrefilling) {
        if ((bLatest.waiting || 0) > 0) {
          step = { label: "Queued", short: "Q", cls: "is-queued" };
          stepNote = "Queued on " + (r.group || "backend") + " (" + bLatest.waiting + " waiting)";
        } else if (elapsedS != null && elapsedS >= 2.0) {
          step = { label: "Waiting", short: "Wait", cls: "is-route" };
          stepNote = "Waiting on " + (r.group || "backend") + " — backend reports 0 active prefills (loading model, restoring cache, or stalled)";
        }
      }

      let contextTokens = null;
      let contextApprox = false;
      if (sess && Number.isFinite(sess.context_tokens) && sess.context_tokens > 0) {
        contextTokens = sess.context_tokens;
      } else if (Number.isFinite(r.prompt_tokens) && r.prompt_tokens > 0) {
        contextTokens = r.prompt_tokens;
      } else if (Number.isFinite(r.prompt_tokens_est) && r.prompt_tokens_est > 0) {
        contextTokens = r.prompt_tokens_est;
        contextApprox = true;
      }

      let reusedTokens = null;
      if (sess && Number.isFinite(sess.context_tokens) && sess.context_tokens > 0 && Number.isFinite(sess.cached_tokens)) {
        reusedTokens = Math.max(0, Math.min(sess.cached_tokens, sess.context_tokens));
      } else if (Number.isFinite(r.cached_tokens) && r.cached_tokens >= 0) {
        reusedTokens = contextTokens != null ? Math.min(r.cached_tokens, contextTokens) : r.cached_tokens;
      }

      const newTokens = (contextTokens != null && reusedTokens != null)
        ? Math.max(0, contextTokens - reusedTokens)
        : null;

      const sGen = sess && Number.isFinite(sess.generated_tokens) ? Math.max(0, sess.generated_tokens) : 0;
      const rGen = Number.isFinite(r.generated_tokens) ? Math.max(0, r.generated_tokens) : 0;
      const generatedTokens = sGen > 0 ? sGen : rGen;

      const maxContext = (sess && Number.isFinite(sess.max_context) && sess.max_context > 0)
        ? sess.max_context
        : (b && Number.isFinite(b.max_context) && b.max_context > 0 ? b.max_context : null);
      const maxTokens = (sess && Number.isFinite(sess.max_tokens) && sess.max_tokens > 0)
        ? sess.max_tokens
        : (Number.isFinite(r.max_tokens) && r.max_tokens > 0 ? r.max_tokens : null);

      let speedTps = null;
      if (sess && Number.isFinite(sess.speed_tps) && sess.speed_tps > 0) {
        speedTps = sess.speed_tps;
      } else if (Number.isFinite(r.decode_tps) && r.decode_tps > 0) {
        speedTps = r.decode_tps;
      } else if (generatedTokens >= 2 && elapsedS != null && Number.isFinite(r.ttft_ms)) {
        const decS = elapsedS - (r.ttft_ms / 1000);
        if (decS >= 0.1) speedTps = Math.round((generatedTokens / decS) * 10) / 10;
      }

      const memoryBytes = (sess && Number.isFinite(sess.memory_bytes) && sess.memory_bytes > 0)
        ? sess.memory_bytes
        : null;

      let prefillDone = (sess && Number.isFinite(sess.prefill_done) && sess.prefill_done >= 0) ? sess.prefill_done : null;
      let prefillTotal = (sess && Number.isFinite(sess.prefill_total) && sess.prefill_total > 0) ? sess.prefill_total : null;
      if (step.cls === "is-pre") {
        if (soleInflightOnNode) {
          if (prefillTotal == null && bExpPre != null) prefillTotal = bExpPre;
          if (prefillDone == null && bLivePre != null) prefillDone = bLivePre;
        }
        // Only fall back to uncached newTokens (when backend reported cached_tokens) or exact prompt tokens while actively prefilling.
        // Never fabricate "0/N" from bytes_in prompt_tokens_est when the backend hasn't started prefilling or reported cache reuse.
        if (prefillTotal == null && newTokens != null && newTokens > 0) {
          prefillTotal = newTokens;
          if (prefillDone == null) prefillDone = (soleInflightOnNode && bLivePre != null) ? bLivePre : 0;
        } else if (prefillTotal == null && !contextApprox && backendActivelyPrefilling && contextTokens != null && contextTokens > 0) {
          prefillTotal = contextTokens;
          if (prefillDone == null) prefillDone = (soleInflightOnNode && bLivePre != null) ? bLivePre : 0;
        }
      }

      rows.push({
        id: (sess && sess.id) ? String(sess.id) : shortReqId(r.id),
        fullId: r.id != null ? String(r.id) : (sess && sess.id ? String(sess.id) : ""),
        node: r.group || (matched ? matched.backendName : "…"),
        requestedModel,
        loadedModel,
        displayModel,
        step,
        stepNote,
        prefillDone,
        prefillTotal,
        contextTokens,
        contextApprox,
        reusedTokens,
        newTokens,
        generatedTokens,
        maxContext,
        maxTokens,
        elapsedS,
        speedTps,
        memoryBytes,
        client: [r.ua, r.client, sess && sess.client].filter(Boolean)[0] || "client",
        key: r.key || null,
        swarm: r.swarm || null,
        member: r.member || null,
        repo: r.repo || null,
        convTitle: r.conv_title || null,
        turns: Number.isFinite(r.turns) && r.turns > 0 ? r.turns : null,
        bytesIn: Number.isFinite(r.bytes_in) ? r.bytes_in : 0,
        method: r.method || "POST",
        path: r.path || "",
        tsStart: r.ts_start,
        promptTail: r.prompt_tail || null,
        isDirect: false,
      });
    }

    // Include any unmatched backend sessions (direct-to-mlx-serve live requests)
    for (const c of allPool) {
      if (c.used) continue;
      const s = c.sess;
      const b = c.backend;
      const loadedModel = (s.model ? String(s.model) : "") || (b && b.model ? String(b.model) : "");
      const ctx = Number.isFinite(s.context_tokens) && s.context_tokens > 0 ? s.context_tokens : null;
      const reused = (ctx != null && Number.isFinite(s.cached_tokens)) ? Math.max(0, Math.min(s.cached_tokens, ctx)) : null;
      const newTok = (ctx != null && reused != null) ? Math.max(0, ctx - reused) : null;
      const gen = Number.isFinite(s.generated_tokens) && s.generated_tokens > 0 ? s.generated_tokens : 0;
      const sStep = normalizeActiveStep(s.phase || "generating");
      let sPreDone = Number.isFinite(s.prefill_done) && s.prefill_done >= 0 ? s.prefill_done : null;
      let sPreTot = Number.isFinite(s.prefill_total) && s.prefill_total > 0 ? s.prefill_total : null;
      if (sStep.cls === "is-pre") {
        const bLatest = b && b.latest ? b.latest : null;
        const bLive = (bLatest && Number.isFinite(bLatest.prefill_tokens_live) && bLatest.prefill_tokens_live >= 0)
          ? bLatest.prefill_tokens_live
          : null;
        const bExp = (bLatest && Number.isFinite(bLatest.prefill_tokens_expected) && bLatest.prefill_tokens_expected > 0)
          ? bLatest.prefill_tokens_expected
          : null;
        if (sPreTot == null && bExp != null) sPreTot = bExp;
        if (sPreDone == null && bLive != null) sPreDone = bLive;
        if (sPreTot == null && newTok != null && newTok > 0) {
          sPreTot = newTok;
          if (sPreDone == null) sPreDone = bLive != null ? bLive : 0;
        } else if (sPreTot == null && ctx != null && ctx > 0) {
          sPreTot = ctx;
          if (sPreDone == null) sPreDone = bLive != null ? bLive : 0;
        }
      }
      rows.push({
        id: s.id ? String(s.id) : ("s" + (c.idx + 1)),
        fullId: s.id ? String(s.id) : (c.backendName + ":session-" + (c.idx + 1)),
        node: c.backendName,
        requestedModel: "",
        loadedModel,
        displayModel: loadedModel,
        step: sStep,
        prefillDone: sPreDone,
        prefillTotal: sPreTot,
        contextTokens: ctx,
        contextApprox: false,
        reusedTokens: reused,
        newTokens: newTok,
        generatedTokens: gen,
        maxContext: (Number.isFinite(s.max_context) && s.max_context > 0) ? s.max_context : (b && Number.isFinite(b.max_context) && b.max_context > 0 ? b.max_context : null),
        maxTokens: Number.isFinite(s.max_tokens) && s.max_tokens > 0 ? s.max_tokens : null,
        elapsedS: Number.isFinite(s.elapsed_s) && s.elapsed_s >= 0 ? s.elapsed_s : null,
        speedTps: Number.isFinite(s.speed_tps) && s.speed_tps > 0 ? s.speed_tps : null,
        memoryBytes: Number.isFinite(s.memory_bytes) && s.memory_bytes > 0 ? s.memory_bytes : null,
        client: s.client || "direct",
        key: null,
        bytesIn: 0,
        method: "POST",
        path: "",
        tsStart: null,
        promptTail: null,
        isDirect: true,
      });
    }

    return rows;
  }

  function buildActiveContextBar(item, barClass, segPrefix) {
    const segs = [];
    const ctx = item.contextTokens || 0;
    const gen = item.generatedTokens || 0;
    const hasTokens = ctx > 0 || gen > 0;
    const unconfirmedWait = (item.step.cls === "is-route" || item.step.cls === "is-queued" || item.step.cls === "is-pre") && item.reusedTokens == null && gen === 0;
    if (!hasTokens || unconfirmedWait) {
      const pulseW = item.step.cls === "is-queued" ? 18 : 28;
      return el("div", { className: barClass, title: item.stepNote || (unconfirmedWait ? "Checking cache…" : item.step.label) }, [
        el("div", { className: "tb-live", style: "width:" + pulseW + "%" }),
      ]);
    }
    const denom = item.maxContext ? Math.max(item.maxContext, ctx + gen) : Math.max(1, ctx + gen);
    if (item.reusedTokens != null && item.newTokens != null) {
      const wReused = (item.reusedTokens / denom) * 100;
      const wNew = (item.newTokens / denom) * 100;
      const wGen = (gen / denom) * 100;
      if (item.reusedTokens > 0) segs.push(el("div", { className: segPrefix + "reused", style: "width:" + wReused.toFixed(2) + "%" }));
      if (item.newTokens > 0) segs.push(el("div", { className: segPrefix + "new", style: "width:" + wNew.toFixed(2) + "%" }));
      if (gen > 0) segs.push(el("div", { className: segPrefix + "gen", style: "width:" + wGen.toFixed(2) + "%" }));
    } else {
      const wCtx = (ctx / denom) * 100;
      const wGen = (gen / denom) * 100;
      if (ctx > 0) segs.push(el("div", { className: segPrefix + "new", style: "width:" + wCtx.toFixed(2) + "%" }));
      if (gen > 0) segs.push(el("div", { className: segPrefix + "gen", style: "width:" + wGen.toFixed(2) + "%" }));
    }
    const barTitle = [
      item.reusedTokens != null ? "reused " + fmtInt(item.reusedTokens) : null,
      item.newTokens != null ? "new " + fmtInt(item.newTokens) : (ctx > 0 ? (item.contextApprox ? "~" : "") + fmtInt(ctx) + " prompt" : null),
      gen > 0 ? "generated " + fmtInt(gen) : null,
      item.maxContext ? "max " + fmtContextLimit(item.maxContext) : null,
    ].filter(Boolean).join(" · ");
    return el("div", { className: barClass, title: barTitle }, segs);
  }

  function fmtStepBoxLabel(item) {
    if (item && item.step && item.step.cls === "is-pre" && item.prefillDone != null && item.prefillTotal != null && item.prefillTotal > 0) {
      const done = Math.min(item.prefillDone, item.prefillTotal);
      return "Prefilling " + fmtTokCompact(done) + "/" + fmtTokCompact(item.prefillTotal);
    }
    if (item && item.step && item.step.cls === "is-gen") {
      const n = item.generatedTokens != null && item.generatedTokens > 0 ? fmtTokCompact(item.generatedTokens) : "—";
      return "Generating " + n;
    }
    return item && item.step ? item.step.label : "Routing";
  }

  function buildStepPillNode(item, baseCls) {
    const cls = baseCls + " " + (item && item.step ? item.step.cls : "is-route");
    const title = fmtStepBoxTitle(item);
    if (item && item.step && item.step.cls === "is-pre" && item.prefillDone != null && item.prefillTotal != null && item.prefillTotal > 0) {
      const done = Math.min(item.prefillDone, item.prefillTotal);
      return el("span", { className: cls + " has-num", title }, [
        el("span", { className: "step-lbl", textContent: "Prefilling" }),
        " ",
        el("span", { className: "step-num is-pre-num", textContent: fmtTokCompact(done) + "/" + fmtTokCompact(item.prefillTotal) }),
      ]);
    }
    if (item && item.step && item.step.cls === "is-gen") {
      const numTxt = item.generatedTokens != null && item.generatedTokens > 0
        ? (fmtTokCompact(item.generatedTokens) + " tok")
        : "— tok";
      return el("span", { className: cls + " has-num", title }, [
        el("span", { className: "step-lbl", textContent: "Generating" }),
        " ",
        el("span", { className: "step-num is-gen-num", textContent: numTxt }),
      ]);
    }
    return el("span", { className: cls, title, textContent: item && item.step ? item.step.label : "Routing" });
  }

  function fmtStepBoxTitle(item) {
    if (item && item.stepNote) return item.stepNote;
    if (item && item.step && item.step.cls === "is-pre" && item.prefillDone != null && item.prefillTotal != null && item.prefillTotal > 0) {
      const done = Math.min(item.prefillDone, item.prefillTotal);
      const pct = Math.round((done / item.prefillTotal) * 100);
      return "Prefilling " + fmtInt(done) + " / " + fmtInt(item.prefillTotal) + " tokens (" + pct + "%)";
    }
    if (item && item.step && item.step.cls === "is-gen" && item.generatedTokens != null && item.generatedTokens > 0) {
      return "Generating (" + fmtInt(item.generatedTokens) + " tokens)";
    }
    return item && item.step ? item.step.label : "";
  }

  function recordConvLabel(key, src) {
    if (!key || !src) return;
    const prev = convLabelCache.get(key) || {};
    const swarm = src.swarm || prev.swarm || null;
    const member = src.member || prev.member || null;
    const repo = src.repo || prev.repo || null;
    const convTitle = src.convTitle || src.conv_title || prev.convTitle || null;
    if (swarm || member || repo || convTitle) {
      convLabelCache.set(key, { swarm, member, repo, convTitle });
      if (convLabelCache.size > 512) {
        const firstKey = convLabelCache.keys().next().value;
        if (firstKey !== undefined) convLabelCache.delete(firstKey);
      }
    }
  }

  function resolveConvLabel(key, src) {
    const cached = (key && convLabelCache.get(key)) || {};
    const swarm = (src && src.swarm) || cached.swarm || null;
    const member = (src && src.member) || cached.member || null;
    const repo = (src && src.repo) || cached.repo || null;
    const convTitle = (src && (src.convTitle || src.conv_title)) || cached.convTitle || null;
    const turns = (src && Number.isFinite(src.turns) && src.turns > 0) ? src.turns : null;
    return { swarm, member, repo, convTitle, turns };
  }

  function buildConvSummaryNode(info, clsName) {
    const parts = [];
    const swarmTag = info.swarm && info.member
      ? (info.swarm + "/" + info.member)
      : (info.swarm || info.member || null);
    if (swarmTag) {
      parts.push(el("span", { className: "conv-tag is-swarm", title: "Swarm: " + swarmTag, textContent: swarmTag }));
    }
    if (info.repo) {
      parts.push(el("span", { className: "conv-tag is-repo", title: "Repo: " + info.repo, textContent: info.repo }));
    }
    if (info.convTitle) {
      parts.push(el("span", { className: "conv-title", title: info.convTitle, textContent: info.convTitle }));
    }
    if (info.turns != null) {
      parts.push(el("span", { className: "conv-turns", title: info.turns + " messages in conversation", textContent: info.turns + "t" }));
    }
    const fullTitle = [swarmTag, info.repo, info.convTitle, info.turns != null ? (info.turns + " turns") : null].filter(Boolean).join(" · ");
    return el("span", { className: clsName, title: fullTitle }, parts);
  }

  function renderActiveRequests() {
    const tbl = document.getElementById("req-active-table");
    const pill = document.getElementById("req-active-pill");
    const served = document.getElementById("req-active-served");
    if (!tbl) return;

    const active = collectActiveRequests(lastRequests, lastBackends);
    if (pill) {
      pill.textContent = active.length + " running";
      pill.classList.toggle("is-idle", active.length === 0);
    }
    if (served) {
      const routed = lastStats && lastStats.total && Number.isFinite(lastStats.total.routed)
        ? lastStats.total.routed
        : null;
      served.textContent = routed != null ? fmtInt(routed) + " served" : "";
    }

    const showMemory = active.some((item) => item.memoryBytes != null);
    const headers = ["ID", "Node", "Model", "Step", "Context", "Reused", "Generated", "Elapsed", "Speed"];
    if (showMemory) headers.push("Memory");

    const trs = active.map((item) => {
      const modelTitle = item.requestedModel && item.loadedModel && item.requestedModel !== item.loadedModel
        ? (item.requestedModel + " (Loaded: " + item.loadedModel + ")")
        : (item.displayModel || "");
      const ctxNumStr = item.contextTokens != null
        ? ((item.contextApprox ? "~" : "") + fmtInt(item.contextTokens))
        : (item.bytesIn > 0 ? fmtBytes(item.bytesIn) : "—");
      const ctxNums = el("span", { className: "ar-ctx-nums" }, [
        ctxNumStr,
        item.maxContext ? el("span", { className: "ar-denom", textContent: " / " + fmtContextLimit(item.maxContext) }) : null,
      ]);
      const ctxCell = el("div", { className: "ar-ctx-cell" }, [
        ctxNums,
        buildActiveContextBar(item, "ar-ctx-bar", "ar-seg-"),
      ]);

      const reusedPct = (item.reusedTokens != null && item.contextTokens > 0)
        ? Math.round((item.reusedTokens / item.contextTokens) * 100)
        : null;
      const reusedTxt = item.reusedTokens != null ? fmtInt(item.reusedTokens) : "—";
      const reusedTitle = reusedPct != null ? (reusedTxt + " cached (" + reusedPct + "%)") : "";

      const genCell = el("span", null, [
        item.generatedTokens > 0 || item.step.cls === "is-gen" ? fmtInt(item.generatedTokens) : "—",
        item.maxTokens ? el("span", { className: "ar-denom", textContent: " / " + fmtInt(item.maxTokens) }) : null,
      ]);

      const speedTxt = item.speedTps != null ? (item.speedTps.toFixed(1) + " tok/s") : "—";
      const cells = [
        el("td", null, el("span", { className: "ar-id-pill", title: item.fullId, textContent: item.id })),
        el("td", null, el("span", { className: "ar-node-wrap" }, [
          el("span", { className: "trace-node", textContent: item.node }),
          item.isDirect ? el("span", { className: "ar-direct-tag", textContent: "direct" }) : null,
        ])),
        el("td", { className: "ar-model-cell" + (item.displayModel ? "" : " is-empty"), title: modelTitle, textContent: fmtModelShort(item.displayModel) || "—" }),
        el("td", null, buildStepPillNode(item, "ar-step-pill")),
        el("td", null, ctxCell),
        el("td", { title: reusedTitle, textContent: reusedTxt }),
        el("td", null, genCell),
        el("td", { textContent: fmtElapsedActive(item.elapsedS) }),
        el("td", { className: "ar-speed" + (item.speedTps != null ? "" : " is-empty"), textContent: speedTxt }),
      ];
      if (showMemory) {
        cells.push(el("td", { className: "ar-mem", textContent: fmtMemBinary(item.memoryBytes) }));
      }
      return el("tr", { className: "ar-row" }, cells);
    });

    buildTable(tbl, headers, trs, "Idle — no active requests", headers.length);
  }

  function measureGrowCanvasHeight(canvas, fallback) {
    if (!canvas) return fallback;
    const grid = document.getElementById("overview-rgl-grid");
    const slot = canvas.parentNode && canvas.parentNode.classList && canvas.parentNode.classList.contains("rgl-canvas-slot")
      ? canvas.parentNode
      : null;
    if (grid && grid.classList.contains("is-rgl-ready") && slot && slot.clientHeight && slot.clientHeight >= 40) {
      return Math.max(44, Math.min(520, Math.round(slot.clientHeight)));
    }
    return fallback;
  }

  function redrawOverviewChartCanvasesOnly() {
    if (activeTab !== "overview") return;
    if (lastStats) {
      const c = document.getElementById("overview-cluster-canvas");
      drawSeriesBars(c, (lastStats.total || {}).series_1h, measureGrowCanvasHeight(c, 140));
    }
    renderGenSpeedChart();
    renderPromptSpeedChart();
  }

  function collectFormedFollowersMap() {
    const leaderOf = new Map();
    const groups = [];
    const clusterObj = lastStats && lastStats.cluster;
    const formedList = (clusterObj && clusterObj.switcher && Array.isArray(clusterObj.switcher.formed))
      ? clusterObj.switcher.formed
      : [];
    for (const fg of formedList) {
      if (!fg || !Array.isArray(fg.members) || fg.members.length < 2) continue;
      const leader = fg.leader ? String(fg.leader) : String(fg.members[0]);
      groups.push(leader + "×" + fg.members.length);
      for (const m of fg.members) {
        const ms = String(m || "");
        if (ms && ms !== leader) leaderOf.set(ms, leader);
      }
    }
    return { leaderOf, groups };
  }

  function renderGenSpeedChart() {
    const canvas = document.getElementById("overview-gen-canvas");
    const pill = document.getElementById("overview-gen-pill");
    const sub = document.getElementById("overview-gen-sub");
    const axis = document.getElementById("overview-gen-axis");
    const legend = document.getElementById("overview-gen-legend");
    const modeWrap = document.getElementById("overview-gen-mode");
    const modeBtns = (modeWrap && modeWrap.querySelectorAll(".seg-btn[data-gen-mode]").length)
      ? modeWrap.querySelectorAll(".seg-btn[data-gen-mode]")
      : document.querySelectorAll(".seg-btn[data-gen-mode]");
    for (const btn of modeBtns) {
      btn.classList.toggle("is-active", btn.dataset.genMode === genSpeedMode);
    }

    const backends = (lastBackends && lastBackends.backends) || {};
    const { leaderOf, groups: tpGroups } = collectFormedFollowersMap();
    const allBNames = Object.keys(backends).sort();

    const NODE_COLORS = ["#f59e78", "#60a5fa", "#00e178", "#c77dff", "#ffbe28", "#38bdf8"];
    const colorByNode = new Map();
    for (let i = 0; i < allBNames.length; i += 1) {
      const name = allBNames[i];
      const match = /^S(\d+)$/i.exec(name);
      const colorIdx = match ? (Math.max(0, Number(match[1]) - 1)) : i;
      colorByNode.set(name, NODE_COLORS[colorIdx % NODE_COLORS.length]);
    }

    const nowTs = (lastBackends && Number.isFinite(lastBackends.now))
      ? lastBackends.now
      : (Date.now() / 1000);
    const windowS = 300;
    const tEnd = nowTs;
    const tStart = tEnd - windowS;
    const stepS = Math.max(1, Math.round((lastBackends && Number.isFinite(lastBackends.interval_s)) ? lastBackends.interval_s : 1));
    const gapThresholdS = Math.max(10, stepS * 4);

    // Collect per-node timestamped series inside the trailing 5m window.
    // Keep followers that still have trailing history so TP transitions do not erase their past curve,
    // but exclude active followers from liveTotal so TP group throughput is never double-counted.
    const perNode = [];
    let liveTotal = 0;
    let liveAny = false;
    let minSampleTs = tEnd;
    for (let idx = 0; idx < allBNames.length; idx += 1) {
      const name = allBNames[idx];
      const b = backends[name] || {};
      const dn = findDisplayNode(name, b && b.box);
      const tpLeader = leaderOf.get(name) || null;
      const isFollower = Boolean(tpLeader || (dn && dn.tp != null));
      const l = b.latest || {};
      const liveDec = (!isFollower && backendsPollOk && b.ok === true && Number.isFinite(l.decode_tps))
        ? l.decode_tps
        : null;
      if (liveDec != null) {
        liveTotal += liveDec;
        liveAny = true;
      }
      const s = b.series || {};
      const tsArr = Array.isArray(s.t) ? s.t : [];
      const decArr = Array.isArray(s.decode_tps) ? s.decode_tps : [];
      const pts = [];
      const len = Math.min(tsArr.length, decArr.length);
      for (let i = 0; i < len; i += 1) {
        const ts = tsArr[i];
        const v = decArr[i];
        if (!Number.isFinite(ts) || ts < tStart - 15) continue;
        if (ts < minSampleTs) minSampleTs = ts;
        pts.push({ t: ts, v: (v != null && Number.isFinite(v) && v >= 0) ? v : null });
      }
      const hasHistory = pts.some((p) => p.v != null && p.t >= tStart);
      if (isFollower && !hasHistory) continue;
      perNode.push({
        name,
        color: colorByNode.get(name) || NODE_COLORS[idx % NODE_COLORS.length],
        liveDec,
        isFollower,
        tpLeader,
        pts,
      });
    }

    // Build aggregate time buckets from backend series (per-node averaged inside each bucket so 1Hz samples are never double-counted)
    const bucketMap = new Map();
    for (const node of perNode) {
      for (const p of node.pts) {
        if (p.t < tStart || p.v == null) continue;
        const bk = Math.round(p.t / stepS) * stepS;
        let entry = bucketMap.get(bk);
        if (!entry) {
          entry = { t: bk, nodeSums: new Map(), nodeCounts: new Map() };
          bucketMap.set(bk, entry);
        }
        entry.nodeSums.set(node.name, (entry.nodeSums.get(node.name) || 0) + p.v);
        entry.nodeCounts.set(node.name, (entry.nodeCounts.get(node.name) || 0) + 1);
      }
    }
    let aggPts = Array.from(bucketMap.values())
      .filter((e) => e.nodeSums.size > 0)
      .sort((a, b) => a.t - b.t)
      .map((e) => {
        let sum = 0;
        const byNode = {};
        for (const [nName, nSum] of e.nodeSums.entries()) {
          const avg = nSum / (e.nodeCounts.get(nName) || 1);
          byNode[nName] = Math.round(avg * 10) / 10;
          sum += avg;
        }
        return { t: e.t, v: Math.round(sum * 10) / 10, byNode };
      });

    if (!aggPts.length && clusterHist.dec.length) {
      const step = POLL_MS / 1000;
      const n = clusterHist.dec.length;
      aggPts = [];
      for (let i = 0; i < n; i += 1) {
        const v = clusterHist.dec[i];
        if (v != null && Number.isFinite(v)) {
          aggPts.push({ t: tEnd - (n - 1 - i) * step, v, byNode: {} });
        }
      }
    }

    const isLive = liveAny && liveTotal > 0.1;
    if (pill) {
      pill.textContent = liveAny ? (liveTotal.toFixed(1) + " tok/s") : "—";
      pill.classList.toggle("is-live", isLive);
    }
    if (sub) {
      if (isLive) {
        const base = "cluster total";
        sub.textContent = tpGroups.length ? (base + " · TP " + tpGroups.join(",")) : base;
      } else {
        sub.textContent = tpGroups.length ? ("idle · TP " + tpGroups.join(",")) : "idle";
      }
    }
    if (legend) {
      if (genSpeedMode === "node" && perNode.length) {
        legend.hidden = false;
        const items = perNode.map((n) => {
          const suffix = n.isFollower
            ? (n.tpLeader ? " (TP→" + n.tpLeader + ")" : " (TP)")
            : (n.liveDec != null ? " " + n.liveDec.toFixed(0) : "");
          return el("span", { className: "hist-lg-item" }, [
            el("i", { className: "lg-sq", style: "background:" + n.color + (n.isFollower ? ";opacity:0.5" : "") }),
            n.name + suffix,
          ]);
        });
        legend.replaceChildren(...items);
      } else {
        legend.hidden = true;
      }
    }

    const spanS = Math.max(60, Math.min(windowS, Math.max(windowS, tEnd - minSampleTs)));
    const plotStart = tEnd - spanS;
    if (axis) {
      axis.replaceChildren(
        el("span", { textContent: fmtWindowAgoLabel(spanS) }),
        el("span", { textContent: "now" })
      );
    }

    if (!canvas || activeTab !== "overview") return;
    const view = setupCanvas(canvas, 0, measureGrowCanvasHeight(canvas, 146));
    if (!view) return;
    const { ctx, width, height } = view;
    ctx.clearRect(0, 0, width, height);

    const padL = 42;
    const padR = 10;
    const padT = 10;
    const padB = 10;
    if (axis) {
      axis.setAttribute("style", "padding-left:" + padL + "px;padding-right:" + padR + "px");
    }
    const plotW = Math.max(10, width - padL - padR);
    const plotH = Math.max(10, height - padT - padB);

    let rawMax = 0;
    if (genSpeedMode === "node") {
      for (const n of perNode) {
        for (const p of n.pts) {
          if (p.t >= plotStart && p.v != null && p.v > rawMax) rawMax = p.v;
        }
      }
    } else {
      for (const p of aggPts) {
        if (p.t >= plotStart && p.v > rawMax) rawMax = p.v;
      }
    }
    const yMax = niceAxisMax(rawMax, 40);

    // Gridlines + Y-axis labels
    ctx.strokeStyle = "#1d221f";
    ctx.lineWidth = 1;
    ctx.font = "9.5px ui-monospace, SFMono-Regular, Menlo, monospace";
    ctx.fillStyle = "#8b958f";
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    const gridSteps = plotH < 72 ? 2 : 4;
    for (let g = 0; g <= gridSteps; g += 1) {
      const gy = Math.round(padT + (plotH / gridSteps) * g) + 0.5;
      ctx.beginPath();
      ctx.moveTo(padL, gy);
      ctx.lineTo(padL + plotW, gy);
      ctx.stroke();
      const labelVal = yMax * (1 - g / gridSteps);
      ctx.fillText(fmtTokAxis(labelVal), padL - 6, gy);
    }

    const toX = (t) => padL + Math.max(0, Math.min(1, (t - plotStart) / spanS)) * plotW;
    const toY = (v) => padT + plotH - Math.max(0, Math.min(1, v / yMax)) * plotH;

    const splitByGap = (pts) => {
      const segs = [];
      let cur = [];
      for (const p of pts) {
        if (cur.length && (p.t - cur[cur.length - 1].t) > gapThresholdS) {
          segs.push(cur);
          cur = [p];
        } else {
          cur.push(p);
        }
      }
      if (cur.length) segs.push(cur);
      return segs;
    };

    if (genSpeedMode === "node") {
      for (const n of perNode) {
        const pts = n.pts.filter((p) => p.t >= plotStart && p.v != null);
        if (!pts.length) continue;
        ctx.strokeStyle = n.color;
        ctx.fillStyle = n.color;
        ctx.lineWidth = 1.6;
        if (n.isFollower && typeof ctx.setLineDash === "function") {
          ctx.setLineDash([4, 3]);
        }
        const segs = splitByGap(pts);
        for (const seg of segs) {
          if (seg.length === 1) {
            ctx.beginPath();
            ctx.arc(toX(seg[0].t), toY(seg[0].v), 2.5, 0, Math.PI * 2);
            ctx.fill();
          } else {
            ctx.beginPath();
            for (let i = 0; i < seg.length; i += 1) {
              const px = toX(seg[i].t);
              const py = toY(seg[i].v);
              if (i === 0) ctx.moveTo(px, py);
              else ctx.lineTo(px, py);
            }
            ctx.stroke();
          }
        }
        if (n.isFollower && typeof ctx.setLineDash === "function") {
          ctx.setLineDash([]);
        }
      }
    } else {
      const pts = aggPts.filter((p) => p.t >= plotStart);
      const segs = splitByGap(pts);
      const grad = (typeof ctx.createLinearGradient === "function")
        ? (() => {
          const g = ctx.createLinearGradient(0, padT, 0, padT + plotH);
          g.addColorStop(0, "rgba(245, 158, 120, 0.24)");
          g.addColorStop(1, "rgba(245, 158, 120, 0.01)");
          return g;
        })()
        : "rgba(245, 158, 120, 0.14)";
      for (const seg of segs) {
        if (seg.length === 1) {
          ctx.fillStyle = "#f59e78";
          ctx.beginPath();
          ctx.arc(toX(seg[0].t), toY(seg[0].v), 3, 0, Math.PI * 2);
          ctx.fill();
          continue;
        }
        ctx.beginPath();
        ctx.moveTo(toX(seg[0].t), padT + plotH);
        for (let i = 0; i < seg.length; i += 1) {
          ctx.lineTo(toX(seg[i].t), toY(seg[i].v));
        }
        ctx.lineTo(toX(seg[seg.length - 1].t), padT + plotH);
        if (typeof ctx.closePath === "function") ctx.closePath();
        ctx.fillStyle = grad;
        ctx.fill();

        ctx.strokeStyle = "#f59e78";
        ctx.lineWidth = 1.8;
        ctx.beginPath();
        for (let i = 0; i < seg.length; i += 1) {
          const px = toX(seg[i].t);
          const py = toY(seg[i].v);
          if (i === 0) ctx.moveTo(px, py);
          else ctx.lineTo(px, py);
        }
        ctx.stroke();
      }
    }

    genChartState = {
      mode: genSpeedMode,
      padL,
      plotW,
      plotStart,
      spanS,
      aggPts: aggPts.filter((p) => p.t >= plotStart),
      perNode,
    };
  }

  function renderPromptSpeedChart() {
    const canvas = document.getElementById("overview-pre-canvas");
    const pill = document.getElementById("overview-pre-pill");
    const sub = document.getElementById("overview-pre-sub");
    const axis = document.getElementById("overview-pre-axis");

    const recent = (lastRequests && Array.isArray(lastRequests.recent)) ? lastRequests.recent : [];
    const allPts = [];
    for (const r of recent) {
      const sp = computeRequestSpeeds(r);
      const ts = r.ts_end || r.ts_start;
      if (sp.prefillTps != null && Number.isFinite(sp.prefillTps) && sp.prefillTps > 0 && Number.isFinite(ts)) {
        allPts.push({
          t: ts,
          tps: sp.prefillTps,
          uncached: sp.uncached || 0,
          ttftMs: sp.ttftMs,
          node: r.group || "—",
          model: r.model || "",
        });
      }
    }
    allPts.sort((a, b) => a.t - b.t);

    const nowTs = (lastRequests && Number.isFinite(lastRequests.now))
      ? lastRequests.now
      : (allPts.length ? Math.max(Date.now() / 1000, allPts[allPts.length - 1].t) : (Date.now() / 1000));

    // Pick tightest trailing window that contains points (5m -> 15m -> 1h -> actual span)
    const candidateSpans = [300, 900, 3600, 21600, 86400];
    let spanS = 300;
    let pts = [];
    if (allPts.length) {
      for (const s of candidateSpans) {
        const filtered = allPts.filter((p) => p.t >= nowTs - s);
        if (filtered.length > 0) {
          spanS = s;
          pts = filtered;
          break;
        }
      }
      if (!pts.length) {
        pts = allPts;
        spanS = Math.max(300, nowTs - allPts[0].t);
      }
    }
    const plotStart = nowTs - spanS;

    // Token-weighted average prompt speed over plotted points
    let avgTps = null;
    if (pts.length) {
      let tokSum = 0;
      let secSum = 0;
      for (const p of pts) {
        if (p.uncached > 0 && p.ttftMs > 0) {
          tokSum += p.uncached;
          secSum += p.ttftMs / 1000;
        }
      }
      avgTps = secSum > 0
        ? (tokSum / secSum)
        : (pts.reduce((a, p) => a + p.tps, 0) / pts.length);
    }

    if (pill) {
      pill.textContent = avgTps != null ? (fmtInt(Math.round(avgTps)) + " tok/s") : "—";
      pill.classList.toggle("is-live", avgTps != null);
    }
    if (sub) {
      sub.textContent = pts.length
        ? (pts.length + " req" + (pts.length === 1 ? "" : "s") + " · one point per finished request")
        : "one point per finished request";
    }
    if (axis) {
      axis.replaceChildren(
        el("span", { textContent: fmtWindowAgoLabel(spanS) }),
        el("span", { textContent: "now" })
      );
    }

    if (!canvas || activeTab !== "overview") return;
    const view = setupCanvas(canvas, 0, measureGrowCanvasHeight(canvas, 146));
    if (!view) return;
    const { ctx, width, height } = view;
    ctx.clearRect(0, 0, width, height);

    const padL = 42;
    const padR = 10;
    const padT = 10;
    const padB = 10;
    if (axis) {
      axis.setAttribute("style", "padding-left:" + padL + "px;padding-right:" + padR + "px");
    }
    const plotW = Math.max(10, width - padL - padR);
    const plotH = Math.max(10, height - padT - padB);

    let rawMax = 0;
    for (const p of pts) {
      if (p.tps > rawMax) rawMax = p.tps;
    }
    const yMax = niceAxisMax(rawMax, 1000);

    // Gridlines + Y-axis labels
    ctx.strokeStyle = "#1d221f";
    ctx.lineWidth = 1;
    ctx.font = "9.5px ui-monospace, SFMono-Regular, Menlo, monospace";
    ctx.fillStyle = "#8b958f";
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    const gridSteps = plotH < 72 ? 2 : 4;
    for (let g = 0; g <= gridSteps; g += 1) {
      const gy = Math.round(padT + (plotH / gridSteps) * g) + 0.5;
      ctx.beginPath();
      ctx.moveTo(padL, gy);
      ctx.lineTo(padL + plotW, gy);
      ctx.stroke();
      const labelVal = yMax * (1 - g / gridSteps);
      ctx.fillText(fmtTokAxis(labelVal), padL - 6, gy);
    }

    const baseY = padT + plotH;
    const screenPts = [];
    for (let i = 0; i < pts.length; i += 1) {
      const p = pts[i];
      const x = padL + Math.max(0, Math.min(1, (p.t - plotStart) / spanS)) * plotW;
      const y = padT + plotH - Math.max(0, Math.min(1, p.tps / yMax)) * plotH;
      const isHover = i === promptHoverIdx;
      const radius = isHover ? 4.8 : 3.6;

      // Stem
      ctx.strokeStyle = isHover ? "#93c5fd" : "rgba(96, 165, 250, 0.55)";
      ctx.lineWidth = isHover ? 2 : 1.5;
      ctx.beginPath();
      ctx.moveTo(x, baseY);
      ctx.lineTo(x, Math.min(baseY, y + radius));
      ctx.stroke();

      // Hollow circle marker
      ctx.fillStyle = "#070908";
      ctx.beginPath();
      ctx.arc(x, y, radius, 0, Math.PI * 2);
      ctx.fill();

      ctx.strokeStyle = isHover ? "#bfdbfe" : "#60a5fa";
      ctx.lineWidth = isHover ? 2.2 : 1.7;
      ctx.beginPath();
      ctx.arc(x, y, radius, 0, Math.PI * 2);
      ctx.stroke();

      screenPts.push({ x, y, pt: p });
    }

    promptChartState = {
      padL,
      plotW,
      screenPts,
    };
  }

  function renderFollowPill() {
    const pill = document.getElementById("overview-follow-pill");
    if (!pill) return;
    if (!followedConv) {
      pill.hidden = true;
      pill.replaceChildren();
      return;
    }
    pill.hidden = false;
    const statusTxt = followedConv.activeId ? "Following" : "Following · waiting";
    const closeBtn = el("button", {
      type: "button",
      className: "follow-pill-x",
      title: "Stop following conversation",
      textContent: "×",
    });
    closeBtn.addEventListener("click", (ev) => {
      ev.stopPropagation();
      followedConv = null;
      renderFollowPill();
      if (lastRequests) renderOverviewRequests(lastRequests);
    });
    pill.replaceChildren(
      sessionChip(followedConv.key),
      el("span", { textContent: statusTxt }),
      closeBtn
    );
  }

  function buildFollowControl(convKey, reqId, isLive) {
    if (!convKey) return null;
    const checked = Boolean(followedConv && followedConv.key === convKey);
    const cb = el("input", { type: "checkbox", className: "follow-cb" });
    cb.checked = checked;
    const lbl = el("label", {
      className: "trace-meta-item follow-inline" + (checked ? " is-checked" : ""),
      title: "Close when this turn completes and auto-open the next continuation (" + String(convKey).slice(0, 8) + ")",
    }, [
      cb,
      el("span", { textContent: "Follow" }),
    ]);
    cb.addEventListener("change", () => {
      if (cb.checked) {
        followedConv = {
          key: convKey,
          activeId: isLive ? reqId : null,
          sourceTailKey: isLive ? null : ("ov:" + reqId),
          completedIds: new Set(isLive ? [] : [reqId]),
        };
      } else if (followedConv && followedConv.key === convKey) {
        followedConv = null;
      }
      renderFollowPill();
      if (lastRequests) renderOverviewRequests(lastRequests);
    });
    return lbl;
  }

  function syncFollowedConversation(activeLive, wrap) {
    if (!followedConv) {
      renderFollowPill();
      return;
    }
    const liveIds = new Set(activeLive.map((it) => String(it.fullId || it.id || "")));
    // 1) If the actively followed request just finished (left inflight), close its expanded view!
    if (followedConv.activeId && !liveIds.has(followedConv.activeId)) {
      const doneTailKey = "ov:" + followedConv.activeId;
      followedConv.completedIds.add(followedConv.activeId);
      openTails.delete(doneTailKey);
      if (wrap && typeof wrap.querySelectorAll === "function") {
        for (const d of wrap.querySelectorAll("details[data-tail]")) {
          if (d.dataset && d.dataset.tail === doneTailKey) d.open = false;
        }
      }
      followedConv.activeId = null;
    }
    // 2) If waiting for next continuation with same shared-cache conversation key, pick the first one (even on fork) and auto-open it!
    if (!followedConv.activeId) {
      const candidates = activeLive
        .filter((it) => {
          const id = String(it.fullId || it.id || "");
          return it.key && it.key === followedConv.key && id && !followedConv.completedIds.has(id);
        })
        .sort((a, b) => ((a.tsStart || 0) - (b.tsStart || 0)) || String(a.fullId || "").localeCompare(String(b.fullId || "")));
      if (candidates.length > 0) {
        const next = candidates[0];
        const nextId = String(next.fullId || next.id);
        // Close the previous recent row where Follow was ticked, if still open
        if (followedConv.sourceTailKey) {
          openTails.delete(followedConv.sourceTailKey);
          if (wrap && typeof wrap.querySelectorAll === "function") {
            for (const d of wrap.querySelectorAll("details[data-tail]")) {
              if (d.dataset && d.dataset.tail === followedConv.sourceTailKey) d.open = false;
            }
          }
          followedConv.sourceTailKey = null;
        }
        followedConv.activeId = nextId;
        const nextTailKey = "ov:" + nextId;
        openTails.set(nextTailKey, true);
        if (wrap && typeof wrap.querySelectorAll === "function") {
          for (const d of wrap.querySelectorAll("details[data-tail]")) {
            if (d.dataset && d.dataset.tail === nextTailKey) d.open = true;
          }
        }
      }
    }
    renderFollowPill();
  }

  function renderOverviewRequests(d) {
    const wrap = document.getElementById("overview-req-stream");
    const pillsEl = document.getElementById("overview-req-pills");
    const countEl = document.getElementById("overview-req-count");
    if (!wrap) return;

    const inflight = d.inflight || [];
    const recent = d.recent || [];
    const direct = d.direct || {};

    if (pillsEl) {
      const pills = [];
      if (inflight.length > 0) {
        pills.push(el("span", { className: "badge st-ok", textContent: "● " + inflight.length + " streaming" }));
      }
      let backendQueued = 0;
      let knownBackends = 0;
      let missingBackends = 0;
      const hotParts = [];
      const statsLive = Boolean(statsPollOk && lastStats && typeof lastStats === "object");
      const gMap = (statsLive && lastStats.groups) || {};
      const clusterObj = statsLive ? lastStats.cluster : null;
      const layoutObj = (clusterObj && typeof clusterObj.layout === "object" && clusterObj.layout) || {};
      const formedFollowers = new Set();
      const formedList = (clusterObj && clusterObj.switcher && Array.isArray(clusterObj.switcher.formed))
        ? clusterObj.switcher.formed
        : [];
      for (const fg of formedList) {
        if (!fg || !Array.isArray(fg.members)) continue;
        for (const m of fg.members) {
          if (m && m !== fg.leader) formedFollowers.add(String(m));
        }
      }
      const bMap = (backendsPollOk && lastBackends && lastBackends.backends) || {};
      const allNodeNames = Array.from(new Set([...Object.keys(gMap), ...Object.keys(bMap)])).sort();
      for (const name of allNodeNames) {
        const g = gMap[name] || {};
        const lay = layoutObj[name] || {};
        const b = bMap[name];
        const w = b && b.ok === true && b.latest && Number.isFinite(b.latest.waiting) ? b.latest.waiting : null;
        if (w != null) {
          knownBackends += 1;
          if (w > 0) {
            backendQueued += w;
            hotParts.push(name + ":" + w);
          }
        } else if (!(lay.borrowed || g.borrowed || g.state === "borrowed" || formedFollowers.has(name))) {
          missingBackends += 1;
        }
      }
      const admObj = clusterObj && typeof clusterObj.admission === "object" ? clusterObj.admission : null;
      const swObj = clusterObj && typeof clusterObj.switcher === "object" ? clusterObj.switcher : null;
      const swGrouped = Boolean(swObj && swObj.enabled && swObj.groups && Object.keys(swObj.groups).length > 0);
      const admQueueWaiters = admObj && Number.isFinite(admObj.waiters) ? admObj.waiters : null;
      const swMemberWaiters = swObj && Number.isFinite(swObj.member_waiters) ? swObj.member_waiters : null;
      const swPromptWaiters = swObj && Number.isFinite(swObj.prompt_waiters) ? swObj.prompt_waiters : null;
      const groupedHoldWaiters = swGrouped
        ? ((swMemberWaiters != null && swPromptWaiters != null) ? (swMemberWaiters + swPromptWaiters) : null)
        : 0;
      const groupedKnownPartial = swGrouped
        ? ((swMemberWaiters != null ? swMemberWaiters : 0) + (swPromptWaiters != null ? swPromptWaiters : 0))
        : 0;
      const groupedAnyKnown = swGrouped && (swMemberWaiters != null || swPromptWaiters != null);
      const holdWaitersKnown = (admQueueWaiters != null ? admQueueWaiters : 0) + groupedKnownPartial;
      const holdAnyKnown = admQueueWaiters != null || groupedAnyKnown;
      const admDisabled = Boolean(statsLive && !(clusterObj && clusterObj.enabled));
      const admComplete = admDisabled || (admQueueWaiters != null && (!swGrouped || groupedHoldWaiters != null));
      if (holdAnyKnown && holdWaitersKnown > 0) hotParts.push("hold:" + holdWaitersKnown);
      const anyKnown = knownBackends > 0 || holdAnyKnown;
      const backendsComplete = statsLive && missingBackends === 0;
      const allKnown = backendsComplete && admComplete && (anyKnown || admDisabled);
      const queuedTotal = anyKnown ? (backendQueued + holdWaitersKnown) : (allKnown ? 0 : null);
      if (queuedTotal != null && queuedTotal > 0) {
        const qCls = queuedTotal >= 3 ? "badge st-err" : "badge st-warn";
        const qTxt = queuedTotal + (allKnown ? " queued" : "+ queued") + (hotParts.length ? " (" + hotParts.join(" ") + ")" : "");
        pills.push(el("span", {
          className: qCls,
          title: "Queued: " + hotParts.join(" · ") + (allKnown ? "" : " (partial telemetry)"),
          textContent: qTxt,
        }));
      } else if (allKnown && queuedTotal === 0) {
        pills.push(el("span", {
          className: "badge",
          title: "No requests waiting in backend or admission queues",
          textContent: "0 queued",
        }));
      } else {
        pills.push(el("span", {
          className: "badge",
          title: "Queue telemetry unavailable or partial",
          textContent: "queue —",
        }));
      }
      const routed = lastStats && lastStats.total ? lastStats.total.routed : null;
      if (routed != null) {
        pills.push(el("span", { className: "badge", textContent: routed + " routed" }));
      }
      pillsEl.replaceChildren(...pills);
    }

    const rows = [];

    // Index existing overview rows & section headers by stable key, and preserve live open state before updating
    const existingByKey = new Map();
    const curChildren = wrap.children || [];
    for (let i = 0; i < curChildren.length; i += 1) {
      const ch = curChildren[i];
      if (!ch) continue;
      if (ch.dataset && ch.dataset.rowKey) {
        existingByKey.set(ch.dataset.rowKey, ch);
      }
      const det = typeof ch.querySelector === "function" ? ch.querySelector("details[data-tail]") : null;
      if (det && det.dataset && det.dataset.tail) {
        if (det.open) {
          const pre = det.querySelector("pre");
          openTails.set(det.dataset.tail, pre ? pre.scrollTop : true);
        } else {
          openTails.delete(det.dataset.tail);
        }
      }
    }

    const activeLive = collectActiveRequests(d, lastBackends).filter((item) => !item.isDirect);
    for (const item of activeLive) recordConvLabel(item.key, item);
    for (const r of recent) recordConvLabel(r.key, r);
    syncFollowedConversation(activeLive, wrap);
    const maxRecent = Math.max(12, 18 - activeLive.length * 2);
    const recentTailKey = (r) => "ov:" + String(r.id || [r.ts_start || 0, r.group || "", String(r.path || "")].join("|"));
    const shownRecent = recent.slice(0, maxRecent);
    // Keep any currently-open recent preview visible even if new traffic pushes it past maxRecent
    if (recent.length > maxRecent) {
      for (let i = maxRecent; i < recent.length; i += 1) {
        if (openTails.has(recentTailKey(recent[i]))) {
          shownRecent.push(recent[i]);
        }
      }
    }
    const seenOvTails = new Set();
    // Keep openTails alive for any request still present in inflight or the full recent ring
    const knownOvTails = new Set();
    for (const r of recent) {
      knownOvTails.add(recentTailKey(r));
    }

    const reuseSecHead = (key, leftTxt, rightTxt, extraCls, rightBtn) => {
      const prev = existingByKey.get(key);
      if (prev) {
        existingByKey.delete(key);
        const spans = prev.children || [];
        if (spans[0] && spans[0].textContent !== leftTxt) spans[0].textContent = leftTxt;
        const rightWrap = spans[1];
        if (rightWrap && rightBtn) {
          const existingBtn = typeof rightWrap.querySelector === "function"
            ? rightWrap.querySelector(".req-stop-all-btn")
            : null;
          const labelSpan = rightWrap.children && rightWrap.children[0];
          if (existingBtn && labelSpan) {
            if (labelSpan.textContent !== rightTxt) labelSpan.textContent = rightTxt;
          } else {
            rightWrap.replaceChildren(el("span", { textContent: rightTxt }), rightBtn);
          }
        } else if (rightWrap && rightWrap.textContent !== rightTxt) {
          rightWrap.textContent = rightTxt;
        }
        return prev;
      }
      const rightNode = rightBtn
        ? el("span", { className: "req-sec-right" }, [el("span", { textContent: rightTxt }), rightBtn])
        : el("span", { className: "req-sec-sub", textContent: rightTxt });
      return el("div", { className: "req-sec-head" + (extraCls ? " " + extraCls : ""), dataset: { rowKey: key } }, [
        el("span", { className: "req-sec-title", textContent: leftTxt }),
        rightNode,
      ]);
    };

    // Option A: 2-line structured Live cards with click-to-expand prompt preview & metadata
    if (activeLive.length > 0) {
      const stopAllBtn = el("button", {
        type: "button",
        className: "req-stop-all-btn",
        title: "Force-close all live requests",
        textContent: "Stop all",
      });
      stopAllBtn.addEventListener("click", async (ev) => {
        ev.preventDefault();
        ev.stopPropagation();
        if (stopAllBtn.disabled) return;
        stopAllBtn.disabled = true;
        stopAllBtn.textContent = "Stopping…";
        try {
          await cancelRequests({ all: true });
        } finally {
          stopAllBtn.disabled = false;
          stopAllBtn.textContent = "Stop all";
        }
      });
      rows.push(reuseSecHead("hdr:live", "LIVE · " + activeLive.length, "click row for preview", "is-live-head", stopAllBtn));
    }
    for (const item of activeLive) {
      const pathStr = String(item.path || "");
      const modelFull = item.requestedModel || item.displayModel || "";
      const modelShort = fmtModelShort(modelFull);
      const tokSummary = item.contextTokens != null
        ? ((item.contextApprox ? "~" : "") + fmtTokCompact(item.contextTokens) + (item.generatedTokens > 0 ? " → " + fmtTokCompact(item.generatedTokens) : ""))
        : (item.bytesIn > 0 ? fmtBytes(item.bytesIn) : "—");
      const hitPct = (item.reusedTokens != null && item.contextTokens > 0)
        ? Math.round((item.reusedTokens / item.contextTokens) * 100)
        : null;
      const speedTxt = item.speedTps != null ? (fmtRateCompact(item.speedTps) + " t/s") : "—";
      const latTxt = item.elapsedS != null ? fmtElapsedActive(item.elapsedS) : "—";
      const stableId = String(item.fullId || [item.tsStart || 0, item.node || "", pathStr].join("|"));
      const rowKey = "live:" + stableId;
      // Share exact same tailKey ("ov:<id>") with completed recent rows so an open preview stays open when the request finishes!
      const tailKey = "ov:" + stableId;
      seenOvTails.add(tailKey);
      knownOvTails.add(tailKey);
      const isFollowed = Boolean(followedConv && item.key && followedConv.key === item.key);
      const convInfo = resolveConvLabel(item.key, item);
      const stepLabel = fmtStepBoxLabel(item);
      const liveSig = [
        item.node || "",
        modelFull,
        item.loadedModel || "",
        stepLabel,
        tokSummary,
        hitPct == null ? "" : hitPct,
        speedTxt,
        latTxt,
        item.reusedTokens == null ? "" : item.reusedTokens,
        item.generatedTokens || 0,
        item.promptTail || "",
        convInfo.swarm || "",
        convInfo.member || "",
        convInfo.repo || "",
        convInfo.convTitle || "",
        convInfo.turns || "",
        isFollowed ? "1" : "0",
        openTails.has(tailKey) ? "o" : "c",
      ].join("|");

      const prevLiveRow = existingByKey.get(rowKey);
      if (prevLiveRow && prevLiveRow.dataset && prevLiveRow.dataset.rowSig === liveSig) {
        existingByKey.delete(rowKey);
        rows.push(prevLiveRow);
        continue;
      }

      const liveMetaItems = [];
      const addMeta = (k, v) => {
        if (v == null || v === "") return;
        liveMetaItems.push(el("span", { className: "trace-meta-item" }, [
          el("span", { className: "trace-meta-k", textContent: k }),
          el("span", { className: "trace-meta-v", textContent: v }),
        ]));
      };
      addMeta("Started", fmtTime(item.tsStart));
      addMeta("Node", item.node);
      if (modelFull) addMeta("Model", modelFull);
      if (item.loadedModel && item.loadedModel !== modelFull) addMeta("Loaded", item.loadedModel);
      if (convInfo.repo) addMeta("Repo", convInfo.repo);
      if (convInfo.convTitle) addMeta("Task", convInfo.convTitle);
      if (convInfo.turns != null) addMeta("Turns", String(convInfo.turns));
      addMeta("Client", item.client);
      addMeta("Route", (item.method || "POST") + " " + pathStr);
      if (item.step.cls === "is-pre" && item.prefillDone != null && item.prefillTotal > 0) {
        addMeta("Prefill", fmtInt(Math.min(item.prefillDone, item.prefillTotal)) + " / " + fmtInt(item.prefillTotal));
      }
      if (item.contextTokens != null) {
        addMeta(
          "Tokens",
          (item.contextApprox ? "~" : "") + fmtInt(item.contextTokens) +
          (hitPct != null ? " (" + hitPct + "% reused)" : "") +
          (item.generatedTokens > 0 ? " → " + fmtInt(item.generatedTokens) : "")
        );
      } else if (item.bytesIn > 0) {
        addMeta("Input", fmtBytes(item.bytesIn));
      }

      const stopBtn = item.fullId ? el("button", {
        type: "button",
        className: "req-stop-btn",
        title: "Force-close request",
        "aria-label": "Force-close request",
        textContent: "×",
      }) : null;
      if (stopBtn) {
        stopBtn.addEventListener("click", async (ev) => {
          ev.preventDefault();
          ev.stopPropagation();
          if (stopBtn.disabled) return;
          stopBtn.disabled = true;
          try {
            await cancelRequests({ id: String(item.fullId) });
          } finally {
            stopBtn.disabled = false;
          }
        });
      }

      const summaryCard = el("div", { className: "live-card" }, [
        el("div", { className: "live-card-top" }, [
          el("div", { className: "live-card-id" }, [
            el("span", { className: "trace-node", textContent: item.node || "…" }),
            el("span", {
              className: "trace-model" + (modelFull ? "" : " is-empty"),
              title: modelFull ? ("Model: " + modelFull + (item.loadedModel && item.loadedModel !== modelFull ? " · Loaded: " + item.loadedModel : "")) : "",
              textContent: modelShort || "—",
            }),
            sessionChip(item.key),
            el("span", { className: "live-client", title: item.client, textContent: item.client }),
            buildConvSummaryNode(convInfo, "live-conv"),
          ]),
          el("div", { className: "live-card-stats" }, [
            buildStepPillNode(item, "trace-step"),
            el("span", { className: "trace-speed live-speed" + (item.speedTps != null ? "" : " is-empty"), textContent: speedTxt }),
            el("span", { className: "live-elapsed", textContent: latTxt }),
            stopBtn,
          ]),
        ]),
        el("div", { className: "live-card-bot" }, [
          buildActiveContextBar(item, "trace-bar is-live-bar", "tb-"),
          el("span", { className: "trace-toks", textContent: tokSummary }),
          hitPct != null ? el("span", { className: "live-cache-pct", textContent: hitPct + "% hit" }) : null,
        ]),
      ]);

      if (prevLiveRow) {
        existingByKey.delete(rowKey);
        prevLiveRow.dataset.rowSig = liveSig;
        const det = prevLiveRow.querySelector("details.trace-details");
        if (det) {
          det.open = openTails.has(tailKey);
          const sumEl = det.querySelector("summary");
          if (sumEl) sumEl.replaceChildren(summaryCard);
          const metaEl = det.querySelector(".trace-meta-grid");
          if (metaEl) {
            const followCtrl = buildFollowControl(item.key, stableId, true);
            metaEl.replaceChildren(...(followCtrl ? [...liveMetaItems, followCtrl] : liveMetaItems));
          }
          const preEl = det.querySelector("pre");
          const nextTail = item.promptTail ? String(item.promptTail) : "";
          if (nextTail) {
            if (preEl) {
              if (preEl.textContent !== nextTail) preEl.textContent = nextTail;
            } else {
              det.appendChild(el("pre", { textContent: nextTail }));
            }
          } else if (preEl && typeof det.removeChild === "function") {
            det.removeChild(preEl);
          }
          rows.push(prevLiveRow);
          continue;
        }
      }

      const liveFollowCtrl = buildFollowControl(item.key, stableId, true);
      const detChildren = [
        el("summary", null, summaryCard),
        el("div", { className: "trace-meta-grid" }, liveFollowCtrl ? [...liveMetaItems, liveFollowCtrl] : liveMetaItems),
      ];
      if (item.promptTail) {
        detChildren.push(el("pre", { textContent: String(item.promptTail) }));
      }
      const det = el("details", { className: "trace-details", dataset: { tail: tailKey }, open: openTails.has(tailKey) }, detChildren);
      det.addEventListener("toggle", () => {
        if (det.open) openTails.set(tailKey, true);
        else openTails.delete(tailKey);
      });
      rows.push(el("div", { className: "trace-row is-live", dataset: { rowKey, rowSig: liveSig } }, [det]));
    }

    if (shownRecent.length > 0) {
      rows.push(reuseSecHead("hdr:recent", "RECENT", shownRecent.length + " of " + recent.length, "is-recent-head"));
    }

    // Completed rows: crisp fixed-width aligned 1-line strips with expandable detail & preview drawer
    for (const r of shownRecent) {
      const pathStr = String(r.path || "");
      const rowKey = "rec:" + String(r.id || [r.ts_start || 0, r.group || "", pathStr].join("|"));
      const recConvInfo = resolveConvLabel(r.key, r);
      const rowSig = [
        r.ts_start || 0,
        r.ts_end || 0,
        r.group || "",
        r.model || "",
        r.status || "",
        r.error ? 1 : 0,
        r.prompt_tokens == null ? "" : r.prompt_tokens,
        r.cached_tokens == null ? "" : r.cached_tokens,
        r.completion_tokens == null ? "" : r.completion_tokens,
        r.bytes_in || 0,
        r.bytes_out || 0,
        r.ttfb_ms == null ? "" : r.ttfb_ms,
        r.ttft_ms == null ? "" : r.ttft_ms,
        r.dur_ms == null ? "" : r.dur_ms,
        r.total_ms == null ? "" : r.total_ms,
        r.held_ms || 0,
        r.mode || "",
        r.N || "",
        r.fetch || "",
        r.reason || "",
        r.moved_from || "",
        r.prompt_tail || "",
        recConvInfo.swarm || "",
        recConvInfo.member || "",
        recConvInfo.repo || "",
        recConvInfo.convTitle || "",
        recConvInfo.turns || "",
        (followedConv && r.key && followedConv.key === r.key) ? "1" : "0",
        openTails.has("ov:" + String(r.id || [r.ts_start || 0, r.group || "", pathStr].join("|"))) ? "o" : "c",
      ].join("|");
      const tailKey = "ov:" + String(r.id || [r.ts_start || 0, r.group || "", pathStr].join("|"));
      seenOvTails.add(tailKey);

      const prevRow = existingByKey.get(rowKey);
      if (prevRow && prevRow.dataset && prevRow.dataset.rowSig === rowSig) {
        existingByKey.delete(rowKey);
        rows.push(prevRow);
        continue;
      }

      const client = [r.ua, r.client].filter(Boolean)[0] || "client";
      const sp = computeRequestSpeeds(r);
      const promptNum = sp.prompt != null ? sp.prompt : 0;
      const compNum = sp.comp != null ? sp.comp : 0;
      const total = Math.max(1, promptNum + compNum);
      const wHit = sp.cachedKnown ? (sp.cached / total) * 100 : 0;
      const wPre = sp.cachedKnown ? (sp.uncached / total) * 100 : 0;
      const wPromptUnknown = !sp.cachedKnown && promptNum > 0 ? (promptNum / total) * 100 : 0;
      const wDec = (compNum / total) * 100;

      const badges = [];
      if (r.moved_from) {
        badges.push(el("span", { className: "badge st-rdma", textContent: r.moved_from + "→" + (r.group || "?") }));
      }
      if (r.error || (r.status != null && r.status >= 400)) {
        badges.push(el("span", { className: "badge st-err", textContent: r.status != null ? String(r.status) : "err" }));
      }

      const hasTokens = sp.prompt != null || sp.comp != null;
      const hasBytes = (r.bytes_in || 0) > 0 || (r.bytes_out || 0) > 0;
      const promptLabel = sp.prompt != null ? fmtTokCompact(sp.prompt) : "?";
      const compLabel = sp.comp != null ? fmtTokCompact(sp.comp) : "?";
      const tokTxt = hasTokens
        ? (promptLabel + " → " + compLabel)
        : (hasBytes ? fmtBytes(r.bytes_in || r.bytes_out || 0) : "—");
      const tokTitle = hasTokens
        ? (
          "prompt " + (sp.prompt != null ? sp.prompt : "?") +
          (sp.cachedKnown ? " (reused " + sp.cached + ")" : "") +
          " → out " + (sp.comp != null ? sp.comp : "?") +
          (hasBytes ? " · " + fmtBytes(r.bytes_in || 0) + " in / " + fmtBytes(r.bytes_out || 0) + " out" : "")
        )
        : (hasBytes ? (fmtBytes(r.bytes_in || 0) + " in / " + fmtBytes(r.bytes_out || 0) + " out") : "");

      let speedTxt = "";
      let speedCls = "trace-speed";
      let speedTitle = "";
      if (sp.decodeTps != null) {
        speedTxt = fmtRateCompact(sp.decodeTps) + " t/s";
        speedCls += " is-dec";
        speedTitle = "Decode " + fmtRate(sp.decodeTps, "t/s") + (sp.prefillTps != null ? " · Prefill " + fmtRate(sp.prefillTps, "t/s") : "");
      } else if (sp.prefillTps != null) {
        speedTxt = fmtRateCompact(sp.prefillTps) + " p/s";
        speedCls += " is-pre";
        speedTitle = "Prefill " + fmtRate(sp.prefillTps, "t/s");
      } else if (badges.length && sp.totalMs != null) {
        speedTxt = fmtMs(sp.totalMs);
        speedTitle = "Total " + fmtMs(sp.totalMs) + (sp.heldMs > 0 ? " · Held " + fmtMs(sp.heldMs) : "");
      }

      const latTxt = sp.totalMs != null ? fmtMs(sp.totalMs) : fmtMs(sp.ttfbMs);
      const latTitle = [
        sp.totalMs != null ? "Total " + fmtMs(sp.totalMs) : null,
        sp.heldMs > 0 ? "Held " + fmtMs(sp.heldMs) : null,
        sp.ttftMs != null ? "TTFT " + fmtMs(sp.ttftMs) : (sp.ttfbMs != null ? "TTFB " + fmtMs(sp.ttfbMs) : null),
      ].filter(Boolean).join(" · ");
      const ts = r.ts_end || r.ts_start;
      const barTitle = sp.cachedKnown
        ? ("reused " + sp.cached + " · new " + sp.uncached + " · out " + (sp.comp != null ? sp.comp : "?"))
        : ("prompt " + (sp.prompt != null ? sp.prompt : "?") + " · out " + (sp.comp != null ? sp.comp : "?"));

      const modelStr = r.model ? String(r.model) : "";
      const modelShort = fmtModelShort(modelStr);
      const line = el("div", { className: "trace-line" }, [
        el("span", { className: "trace-time", title: fmtTime(ts) + " · " + client, textContent: fmtClock(ts) }),
        el("span", { className: "trace-node", textContent: r.group || "—" }),
        el("span", {
          className: "trace-model" + (modelStr ? "" : " is-empty"),
          title: [modelStr ? ("Model: " + modelStr) : null, client ? ("Client: " + client) : null, (r.method || "POST") + " " + pathStr].filter(Boolean).join(" · "),
          textContent: modelShort || "—",
        }),
        el("span", { className: "trace-client", title: client, textContent: client }),
        buildConvSummaryNode(recConvInfo, "trace-conv"),
        sessionChip(r.key),
        el("div", { className: "trace-bar", title: barTitle }, [
          wHit > 0.5 ? el("div", { className: "tb-hit", style: "width:" + wHit.toFixed(1) + "%" }) : null,
          wPre > 0.5 ? el("div", { className: "tb-pre", style: "width:" + wPre.toFixed(1) + "%" }) : null,
          wPromptUnknown > 0.5 ? el("div", { className: "tb-prompt", style: "width:" + wPromptUnknown.toFixed(1) + "%" }) : null,
          wDec > 0.5 ? el("div", { className: "tb-dec", style: "width:" + wDec.toFixed(1) + "%" }) : null,
        ]),
        el("span", { className: "trace-toks", title: tokTitle, textContent: tokTxt }),
        el("span", { className: speedCls, title: speedTitle, textContent: speedTxt }),
        badges.length
          ? el("span", { className: "trace-badges" }, badges)
          : el("span", { className: "trace-lat", title: latTitle, textContent: latTxt }),
      ]);

      const recStableId = String(r.id || [r.ts_start || 0, r.group || "", pathStr].join("|"));
      const recMetaGrid = buildTraceMetaGrid(r, sp);
      const recFollowCtrl = buildFollowControl(r.key, recStableId, false);
      if (recFollowCtrl) recMetaGrid.appendChild(recFollowCtrl);
      const detChildren = [
        el("summary", null, line),
        recMetaGrid,
      ];
      if (r.prompt_tail) {
        detChildren.push(el("pre", { textContent: String(r.prompt_tail) }));
      }
      const det = el("details", { className: "trace-details", dataset: { tail: tailKey }, open: openTails.has(tailKey) }, detChildren);
      det.addEventListener("toggle", () => {
        if (det.open) openTails.set(tailKey, true);
        else openTails.delete(tailKey);
      });
      rows.push(el("div", { className: "trace-row is-compact", dataset: { rowKey, rowSig } }, [det]));
    }
    for (const k of Array.from(openTails.keys())) {
      if (k.startsWith("ov:") && !knownOvTails.has(k)) openTails.delete(k);
    }

    // Surface up to 1 recent direct bypass anomaly row
    let directCount = 0;
    for (const [bName, g] of Object.entries(direct)) {
      const dRows = (g && g.available && Array.isArray(g.rows)) ? g.rows : [];
      directCount += dRows.length;
      if (dRows.length > 0 && rows.length < 11) {
        const dr = dRows[0];
        const p = dr.prompt_tokens || 0;
        const c = dr.cached_tokens || 0;
        const hitW = p > 0 ? (Math.min(c, p) / p) * 100 : 0;
        const dTs = dr.ts_end || dr.ts_start;
        const dModelStr = dr.model ? String(dr.model) : "";
        rows.push(
          el("div", { className: "trace-row is-compact" }, [
            el("div", { className: "trace-line" }, [
              el("span", { className: "trace-time", title: fmtTime(dTs), textContent: fmtClock(dTs) }),
              el("span", { className: "trace-node", style: "color:var(--led-prefill)", textContent: bName }),
              el("span", {
                className: "trace-model" + (dModelStr ? "" : " is-empty"),
                title: [dModelStr ? ("Model: " + dModelStr) : null, dr.client || dr.peer || "direct"].filter(Boolean).join(" · "),
                textContent: fmtModelShort(dModelStr) || "—",
              }),
              el("span", { className: "trace-client", textContent: dr.client || dr.peer || "direct" }),
              el("span", { className: "trace-conv" }),
              el("span", { className: "sess-chip" }),
              el("div", { className: "trace-bar" }, [
                hitW > 0 ? el("div", { className: "tb-hit", style: "width:" + hitW.toFixed(1) + "%" }) : null,
                el("div", { className: "tb-pre", style: "width:" + Math.max(0, 100 - hitW).toFixed(1) + "%" }),
              ]),
              el("span", { className: "trace-toks", textContent: fmtTokCompact(p) }),
              el("span", { className: "trace-speed", textContent: "" }),
              el("span", { className: "trace-badges" }, el("span", { className: "badge st-warn", textContent: "Direct" })),
            ]),
          ])
        );
      }
    }

    if (!rows.length) {
      rows.push(el("div", { className: "empty-state", textContent: "No requests yet" }));
    }

    reconcileListChildren(wrap, rows);
    if (countEl) {
      countEl.textContent =
        (inflight.length ? inflight.length + " live · " : "") +
        shownRecent.length + "/" + recent.length + " recent" +
        (directCount ? " · " + directCount + " direct" : "");
    }
  }

  function reconcileListChildren(container, nextNodes) {
    if (typeof container.insertBefore !== "function" || typeof container.removeChild !== "function") {
      container.replaceChildren(...nextNodes);
      return;
    }
    const desired = new Set(nextNodes);
    for (let i = container.children.length - 1; i >= 0; i -= 1) {
      const ch = container.children[i];
      if (!desired.has(ch)) {
        container.removeChild(ch);
      }
    }
    for (let i = 0; i < nextNodes.length; i += 1) {
      const want = nextNodes[i];
      const cur = container.children[i] || null;
      if (cur !== want) {
        container.insertBefore(want, cur);
      }
    }
  }

  function renderBackends(d) {
    lastBackends = d;
    const meta = document.getElementById("backends-meta");
    if (meta) {
      meta.textContent = "Sampler interval " + (d.interval_s != null ? d.interval_s + "s" : "—") + " · Updated " + fmtTime(d.now);
    }

    const cardsWrap = document.getElementById("backends-cards");
    const backends = d.backends || {};
    const names = Object.keys(backends).sort();
    const cards = [];
    const sessionRows = [];

    for (const name of names) {
      const b = backends[name] || {};
      const latest = b.latest || {};
      const series = b.series || {};
      const w5 = b.window_5m || {};
      const ok = Boolean(b.ok);

      const cSpeed = el("canvas", { className: "chart-canvas", height: "88" });
      const cQueue = el("canvas", { className: "chart-canvas", height: "88" });
      const cGpu = el("canvas", { className: "chart-canvas", height: "88" });
      const cMem = el("canvas", { className: "chart-canvas", height: "88" });

      cSpeed.dataset.backendChart = name + ":speed";
      cQueue.dataset.backendChart = name + ":queue";
      cGpu.dataset.backendChart = name + ":gpu";
      cMem.dataset.backendChart = name + ":mem";

      const ageText = b.fetched_at && d.now ? fmtAge(Math.max(0, d.now - b.fetched_at)) + " ago" : "never";
      const bDn = findDisplayNode(name, b.box || name);
      const bChip = b.chip || (bDn && bDn.chip) || null;
      const bCpu = b.cpu_cores || (bDn && bDn.cpu_cores) || null;
      const bGpu = b.gpu_cores || (bDn && bDn.gpu_cores) || null;
      const bMem = b.mem_total_gb || (bDn && bDn.mem_total_gb) || null;
      const specBits = [bChip, bCpu && bGpu ? bCpu + "c/" + bGpu + "g" : null, bMem ? Math.round(bMem) + "GB" : null].filter(Boolean);
      const card = el("section", { className: "panel" }, [
        el("div", { className: "panel-head" }, [
          el("div", null, [
            el("h2", { className: "panel-title", textContent: name + (b.box ? " · " + b.box : "") + (specBits.length ? " (" + specBits.join(" · ") + ")" : "") }),
            el("div", { className: "panel-sub mono", textContent: (b.model ? b.model + " · " : "") + (b.at || "—") + " · fetched " + ageText + (b.note ? " · " + b.note : "") }),
          ]),
          el("span", { className: "badge " + (ok ? "st-ok" : "st-err"), textContent: ok ? "OK" : "DOWN" }),
        ]),
        el("div", { className: "panel-body" }, [
          el("div", { className: "group-metrics" }, [
            makeCell("Decode / Prefill", fmtRate(latest.decode_tps) + " / " + fmtRate(latest.prefill_tps), "tok/s live"),
            makeCell("Running / Waiting", (latest.running != null ? latest.running : 0) + " / " + (latest.waiting != null ? latest.waiting : 0), "prefilling " + (latest.prefilling != null ? latest.prefilling : 0)),
            makeCell("TTFT p50 / p90 (5m)", fmtMs(w5.ttft_p50_ms) + " / " + fmtMs(w5.ttft_p90_ms), (w5.requests || 0) + " req in 5m"),
            makeCell("Cache Hit Rate (5m)", fmtRatioPct(w5.cache_hit_rate), "GPU " + fmtPctVal(latest.gpu_pct) + " · Mem " + fmtRate(latest.memory_gb, "GB")),
          ]),
          el("div", { className: "charts-grid" }, [
            el("div", { className: "chart-box" }, [
              el("div", { className: "chart-head" }, [
                el("span", { className: "chart-title", textContent: "Decode & Prefill (tok/s)" }),
                el("span", { className: "chart-val", textContent: "dec " + fmtRate(latest.decode_tps) + " · pre " + fmtRate(latest.prefill_tps) }),
              ]),
              cSpeed,
            ]),
            el("div", { className: "chart-box" }, [
              el("div", { className: "chart-head" }, [
                el("span", { className: "chart-title", textContent: "Running & Waiting" }),
                el("span", { className: "chart-val", textContent: (latest.running || 0) + " run · " + (latest.waiting || 0) + " wait" }),
              ]),
              cQueue,
            ]),
            el("div", { className: "chart-box" }, [
              el("div", { className: "chart-head" }, [
                el("span", { className: "chart-title", textContent: "GPU Utilization (%)" }),
                el("span", { className: "chart-val", textContent: fmtPctVal(latest.gpu_pct) }),
              ]),
              cGpu,
            ]),
            el("div", { className: "chart-box" }, [
              el("div", { className: "chart-head" }, [
                el("span", { className: "chart-title", textContent: "Memory (GB)" }),
                el("span", { className: "chart-val", textContent: fmtRate(latest.memory_gb, "GB") }),
              ]),
              cMem,
            ]),
          ]),
        ]),
      ]);
      cards.push(card);

      if (activeTab === "backends") {
        scheduleDraw("backend:" + name, () => drawBackendCharts(name, series, cSpeed, cQueue, cGpu, cMem));
      }

      for (const sess of b.sessions || []) {
        const sModel = sess.model || b.model || "";
        sessionRows.push(
          el("tr", null, [
            el("td", { textContent: name }),
            el("td", { className: "req-model", title: sModel, textContent: sModel || "—" }),
            el("td", { textContent: sess.phase || "—" }),
            el("td", { textContent: sess.context_tokens != null ? String(sess.context_tokens) : "—" }),
            el("td", { textContent: sess.cached_tokens != null ? String(sess.cached_tokens) : "—" }),
            el("td", { textContent: sess.generated_tokens != null ? String(sess.generated_tokens) : "—" }),
            el("td", { textContent: sess.client || "—" }),
          ])
        );
      }
    }

    if (cardsWrap) {
      if (!cards.length) {
        cards.push(el("section", { className: "panel" }, el("div", { className: "empty-state meta", textContent: "No backends reported" })));
      }
      releaseCanvases(cardsWrap);
      cardsWrap.replaceChildren(...cards);
    }

    const sessMeta = document.getElementById("backends-sessions-meta");
    if (sessMeta) {
      sessMeta.textContent = sessionRows.length + " active session" + (sessionRows.length === 1 ? "" : "s");
    }
    const sessTbl = document.getElementById("backends-sessions-table");
    if (sessTbl) {
      buildTable(
        sessTbl,
        ["Backend", "Model", "Phase", "Context Tokens", "Cached Tokens", "Generated Tokens", "Client"],
        sessionRows,
        "No active sessions"
      );
    }

    renderOverviewNodes();
    renderTelemetryStrip(false);
    renderGenSpeedChart();
    renderActiveRequests();
    if (lastRequests) renderOverviewRequests(lastRequests);
  }

  function drawBackendCharts(name, series, cSpeed, cQueue, cGpu, cMem) {
    const s = series || {};
    drawLineChart(
      cSpeed,
      [
        { data: s.decode_tps || [], color: "#00e178" },
        { data: s.prefill_tps || [], color: "#ffbe28" },
      ],
      { min: 0, defaultMax: 10, height: 88 }
    );
    drawLineChart(
      cQueue,
      [
        { data: s.running || [], color: "#00e178" },
        { data: s.waiting || [], color: "#ff6452" },
      ],
      { min: 0, defaultMax: 2, height: 88 }
    );
    drawLineChart(
      cGpu,
      [{ data: s.gpu_pct || [], color: "#00c8ff" }],
      { min: 0, max: 100, height: 88 }
    );
    drawLineChart(
      cMem,
      [{ data: s.memory_gb || [], color: "#c77dff" }],
      { min: 0, defaultMax: 16, height: 88 }
    );
  }

  function rowId(r) {
    return r.id || (String(r.ts_start || "") + ":" + String(r.key || ""));
  }

  function captureOpenTails() {
    for (const d of document.querySelectorAll("details[data-tail]")) {
      const pre = d.querySelector("pre");
      if (d.open) {
        openTails.set(d.dataset.tail, pre ? pre.scrollTop : 0);
      } else {
        openTails.delete(d.dataset.tail);
      }
    }
  }

  function restoreOpenTails() {
    for (const d of document.querySelectorAll("details[data-tail]")) {
      if (openTails.has(d.dataset.tail)) {
        d.open = true;
        const pre = d.querySelector("pre");
        if (pre) pre.scrollTop = openTails.get(d.dataset.tail) || 0;
      }
    }
  }

  function buildTailCell(promptTail, id) {
    if (!promptTail) {
      return el("td", { className: "tail", textContent: "—" });
    }
    const flat = String(promptTail).replace(/\s+/g, " ").trim();
    const preview = flat.length > 72 ? "…" + flat.slice(-72) : flat;
    const isOpen = openTails.has(id);
    const pre = el("pre", { textContent: String(promptTail) });
    const details = el(
      "details",
      { dataset: { tail: id }, open: isOpen },
      [
        el("summary", { textContent: preview || "(prompt tail)" }),
        pre,
      ]
    );
    return el("td", { className: "tail" }, details);
  }

  function routerNotes(r) {
    const notes = [];
    if (r.moved_from) notes.push("moved from " + r.moved_from);
    if (r.fetch && r.fetch !== "none") notes.push("fetch " + r.fetch);
    if (r.held_ms) notes.push("held " + fmtMs(r.held_ms));
    if (r.mode === "tp4") notes.push("tp4");
    if (r.cut) notes.push("cut");
    if (r.refused) notes.push("refused");
    if (r.client_gone) notes.push("client left");
    if (r.reason) notes.push(r.reason);
    return notes.join(" · ");
  }

  function renderRequests(d) {
    lastRequests = d;
    captureOpenTails();

    const routerTbl = document.getElementById("req-router-table");
    const routerMeta = document.getElementById("req-router-meta");
    const inflight = d.inflight || [];
    const recent = d.recent || [];

    if (routerMeta) {
      routerMeta.textContent =
        inflight.length + " in flight · newest " + recent.length + " finished" +
        (d.seeded ? " · " + d.seeded + " seeded from log" : "");
    }

    if (routerTbl) {
      const rows = [];
      for (const r of inflight) {
        const mStr = r.model ? String(r.model) : "";
        rows.push(
          el("tr", { className: "live" }, [
            el("td", { textContent: fmtTime(r.ts_start) }),
            el("td", { textContent: r.group || "routing" }),
            el("td", { className: "req-model" + (mStr ? "" : " is-empty"), title: mStr, textContent: mStr || "—" }),
            el("td", { textContent: (r.method || "POST") + " " + (r.path || "") }),
            el("td", { className: "st", textContent: "◐ " + fmtDur(r.age_s) }),
            el("td", { textContent: "—" }),
            el("td", { textContent: "—" }),
            el("td", { textContent: "—" }),
            el("td", { className: "sans", textContent: [r.client, r.ua].filter(Boolean).join(" ") || "—" }),
            el("td", { textContent: r.key || "—" }),
            el("td", { className: "sans", textContent: "" }),
            buildTailCell(r.prompt_tail, rowId(r)),
          ])
        );
      }
      for (const r of recent) {
        const bad = Boolean(r.error || r.status == null || r.status >= 400);
        const sp = computeRequestSpeeds(r);
        const mStr = r.model ? String(r.model) : "";
        rows.push(
          el("tr", { className: bad ? "bad" : "" }, [
            el("td", { textContent: fmtTime(r.ts_start) }),
            el("td", { textContent: r.group || "—" }),
            el("td", { className: "req-model" + (mStr ? "" : " is-empty"), title: mStr, textContent: mStr || "—" }),
            el("td", { textContent: (r.method || "POST") + " " + (r.path || "") }),
            el("td", { className: "st", textContent: r.status == null ? "none" : String(r.status) }),
            el("td", { textContent: fmtTok(r.prompt_tokens, r.cached_tokens, r.completion_tokens) }),
            el("td", { textContent: fmtMs(r.ttfb_ms) }),
            el("td", { textContent: fmtMs(sp.totalMs) }),
            el("td", { className: "sans", textContent: [r.client, r.ua].filter(Boolean).join(" ") || "—" }),
            el("td", { textContent: r.key || "—" }),
            el("td", { className: "sans", textContent: routerNotes(r) }),
            buildTailCell(r.prompt_tail, rowId(r)),
          ])
        );
      }
      buildTable(
        routerTbl,
        ["Started", "Group", "Model", "Request", "Status", "Tokens in → out", "TTFB", "Duration", "Client", "Session", "Notes", "Prompt tail"],
        rows,
        "No requests yet"
      );
    }

    const directWrap = document.getElementById("req-direct-container");
    if (directWrap) {
      const direct = d.direct || {};
      const names = Object.keys(direct).sort();
      const blocks = [];
      for (const name of names) {
        const g = direct[name] || {};
        const rows = g.rows || [];
        const summary = g.available
          ? rows.length + " direct · " + (g.via_router || 0) + " via router (last " + (g.total || 0) + " on server)"
          : (g.note || "unavailable");
        const groupEl = el("div", { className: "direct-group" }, [
          el("div", { className: "direct-head" }, [
            el("span", null, [name + " ", el("span", { className: "meta mono", textContent: g.at || "" })]),
            el("span", { className: "meta mono", textContent: summary }),
          ]),
        ]);
        if (g.available) {
          const tbl = el("table", { className: "data-table req-table" });
          const trs = rows.map((r) => {
            const bad = r.outcome && r.outcome !== "success";
            const mStr = r.model ? String(r.model) : "";
            return el("tr", { className: bad ? "bad" : "" }, [
              el("td", { textContent: fmtTime(r.ts_end) }),
              el("td", { className: "req-model" + (mStr ? "" : " is-empty"), title: mStr, textContent: mStr || "—" }),
              el("td", { textContent: (r.path || "") + (r.stream ? " (stream)" : "") }),
              el("td", { className: "st", textContent: r.outcome || "—" }),
              el("td", { textContent: fmtTok(r.prompt_tokens, r.cached_tokens, r.generation_tokens) }),
              el("td", { textContent: fmtMs(r.ttft_ms) }),
              el("td", { textContent: fmtMs(r.dur_ms) }),
              el("td", { className: "sans", textContent: r.client || "—" }),
              el("td", { textContent: r.peer || "—" }),
              buildTailCell(r.prompt_tail, "direct:" + name + ":" + String(r.id || r.ts_end || "")),
            ]);
          });
          buildTable(
            tbl,
            ["Ended", "Model", "Request", "Outcome", "Tokens in → out", "TTFT", "Duration", "Client", "Peer", "Prompt tail"],
            trs,
            "No direct requests in server ring"
          );
          groupEl.appendChild(el("div", { className: "tbl-wrap" }, tbl));
        }
        blocks.push(groupEl);
      }
      if (!blocks.length) {
        blocks.push(el("div", { className: "meta", textContent: "No backends configured" }));
      }
      directWrap.replaceChildren(...blocks);
    }

    renderActiveRequests();
    renderOverviewRequests(d);
    renderPromptSpeedChart();
    renderOverviewNodes();
    restoreOpenTails();
  }

  function showKeyDrawer(show) {
    const drawer = document.getElementById("key-drawer");
    if (!drawer) return;
    drawer.hidden = !show;
    if (show) {
      const inp = document.getElementById("key-input");
      if (inp) inp.focus();
    }
  }

  function renderDisplay(state) {
    lastDisplay = state;
    const disabledCard = document.getElementById("display-disabled");
    const activeWrap = document.getElementById("display-active");
    if (disabledCard) disabledCard.hidden = true;
    if (activeWrap) activeWrap.hidden = false;

    const layouts = Array.isArray(state.layouts) && state.layouts.length ? state.layouts : DEFAULT_LAYOUTS;
    const pinned = state.layout || "auto";
    const current = state.current || layouts[0];

    const autoBtn = document.getElementById("display-auto-btn");
    if (autoBtn) {
      autoBtn.classList.toggle("is-active", pinned === "auto");
      autoBtn.setAttribute("aria-pressed", pinned === "auto" ? "true" : "false");
    }

    const layoutMeta = document.getElementById("display-layout-meta");
    if (layoutMeta) {
      const dim = state.dim_factor != null ? " · dim " + Math.round(state.dim_factor * 100) + "%" : "";
      const rot = state.rotate_s != null ? " · rotate " + state.rotate_s + "s" : "";
      layoutMeta.textContent = "active: " + current + " · mode: " + pinned + rot + dim;
    }

    const mirror = state.mirror || {};
    const mirrorBtn = document.getElementById("display-mirror-btn");
    if (mirrorBtn) {
      const enabled = Boolean(mirror.enabled);
      mirrorBtn.textContent = enabled ? "Mirror: On" : "Mirror: Off";
      mirrorBtn.classList.toggle("is-active", enabled);
      mirrorBtn.setAttribute("aria-pressed", enabled ? "true" : "false");
      mirrorBtn.dataset.enabled = enabled ? "1" : "0";
    }

    const mirrorMeta = document.getElementById("display-mirror-meta");
    if (mirrorMeta) {
      const parts = ["sent " + (mirror.sent != null ? mirror.sent : 0)];
      if (mirror.last_ok !== undefined && mirror.last_ok !== null) {
        parts.push("last_ok: " + (mirror.last_ok ? "true" : "false"));
      }
      if (mirror.last_sent_at != null) {
        parts.push("at " + fmtTime(mirror.last_sent_at));
      }
      if (mirror.url) {
        parts.push("url: " + mirror.url);
      }
      if (mirror.last_error) {
        parts.push("error: " + mirror.last_error);
      }
      mirrorMeta.textContent = parts.join(" · ");
    }

    renderDisplayGallery(layouts, pinned, current);

    const nodesTbl = document.getElementById("display-nodes-table");
    if (nodesTbl) {
      const nodeRows = (state.nodes || []).map((n) => {
        const st = String(n.state || "ABSENT").toUpperCase();
        const stCls = st === "LIVE" ? "st-live" : st === "IDLE" || st === "STALE" ? "st-idle" : "st-absent";
        return el("tr", null, [
          el("td", { textContent: n.name || "—" }),
          el("td", null, el("span", { className: "badge " + stCls, textContent: st })),
          el("td", { textContent: n.source || "—" }),
          el("td", { textContent: fmtAge(n.age) }),
          el("td", { textContent: fmtPctVal(n.gpu) }),
          el("td", { textContent: fmtPctVal(n.mem) }),
          el("td", { textContent: fmtRate(n.dec) }),
          el("td", { textContent: fmtRate(n.pre) }),
          el("td", { textContent: n.temp != null ? Math.round(n.temp) + "C" : "—" }),
          el("td", { textContent: n.watts != null ? Math.round(n.watts) + "W" : "—" }),
          el("td", { textContent: fmtPctVal(n.cpu) }),
          el("td", { textContent: n.tp != null ? String(n.tp) : "—" }),
        ]);
      });
      buildTable(
        nodesTbl,
        ["Node", "State", "Source", "Age", "GPU", "Mem", "Decode", "Prefill", "Temp", "Watts", "CPU", "TP"],
        nodeRows,
        "No display nodes configured"
      );
    }

    renderTelemetryStrip(false);
    renderOverviewNodes();
    const rdmaSig = Array.isArray(state.nodes)
      ? state.nodes.map((n) => (n && n.name ? n.name : "") + ":" + (n && n.state ? n.state : "") + ":" + JSON.stringify((n && n.rdma_ports) || null)).join("|")
      : "";
    if (rdmaSig !== lastRdmaPortsSig) {
      lastRdmaPortsSig = rdmaSig;
      if (lastStats) renderClusterStrip(lastStats);
    }
  }

  function renderDisplayGallery(layouts, pinned, current) {
    const gallery = document.getElementById("display-gallery");
    if (!gallery) return;

    const existingKey = gallery.dataset.layouts || "";
    const nextKey = layouts.join(",");
    frameTick = (frameTick + 1) % 64;

    if (existingKey !== nextKey) {
      gallery.dataset.layouts = nextKey;
      const tiles = layouts.map((name) => {
        const img = el("img", {
          className: "pixel-frame",
          alt: "Display layout " + name,
          src: ROUTES.displayFrame + "?layout=" + encodeURIComponent(name) + "&t=" + frameTick,
        });
        const badgeWrap = el("div", { className: "gallery-badges" });
        return el(
          "button",
          {
            type: "button",
            className: "gallery-tile",
            dataset: { layout: name },
          },
          [
            el("div", { className: "gallery-head" }, [
              el("span", { className: "gallery-name", textContent: name }),
              badgeWrap,
            ]),
            img,
          ]
        );
      });
      gallery.replaceChildren(...tiles);
    } else if (activeTab === "display" && !document.hidden) {
      for (const tile of gallery.querySelectorAll(".gallery-tile")) {
        const name = tile.dataset.layout;
        const img = tile.querySelector("img.pixel-frame");
        if (img && name) {
          img.src = ROUTES.displayFrame + "?layout=" + encodeURIComponent(name) + "&t=" + frameTick;
        }
      }
    }

    for (const tile of gallery.querySelectorAll(".gallery-tile")) {
      const name = tile.dataset.layout;
      const isCur = name === current;
      const isPin = name === pinned;
      tile.classList.toggle("is-current", isCur);
      tile.classList.toggle("is-pinned", isPin);
      const badgeWrap = tile.querySelector(".gallery-badges");
      if (badgeWrap) {
        const badges = [];
        if (isCur) badges.push(el("span", { className: "badge st-ok", textContent: "active" }));
        if (isPin) badges.push(el("span", { className: "badge st-warn", textContent: "pinned" }));
        badgeWrap.replaceChildren(...badges);
      }
    }
  }

  function renderDisplayDisabled() {
    lastDisplay = null;
    const disabledCard = document.getElementById("display-disabled");
    const activeWrap = document.getElementById("display-active");
    if (disabledCard) disabledCard.hidden = false;
    if (activeWrap) activeWrap.hidden = true;
    renderTelemetryStrip(false);
  }

  async function fetchJson(url, options, timeoutMs) {
    const ctl = new AbortController();
    const ms = Number.isFinite(timeoutMs) && timeoutMs > 0 ? timeoutMs : FETCH_TIMEOUT_MS;
    const timer = setTimeout(() => ctl.abort(), ms);
    try {
      const opts = Object.assign({ cache: "no-store", signal: ctl.signal }, options || {});
      return await fetch(url, opts);
    } finally {
      clearTimeout(timer);
    }
  }

  async function pollStats() {
    if (busy.stats) return;
    busy.stats = true;
    try {
      const res = await fetchJson(ROUTES.stats);
      if (res.status === 401) {
        statsPollOk = false;
        setBanner("stats", "Router API key required for /stats.json (401)", "warn", "key");
        if (lastRequests) renderOverviewRequests(lastRequests);
        return;
      }
      if (!res.ok) throw new Error("HTTP " + res.status);
      const data = await res.json();
      statsPollOk = true;
      setBanner("stats", null);
      renderOverview(data);
      if (lastRequests) renderOverviewRequests(lastRequests);
    } catch (err) {
      statsPollOk = false;
      setBanner("stats", "Failed to poll /stats.json (" + err.message + ")");
      if (lastRequests) renderOverviewRequests(lastRequests);
    } finally {
      busy.stats = false;
    }
  }

  async function pollBackends() {
    if (busy.backends) return;
    busy.backends = true;
    try {
      const res = await fetchJson(ROUTES.backends);
      if (res.status === 401) {
        backendsPollOk = false;
        setBanner("backends", "Router API key required for /backends.json (401)", "warn", "key");
        if (lastRequests) renderOverviewRequests(lastRequests);
        return;
      }
      if (!res.ok) throw new Error("HTTP " + res.status);
      const data = await res.json();
      backendsPollOk = true;
      telemetryDirty = true;
      setBanner("backends", null);
      renderBackends(data);
    } catch (err) {
      backendsPollOk = false;
      setBanner("backends", "Failed to poll /backends.json (" + err.message + ")");
      if (lastRequests) renderOverviewRequests(lastRequests);
    } finally {
      busy.backends = false;
    }
  }

  async function pollRequests() {
    if (busy.requests) return;
    busy.requests = true;
    const notice = document.getElementById("req-auth-notice");
    const promptBtn = document.getElementById("req-key-prompt-btn");
    const meta = document.getElementById("req-router-meta");
    try {
      const usedKey = loadKey();
      const res = await fetchJson(ROUTES.requests, { headers: authHeaders() });
      if (res.status === 401) {
        lastRequests = null;
        renderOverviewNodes();
        const msg = usedKey ? "Invalid router API key (401)" : "Router API key required to view request feed (401)";
        if (notice) {
          notice.textContent = msg;
          notice.hidden = false;
        }
        if (promptBtn) {
          promptBtn.textContent = usedKey ? "Update API key" : "Add API key";
          promptBtn.hidden = false;
        }
        if (meta) meta.textContent = msg;
        const ovWrap = document.getElementById("overview-req-stream");
        if (ovWrap) {
          ovWrap.replaceChildren(
            el("div", { className: "empty-state empty-state-auth" }, [
              el("div", { textContent: msg }),
              makeAddKeyButton(usedKey ? "Update API key" : "Add API key"),
            ])
          );
        }
        setBanner("requests", msg, "warn", "key");
        return;
      }
      if (!res.ok) throw new Error("HTTP " + res.status);
      const data = await res.json();
      if (notice) notice.hidden = true;
      if (promptBtn) promptBtn.hidden = true;
      setBanner("requests", null);
      renderRequests(data);
    } catch (err) {
      if (meta) meta.textContent = "Request feed failed: " + err.message;
      setBanner("requests", "Failed to poll /requests.json (" + err.message + ")");
    } finally {
      busy.requests = false;
    }
  }

  async function pollDisplay() {
    if (busy.display) return;
    busy.display = true;
    try {
      const res = await fetchJson(ROUTES.displayState, { headers: authHeaders() });
      if (res.status === 404) {
        setBanner("display", null);
        renderDisplayDisabled();
        return;
      }
      if (res.status === 401) {
        setBanner("display", "API key required to view display status (401)", "warn", "key");
        return;
      }
      if (!res.ok) throw new Error("HTTP " + res.status);
      const data = await res.json();
      telemetryDirty = true;
      setBanner("display", null);
      renderDisplay(data);
    } catch (err) {
      setBanner("display", "Failed to poll /display/state.json (" + err.message + ")");
    } finally {
      busy.display = false;
    }
  }

  async function cancelRequests(body) {
    try {
      const res = await fetchJson(ROUTES.requestsCancel, {
        method: "POST",
        headers: Object.assign({ "Content-Type": "application/json" }, authHeaders()),
        body: JSON.stringify(body),
      });
      if (res.status === 401) {
        setBanner("requests", "Router API key required to force-close requests (401)", "warn", "key");
        showKeyDrawer(true);
        return;
      }
      if (!res.ok) {
        const parsed = typeof res.json === "function" ? await res.json().catch(() => null) : null;
        setBanner("requests", "Stop failed (" + (parsed && parsed.error ? String(parsed.error) : ("HTTP " + res.status)) + ")");
        return;
      }
      setBanner("requests", null);
      await pollRequests();
      setTimeout(() => { pollRequests(); }, 400);
    } catch (err) {
      setBanner("requests", "Stop failed (" + err.message + ")");
    }
  }

  async function postClusterLease(node, action, body, failPrefix, releaseMeta) {
    if (pendingLeaseNodes.has(node)) return;
    pendingLeaseNodes.set(node, action);
    leaseErrors.delete(node);
    renderOverviewNodes(true);
    try {
      const res = await fetchJson(ROUTES.clusterLease, {
        method: "POST",
        headers: Object.assign({ "Content-Type": "application/json" }, authHeaders()),
        body: JSON.stringify(body),
      }, 40000);
      if (res.status === 401) {
        leaseErrors.set(node, "Router API key required to manage leases (401)");
        showKeyDrawer(true);
        return;
      }
      if (!res.ok) {
        let detail = "HTTP " + res.status;
        const parsed = typeof res.json === "function" ? await res.json().catch(() => null) : null;
        if (parsed && parsed.error) detail = String(parsed.error);
        leaseErrors.set(node, failPrefix + " (" + detail + ")");
        return;
      }
      if (action === "acquire") {
        const parsed = typeof res.json === "function" ? await res.json().catch(() => null) : null;
        if (parsed && parsed.pending === true) {
          leaseErrors.set(node, "Lease still draining — check node status shortly");
          await pollStats();
          setTimeout(() => { pollStats(); }, 1500);
          return;
        }
        leaseFormNode = null;
      } else if (action === "release") {
        const parsed = typeof res.json === "function" ? await res.json().catch(() => null) : null;
        if (!parsed || parsed.already_released !== true) {
          returningLeaseNodes.set(node, Object.assign({ since: Date.now() }, leaseKey(releaseMeta)));
        } else {
          returningLeaseNodes.delete(node);
        }
      }
      leaseErrors.delete(node);
      await pollStats();
      setTimeout(() => { pollStats(); }, 900);
    } catch (err) {
      leaseErrors.set(node, failPrefix + " (" + err.message + ")");
    } finally {
      pendingLeaseNodes.delete(node);
      renderOverviewNodes(true);
    }
  }

  async function acquireNodeLease(node, owner, durationS) {
    const trimmedOwner = String(owner || "").trim();
    if (trimmedOwner) {
      safeSetStorage(LEASE_OWNER_SLOT, trimmedOwner);
    }
    const payload = {
      action: "acquire",
      node,
      unload_model: true,
      duration_s: Number.isFinite(durationS) && durationS > 0 ? Math.floor(durationS) : 0,
    };
    if (trimmedOwner) payload.owner = trimmedOwner;
    await postClusterLease(node, "acquire", payload, "Lease rejected");
  }

  async function releaseNodeLease(node, lay) {
    await postClusterLease(node, "release", { action: "release", node }, "Release failed", lay);
  }

  async function setClusterMode(mode) {
    if (pendingClusterMode !== null) return;
    pendingClusterMode = mode;
    clusterModeErr = null;
    if (lastStats) renderClusterStrip(lastStats);
    try {
      const res = await fetchJson(ROUTES.clusterMode, {
        method: "POST",
        headers: Object.assign({ "Content-Type": "application/json" }, authHeaders()),
        body: JSON.stringify({ mode }),
      });
      if (res.status === 401) {
        clusterModeErr = "Router API key required to change cluster mode (401)";
        showKeyDrawer(true);
        return;
      }
      if (!res.ok) {
        let detail = "HTTP " + res.status;
        const body = typeof res.json === "function" ? await res.json().catch(() => null) : null;
        if (body && body.error) detail = String(body.error);
        clusterModeErr = "Mode switch rejected (" + detail + ")";
        return;
      }
      const data = await res.json();
      if (data && data.manual_mode && lastStats && lastStats.cluster && lastStats.cluster.switcher) {
        lastStats.cluster.switcher.manual_mode = data.manual_mode;
      }
      clusterModeErr = null;
      await pollStats();
      setTimeout(() => { pollStats(); }, 900);
    } catch (err) {
      clusterModeErr = "Mode switch failed (" + err.message + ")";
    } finally {
      pendingClusterMode = null;
      if (lastStats) renderClusterStrip(lastStats);
    }
  }

  async function selectLayout(layout) {
    try {
      const res = await fetchJson(ROUTES.displaySelect, {
        method: "POST",
        headers: Object.assign({ "Content-Type": "application/json" }, authHeaders()),
        body: JSON.stringify({ layout }),
      });
      if (res.status === 401) {
        setBanner("display", "API key required to select display layout (401)", "warn", "key");
        showKeyDrawer(true);
        return;
      }
      if (!res.ok) throw new Error("HTTP " + res.status);
      await res.json();
      setBanner("display", null);
      await pollDisplay();
    } catch (err) {
      setBanner("display", "Layout selection failed (" + err.message + ")");
    }
  }

  async function toggleMirror() {
    const btn = document.getElementById("display-mirror-btn");
    const currentlyEnabled = btn && btn.dataset.enabled === "1";
    try {
      const res = await fetchJson(ROUTES.displayMirror, {
        method: "POST",
        headers: Object.assign({ "Content-Type": "application/json" }, authHeaders()),
        body: JSON.stringify({ enabled: !currentlyEnabled }),
      });
      if (res.status === 401) {
        setBanner("display", "API key required to toggle mirror (401)", "warn", "key");
        showKeyDrawer(true);
        return;
      }
      if (!res.ok) throw new Error("HTTP " + res.status);
      await res.json();
      setBanner("display", null);
      await pollDisplay();
    } catch (err) {
      setBanner("display", "Mirror toggle failed (" + err.message + ")");
    }
  }

  function effectiveKwhRate(data) {
    if (statsCustomRate != null && Number.isFinite(statsCustomRate)) return statsCustomRate;
    const srv = data && Number.isFinite(data.electricity_usd_per_kwh) ? data.electricity_usd_per_kwh : 0.15;
    return srv;
  }

  function setStatsWindow(win) {
    if (!STATS_WINDOWS.includes(win)) return;
    statsWindow = win;
    safeSetStorage(STATS_WIN_SLOT, win);
    syncStatsWindowButtons();
    pollStatsHistory(true);
  }

  function syncStatsWindowButtons() {
    for (const btn of document.querySelectorAll(".stats-win-btn[data-window]")) {
      const active = btn.dataset.window === statsWindow;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-pressed", active ? "true" : "false");
    }
  }

  function encodeModelOption(model) {
    return model == null ? "missing" : "val:" + String(model);
  }
  function decodeModelOption(raw) {
    if (!raw) return { model: "", modelMissing: false };
    if (raw === "missing") return { model: "", modelMissing: true };
    if (raw.startsWith("val:")) return { model: raw.slice(4), modelMissing: false };
    return { model: raw, modelMissing: false };
  }

  function clearStatsFilters() {
    statsFilter.model = "";
    statsFilter.modelMissing = false;
    statsFilter.swarm = "";
    statsFilter.member = "";
    statsFilter.memberMissing = false;
    statsFilter.session = "";
    pollStatsHistory(true);
  }

  function buildStatsHistoryUrl() {
    const qs = new URLSearchParams();
    qs.set("window", statsWindow);
    if (statsFilter.modelMissing) qs.set("model_missing", "1");
    else if (statsFilter.model) qs.set("model", statsFilter.model);
    if (statsFilter.swarm) qs.set("swarm", statsFilter.swarm);
    if (statsFilter.memberMissing) qs.set("member_missing", "1");
    else if (statsFilter.member) qs.set("member", statsFilter.member);
    if (statsFilter.session) qs.set("session", statsFilter.session);
    return ROUTES.statsHistory + "?" + qs.toString();
  }

  async function pollStatsHistory(force) {
    if (busy.statsHistory && !force) return;
    busy.statsHistory = true;
    const seq = ++statsHistorySeq;
    try {
      const usedKey = loadKey();
      const res = await fetchJson(buildStatsHistoryUrl(), { headers: authHeaders() });
      if (seq !== statsHistorySeq) return;
      if (res.status === 401) {
        const msg = usedKey ? "Invalid router API key for /stats/history.json (401)" : "Router API key required to view Stats history (401)";
        setBanner("statsHistory", msg, "warn", "key");
        const kpis = document.getElementById("stats-kpis");
        if (kpis) {
          kpis.replaceChildren(
            el("div", { className: "stats-kpi-card" }, [
              el("div", { className: "stats-kpi-label", textContent: "Authentication required" }),
              el("div", { className: "stats-kpi-sub", textContent: msg }),
              makeAddKeyButton(usedKey ? "Update API key" : "Add API key"),
            ])
          );
        }
        return;
      }
      if (res.status === 503) {
        setBanner("statsHistory", null);
        renderStatsDisabled();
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
    } finally {
      if (seq === statsHistorySeq) busy.statsHistory = false;
    }
  }

  function renderStatsDisabled() {
    const kpis = document.getElementById("stats-kpis");
    if (kpis) {
      kpis.replaceChildren(
        el("div", { className: "stats-kpi-card" }, [
          el("div", { className: "stats-kpi-label", textContent: "Stats store disabled" }),
          el("div", { className: "stats-kpi-sub", textContent: "Set stats.enabled = true in router.json to record SQLite usage and electricity history." }),
        ])
      );
    }
  }

  let statsSessionOptions = [];
  let statsSessionComboOpen = false;
  let statsSessionComboIdx = -1;

  function formatSessionChoiceLabel(item) {
    if (!item) return "";
    const sid = String(item.value || "");
    const shortId = sid.length > 16 ? sid.slice(0, 14) + "…" : sid;
    const who = item.member || item.swarm || item.ua || "";
    return who ? (shortId + " · " + who) : shortId;
  }

  function filteredSessionOptions(query) {
    const q = String(query || "").trim().toLowerCase();
    if (!q) return statsSessionOptions.slice(0, 50);
    const prefix = [];
    const sub = [];
    for (const item of statsSessionOptions) {
      const hay = item.search || "";
      if (item.value.toLowerCase().startsWith(q) || (item.member && item.member.toLowerCase().startsWith(q))) {
        prefix.push(item);
      } else if (hay.includes(q)) {
        sub.push(item);
      }
    }
    return prefix.concat(sub).slice(0, 50);
  }

  function syncSessionComboInput() {
    const inp = document.getElementById("stats-filter-session");
    const clr = document.getElementById("stats-session-clear");
    if (clr) clr.hidden = !statsFilter.session;
    if (!inp || document.activeElement === inp) return;
    if (!statsFilter.session) {
      inp.value = "";
      return;
    }
    const found = statsSessionOptions.find((x) => x.value === statsFilter.session);
    inp.value = found ? formatSessionChoiceLabel(found) : statsFilter.session;
  }

  function closeSessionCombo(restore) {
    statsSessionComboOpen = false;
    statsSessionComboIdx = -1;
    const inp = document.getElementById("stats-filter-session");
    const list = document.getElementById("stats-session-listbox");
    if (inp) inp.setAttribute("aria-expanded", "false");
    if (list) list.hidden = true;
    if (restore && inp) {
      if (!statsFilter.session) {
        inp.value = "";
      } else {
        const found = statsSessionOptions.find((x) => x.value === statsFilter.session);
        inp.value = found ? formatSessionChoiceLabel(found) : statsFilter.session;
      }
    }
  }

  function applySessionFilter(sid) {
    statsFilter.session = String(sid || "").trim();
    closeSessionCombo(true);
    const clr = document.getElementById("stats-session-clear");
    if (clr) clr.hidden = !statsFilter.session;
    pollStatsHistory(true);
  }

  function renderSessionComboList(query) {
    const inp = document.getElementById("stats-filter-session");
    const list = document.getElementById("stats-session-listbox");
    if (!inp || !list) return;
    const matches = filteredSessionOptions(query);
    if (statsSessionComboIdx >= matches.length) statsSessionComboIdx = matches.length - 1;
    const rows = [];
    if (!String(query || "").trim()) {
      const allRow = el("div", {
        className: "stats-combo-item" + (statsFilter.session === "" ? " is-selected" : ""),
        role: "option",
      }, [
        el("span", { className: "stats-combo-item-main", textContent: "All sessions" }),
        el("span", { className: "stats-combo-item-meta", textContent: fmtInt(statsSessionOptions.length) + " recent" }),
      ]);
      allRow.addEventListener("mousedown", (ev) => {
        ev.preventDefault();
        applySessionFilter("");
      });
      rows.push(allRow);
    }
    if (!matches.length) {
      const qTrim = String(query || "").trim();
      rows.push(el("div", {
        className: "stats-combo-empty",
        textContent: qTrim ? ("No match in top " + statsSessionOptions.length + " — press Enter to filter exact ID") : "No sessions in this window",
      }));
    } else {
      matches.forEach((item, idx) => {
        const sid = item.value;
        const shortId = sid.length > 18 ? sid.slice(0, 16) + "…" : sid;
        const whoBits = [];
        if (item.swarm) whoBits.push(item.swarm);
        if (item.member) whoBits.push(item.member);
        else if (item.ua) whoBits.push(item.ua);
        const mainText = whoBits.length ? (shortId + " · " + whoBits.join("/")) : shortId;
        const row = el("div", {
          className: "stats-combo-item"
            + (idx === statsSessionComboIdx ? " is-active" : "")
            + (statsFilter.session === sid ? " is-selected" : ""),
          role: "option",
          title: sid + (whoBits.length ? " — " + whoBits.join(" / ") : ""),
        }, [
          el("span", { className: "stats-combo-item-main", textContent: mainText }),
          el("span", { className: "stats-combo-item-meta", textContent: fmtInt(item.requests || 0) + " req" }),
        ]);
        row.addEventListener("mousedown", (ev) => {
          ev.preventDefault();
          applySessionFilter(sid);
        });
        rows.push(row);
      });
    }
    list.replaceChildren(...rows);
    list.hidden = false;
    statsSessionComboOpen = true;
    inp.setAttribute("aria-expanded", "true");
  }

  function populateStatsSelect(selEl, allLabel, items, currentValue, currentLabel) {
    if (!selEl) return;
    const opts = [el("option", { value: "", textContent: allLabel })];
    let found = currentValue === "";
    for (const item of items) {
      const val = typeof item === "string" ? item : item.value;
      const lbl = typeof item === "string" ? item : item.label;
      if (val === currentValue) found = true;
      opts.push(el("option", { value: val, textContent: lbl }));
    }
    if (!found && currentValue) {
      opts.push(el("option", { value: currentValue, textContent: currentLabel || currentValue }));
    }
    selEl.replaceChildren(...opts);
    selEl.value = currentValue;
  }

  function renderStatsHistory(data) {
    if (!data) return;
    syncStatsWindowButtons();
    const sum = data.summary || {};
    const cov = data.coverage || {};
    const opts = data.filter_options || {};
    const rate = effectiveKwhRate(data);
    const isFiltered = Boolean(data.filtered);

    const rateInp = document.getElementById("stats-rate-input");
    if (rateInp && document.activeElement !== rateInp) {
      rateInp.value = rate.toFixed(2);
    }

    const modelOpts = (Array.isArray(opts.models) ? opts.models : []).map((m) => (
      m == null
        ? { value: encodeModelOption(null), label: "(unrecorded)" }
        : { value: encodeModelOption(m), label: String(m) }
    ));
    const curModelVal = statsFilter.modelMissing
      ? encodeModelOption(null)
      : (statsFilter.model ? encodeModelOption(statsFilter.model) : "");
    const curModelLbl = statsFilter.modelMissing ? "(unrecorded)" : statsFilter.model;
    populateStatsSelect(
      document.getElementById("stats-filter-model"),
      "All models",
      modelOpts,
      curModelVal,
      curModelLbl
    );
    populateStatsSelect(
      document.getElementById("stats-filter-swarm"),
      "All swarms",
      Array.isArray(opts.swarms) ? opts.swarms : [],
      statsFilter.swarm
    );
    statsSessionOptions = (Array.isArray(opts.sessions) ? opts.sessions : []).map((s) => {
      const sid = String(s.session_id || "");
      const swarm = s.swarm ? String(s.swarm) : "";
      const member = s.member ? String(s.member) : "";
      const ua = s.ua ? String(s.ua) : "";
      const requests = numOr(s.requests, 0);
      return {
        value: sid,
        swarm,
        member,
        ua,
        requests,
        search: (sid + " " + swarm + " " + member + " " + ua).toLowerCase(),
      };
    });
    syncSessionComboInput();
    if (statsSessionComboOpen) {
      const seInp = document.getElementById("stats-filter-session");
      if (seInp) renderSessionComboList(seInp.value);
    }

    const memberChip = document.getElementById("stats-member-chip");
    if (memberChip) {
      if (statsFilter.member || statsFilter.memberMissing) {
        memberChip.hidden = false;
        const xBtn = el("button", { type: "button", textContent: "×", title: "Clear member filter" });
        xBtn.addEventListener("click", () => {
          statsFilter.member = "";
          statsFilter.memberMissing = false;
          pollStatsHistory(true);
        });
        memberChip.replaceChildren(
          el("span", { textContent: "member: " + (statsFilter.memberMissing ? "(unnamed)" : statsFilter.member) }),
          xBtn
        );
      } else {
        memberChip.hidden = true;
      }
    }
    const clearBtn = document.getElementById("stats-filter-clear");
    if (clearBtn) {
      clearBtn.hidden = !(statsFilter.model || statsFilter.modelMissing || statsFilter.swarm || statsFilter.member || statsFilter.memberMissing || statsFilter.session);
    }

    const covEl = document.getElementById("stats-coverage-meta");
    if (covEl) {
      const parts = [fmtInt(cov.total_requests_in_db || 0) + " reqs in DB"];
      if (cov.first_request_ts) parts.push("since " + fmtDateShort(cov.first_request_ts));
      if (cov.first_power_ts) parts.push("power since " + fmtDateShort(cov.first_power_ts));
      else parts.push("power: awaiting display watts");
      if (numOr(sum.incomplete_prompt_requests, 0) > 0) {
        parts.push(fmtInt(sum.incomplete_prompt_requests) + " legacy /v1/messages (prompt lower bound)");
      }
      if (cov.persistence_complete === false) {
        const gapReqs = numOr(cov.gap_requests, 0);
        const gapPwr = numOr(cov.gap_power_deltas, 0);
        const gapBits = [];
        if (gapReqs > 0) gapBits.push(fmtInt(gapReqs) + " reqs");
        if (gapPwr > 0) gapBits.push(fmtInt(gapPwr) + " power ticks");
        const detail = gapBits.length ? gapBits.join(", ") + " dropped" : "write error";
        const errHint = cov.last_write_error ? " (" + String(cov.last_write_error) + ")" : "";
        parts.push("storage degraded: " + detail + errHint);
      }
      covEl.textContent = parts.join(" · ");
    }

    // 1. KPI cards
    const kpisEl = document.getElementById("stats-kpis");
    if (kpisEl) {
      const totalTok = numOr(sum.total_tokens, 0);
      const promptTok = numOr(sum.prompt_tokens, 0);
      const cachedTok = numOr(sum.cached_tokens, 0);
      const uncachedTok = numOr(sum.uncached_tokens, 0);
      const unknownCacheTok = numOr(sum.unknown_cache_tokens, 0);
      const compTok = numOr(sum.completion_tokens, 0);
      const hitRate = Number.isFinite(sum.cache_hit_rate) ? sum.cache_hit_rate : null;
      const decTps = Number.isFinite(sum.decode_tps) ? sum.decode_tps : null;
      const preTps = Number.isFinite(sum.prefill_tps) ? sum.prefill_tps : null;
      const reqs = numOr(sum.requests, 0);
      const errs = numOr(sum.errors, 0);
      const errRate = reqs > 0 ? (errs / reqs) * 100 : 0;

      const tokDenom = Math.max(1, cachedTok + uncachedTok + unknownCacheTok + compTok);
      const tokBar = el("div", { className: "stats-prop-bar", title: "Cached / Uncached / Unknown-cache / Output token share" }, [
        el("div", { className: "stats-prop-cached", style: "width:" + ((cachedTok / tokDenom) * 100).toFixed(1) + "%" }),
        el("div", { className: "stats-prop-uncached", style: "width:" + ((uncachedTok / tokDenom) * 100).toFixed(1) + "%" }),
        unknownCacheTok > 0
          ? el("div", { className: "stats-prop-unknown", style: "width:" + ((unknownCacheTok / tokDenom) * 100).toFixed(1) + "%" })
          : null,
        el("div", { className: "stats-prop-output", style: "width:" + ((compTok / tokDenom) * 100).toFixed(1) + "%" }),
      ]);

      const hitCls = hitRate == null ? "" : (hitRate >= 0.8 ? " is-ok" : (hitRate >= 0.5 ? " is-warn" : " is-err"));
      const hitSub = hitRate != null
        ? fmtTokCompact(cachedTok) + " cached · " + fmtTokCompact(uncachedTok) + " uncached" + (unknownCacheTok > 0 ? " · " + fmtTokCompact(unknownCacheTok) + " ?" : "")
        : (unknownCacheTok > 0 ? fmtTokCompact(unknownCacheTok) + " prompt (cache unreported)" : "No cache usage reported in window");

      const clusterTotalWh = Number.isFinite(sum.cluster_total_wh) ? sum.cluster_total_wh : null;
      const clusterActiveWh = Number.isFinite(sum.cluster_active_wh) ? sum.cluster_active_wh : null;
      const clusterIdleWh = Number.isFinite(sum.cluster_idle_wh) ? sum.cluster_idle_wh : null;
      const attrWh = Number.isFinite(sum.attributed_active_wh) ? sum.attributed_active_wh : null;

      let pwrTitle = isFiltered ? "Attributed Energy" : "Cluster Electricity";
      let pwrMain = "—";
      let pwrUsd = "";
      let pwrSub = "Waiting for node watts telemetry";
      let pwrBar = null;

      if (isFiltered) {
        if (attrWh != null) {
          pwrMain = "~" + fmtEnergy(attrWh);
          pwrUsd = fmtUsd((attrWh / 1000) * rate);
          const whPerM = totalTok > 0 ? (attrWh * 1e6 / totalTok) : null;
          const share = (clusterActiveWh != null && clusterActiveWh > 0)
            ? " · " + Math.min(100, (attrWh / clusterActiveWh) * 100).toFixed(1) + "% of cluster active"
            : "";
          pwrSub = (whPerM != null ? whPerM.toFixed(1) + " Wh/Mtok" : "active slice") + share;
        } else {
          pwrSub = "Pre-power or unattributed requests";
        }
      } else if (clusterTotalWh != null) {
        pwrMain = fmtEnergy(clusterTotalWh);
        pwrUsd = fmtUsd((clusterTotalWh / 1000) * rate);
        const whPerM = totalTok > 0 ? (clusterTotalWh * 1e6 / totalTok) : null;
        pwrSub = fmtEnergy(clusterActiveWh || 0) + " active · " + fmtEnergy(clusterIdleWh || 0) + " idle"
          + (whPerM != null ? " · " + whPerM.toFixed(1) + " Wh/Mtok" : "");
        const pDenom = Math.max(1e-9, (clusterActiveWh || 0) + (clusterIdleWh || 0));
        pwrBar = el("div", { className: "stats-prop-bar", title: "Active vs Idle energy" }, [
          el("div", { className: "stats-prop-active", style: "width:" + (((clusterActiveWh || 0) / pDenom) * 100).toFixed(1) + "%" }),
          el("div", { className: "stats-prop-idle", style: "width:" + (((clusterIdleWh || 0) / pDenom) * 100).toFixed(1) + "%" }),
        ]);
      }

      kpisEl.replaceChildren(
        el("div", { className: "stats-kpi-card" }, [
          el("div", { className: "stats-kpi-label" }, [
            el("span", { textContent: "Tokens" }),
            el("span", { className: "mono", textContent: fmtInt(reqs) + " reqs" }),
          ]),
          el("div", { className: "stats-kpi-val", textContent: fmtTokCompact(totalTok) }),
          el("div", {
            className: "stats-kpi-sub",
            textContent: fmtTokCompact(promptTok) + " in (" + fmtTokCompact(uncachedTok) + " uncached"
              + (unknownCacheTok > 0 ? ", " + fmtTokCompact(unknownCacheTok) + " ?" : "")
              + ") · " + fmtTokCompact(compTok) + " out",
          }),
          tokBar,
        ]),
        el("div", { className: "stats-kpi-card" }, [
          el("div", { className: "stats-kpi-label", textContent: "Prompt Cache Hit" }),
          el("div", { className: "stats-kpi-val" + hitCls, textContent: hitRate != null ? (hitRate * 100).toFixed(1) + "%" : "—" }),
          el("div", { className: "stats-kpi-sub", textContent: hitSub }),
        ]),
        el("div", { className: "stats-kpi-card" }, [
          el("div", { className: "stats-kpi-label" }, [
            el("span", { textContent: "Throughput & TTFT" }),
            el("span", { className: "mono", textContent: errs > 0 ? errs + " err (" + errRate.toFixed(1) + "%)" : "0 err" }),
          ]),
          el("div", { className: "stats-kpi-val" }, [
            el("span", { textContent: decTps != null ? fmtRate(decTps, "t/s") : "—" }),
            preTps != null ? el("span", { className: "stats-kpi-aux", textContent: "pre " + fmtRateCompact(preTps) + " t/s" }) : null,
          ]),
          el("div", {
            className: "stats-kpi-sub",
            textContent: "TTFT p50 " + fmtMs(sum.ttft_p50_ms) + " · p90 " + fmtMs(sum.ttft_p90_ms)
              + " · " + fmtBytes(sum.bytes_in || 0) + " in",
          }),
        ]),
        el("div", { className: "stats-kpi-card" }, [
          el("div", { className: "stats-kpi-label" }, [
            el("span", { textContent: pwrTitle }),
            el("span", { className: "mono", textContent: "$" + rate.toFixed(2) + " / kWh" }),
          ]),
          el("div", { className: "stats-kpi-val is-pwr" }, [
            el("span", { textContent: pwrMain }),
            pwrUsd ? el("span", { className: "stats-kpi-aux", textContent: pwrUsd }) : null,
          ]),
          el("div", { className: "stats-kpi-sub", textContent: pwrSub }),
          pwrBar,
        ])
      );
    }

    // 2. Time series chart
    const pwrLbl = document.getElementById("stats-series-pwr-lbl");
    if (pwrLbl) pwrLbl.textContent = isFiltered ? "~Wh / bucket" : "cluster W";
    const seriesSub = document.getElementById("stats-series-sub");
    if (seriesSub) {
      const bktS = numOr(data.bucket_s, 60);
      const bktStr = bktS >= 86400 ? (bktS / 86400) + "d" : (bktS >= 3600 ? (bktS / 3600) + "h" : (bktS >= 60 ? (bktS / 60) + "m" : bktS + "s"));
      seriesSub.textContent = "Window " + String(data.window || statsWindow) + " · " + bktStr + " buckets · " + fmtInt(sum.requests || 0) + " requests";
    }
    drawStatsSeriesChart(data);

    // 3. By Model table
    renderStatsModelsTable(data, rate);

    // 4. Swarms & Sessions table
    const swarms = Array.isArray(data.by_swarm) ? data.by_swarm : [];
    const sessions = Array.isArray(data.by_session) ? data.by_session : [];
    if (!statsEntityTabPinned) {
      statsEntityTab = swarms.length > 0 ? "swarms" : "sessions";
    }
    const swTabBtn = document.getElementById("stats-tab-swarms");
    const seTabBtn = document.getElementById("stats-tab-sessions");
    if (swTabBtn) {
      swTabBtn.textContent = "Swarms (" + swarms.length + ")";
      swTabBtn.classList.toggle("is-active", statsEntityTab === "swarms");
    }
    if (seTabBtn) {
      seTabBtn.textContent = "Sessions (" + sessions.length + ")";
      seTabBtn.classList.toggle("is-active", statsEntityTab === "sessions");
    }
    renderStatsEntitiesTable(data, rate);
  }

  function drawStatsSeriesChart(data) {
    const canvas = document.getElementById("stats-series-canvas");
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

    const padL = 46;
    const padR = 46;
    const padT = 14;
    const padB = 10;
    const plotW = Math.max(10, w - padL - padR);
    const plotH = Math.max(10, h - padT - padB);

    const styles = getComputedStyle(document.documentElement);
    const gridC = styles.getPropertyValue("--border").trim() || "#282e2a";
    const mutedC = styles.getPropertyValue("--muted").trim() || "#929c96";
    const cCached = "#00c8ff";
    const cUncached = "#ffbe28";
    const cUnknown = "#64748b";
    const cOut = "#00e178";
    const cPwr = "#c77dff";

    // Horizontal grid lines
    ctx.strokeStyle = gridC;
    ctx.lineWidth = 1;
    ctx.beginPath();
    for (let i = 0; i <= 3; i++) {
      const y = Math.round(padT + (plotH * i) / 3) + 0.5;
      ctx.moveTo(padL, y);
      ctx.lineTo(w - padR, y);
    }
    ctx.stroke();

    if (!series.length) {
      ctx.fillStyle = mutedC;
      ctx.font = "12px var(--mono), monospace";
      ctx.fillText("No data in selected window", padL + 8, padT + plotH / 2);
      statsChartState = null;
      return;
    }

    let maxTok = 1;
    let maxPwr = 0;
    for (const b of series) {
      const tot = numOr(b.cached_tokens, 0) + numOr(b.uncached_tokens, 0) + numOr(b.unknown_cache_tokens, 0) + numOr(b.completion_tokens, 0);
      if (tot > maxTok) maxTok = tot;
      const pv = isFiltered ? b.attributed_active_wh : b.avg_watts;
      if (pv != null && Number.isFinite(pv) && pv > maxPwr) maxPwr = pv;
    }

    // Left Y-axis labels (tokens)
    ctx.fillStyle = mutedC;
    ctx.font = "10.5px ui-monospace, Menlo, monospace";
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    ctx.fillText(fmtTokCompact(maxTok), padL - 6, padT + 2);
    ctx.fillText(fmtTokCompact(maxTok / 2), padL - 6, padT + plotH / 2);
    ctx.fillText("0", padL - 6, padT + plotH);

    // Right Y-axis labels (power)
    if (maxPwr > 0) {
      ctx.fillStyle = cPwr;
      ctx.textAlign = "left";
      const fmtP = (v) => isFiltered ? fmtEnergy(v) : (Math.round(v) + "W");
      ctx.fillText(fmtP(maxPwr), w - padR + 6, padT + 2);
      ctx.fillText(fmtP(maxPwr / 2), w - padR + 6, padT + plotH / 2);
    }

    const n = series.length;
    const step = plotW / n;
    const barW = Math.max(2, Math.min(24, step * 0.72));

    for (let i = 0; i < n; i++) {
      const b = series[i];
      const x = padL + i * step + (step - barW) / 2;
      const cached = numOr(b.cached_tokens, 0);
      const uncached = numOr(b.uncached_tokens, 0);
      const unk = numOr(b.unknown_cache_tokens, 0);
      const out = numOr(b.completion_tokens, 0);
      let yBottom = padT + plotH;

      const drawSeg = (val, color) => {
        if (val <= 0) return;
        const segH = Math.max(1, (val / maxTok) * plotH);
        const yTop = Math.max(padT, yBottom - segH);
        ctx.fillStyle = color;
        ctx.fillRect(x, yTop, barW, yBottom - yTop);
        yBottom = yTop;
      };
      drawSeg(cached, cCached);
      drawSeg(uncached, cUncached);
      drawSeg(unk, cUnknown);
      drawSeg(out, cOut);
    }

    // Power overlay line
    if (maxPwr > 0) {
      ctx.strokeStyle = cPwr;
      ctx.lineWidth = 1.8;
      ctx.beginPath();
      let started = false;
      for (let i = 0; i < n; i++) {
        const b = series[i];
        const pv = isFiltered ? b.attributed_active_wh : b.avg_watts;
        if (pv == null || !Number.isFinite(pv)) {
          started = false;
          continue;
        }
        const cx = padL + i * step + step / 2;
        const cy = padT + plotH - (pv / maxPwr) * plotH;
        if (!started) {
          ctx.moveTo(cx, cy);
          started = true;
        } else {
          ctx.lineTo(cx, cy);
        }
      }
      ctx.stroke();
    }

    // X-axis labels
    const axisEl = document.getElementById("stats-series-axis");
    if (axisEl) {
      const idxs = [0, Math.floor((n - 1) * 0.25), Math.floor((n - 1) * 0.5), Math.floor((n - 1) * 0.75), n - 1];
      const uniq = [...new Set(idxs.filter((i) => i >= 0 && i < n))];
      axisEl.replaceChildren(
        ...uniq.map((i) => el("span", { textContent: fmtBucketAxisLabel(series[i].ts, data.window || statsWindow) }))
      );
    }

    statsChartState = { padL, plotW, step, series, isFiltered, window: data.window || statsWindow };
  }

  function renderStatsModelsTable(data, rate) {
    const tbl = document.getElementById("stats-models-table");
    if (!tbl) return;
    const rows = Array.isArray(data.by_model) ? data.by_model : [];
    const thead = el("thead", null, [
      el("tr", null, [
        el("th", { textContent: "Model" }),
        el("th", { className: "num", textContent: "Reqs" }),
        el("th", { className: "num", textContent: "Input" }),
        el("th", { className: "num", textContent: "Uncached" }),
        el("th", { className: "num", textContent: "Cached" }),
        el("th", { className: "num", textContent: "Hit %" }),
        el("th", { className: "num", textContent: "Output" }),
        el("th", { className: "num", textContent: "Decode" }),
        el("th", { className: "num", textContent: "~Energy" }),
        el("th", { className: "num", textContent: "Est $" }),
      ]),
    ]);
    const bodyRows = [];
    if (!rows.length) {
      bodyRows.push(el("tr", null, [
        el("td", { colSpan: "10", className: "meta", textContent: "No requests in this window / filter." }),
      ]));
    } else {
      for (const r of rows) {
        const isMissing = r.model == null;
        const mdl = isMissing ? "(unrecorded)" : String(r.model);
        const selected = isMissing ? statsFilter.modelMissing : (!statsFilter.modelMissing && statsFilter.model === mdl);
        const wh = Number.isFinite(r.attributed_active_wh) ? r.attributed_active_wh : null;
        const usd = wh != null ? (wh / 1000) * rate : null;
        const tr = el("tr", {
          className: "is-clickable" + (selected ? " is-selected" : ""),
          title: selected ? "Click to clear model filter" : "Click to filter by " + mdl,
        }, [
          el("td", { className: "mono", textContent: mdl }),
          el("td", { className: "num mono", textContent: fmtInt(r.requests) }),
          el("td", { className: "num mono", textContent: fmtTokCompact(r.prompt_tokens) }),
          el("td", { className: "num mono", textContent: fmtTokCompact(r.uncached_tokens) }),
          el("td", { className: "num mono", textContent: fmtTokCompact(r.cached_tokens) }),
          el("td", { className: "num mono", textContent: fmtRatioPct(r.cache_hit_rate) }),
          el("td", { className: "num mono", textContent: fmtTokCompact(r.completion_tokens) }),
          el("td", { className: "num mono", textContent: r.decode_tps != null ? fmtRate(r.decode_tps, "t/s") : "—" }),
          el("td", { className: "num mono", textContent: wh != null ? "~" + fmtEnergy(wh) : "—" }),
          el("td", { className: "num mono", textContent: usd != null ? fmtUsd(usd) : "—" }),
        ]);
        tr.addEventListener("click", () => {
          if (selected) {
            statsFilter.model = "";
            statsFilter.modelMissing = false;
          } else if (isMissing) {
            statsFilter.model = "";
            statsFilter.modelMissing = true;
          } else {
            statsFilter.model = mdl;
            statsFilter.modelMissing = false;
          }
          pollStatsHistory(true);
        });
        bodyRows.push(tr);
      }
    }
    tbl.replaceChildren(thead, el("tbody", null, bodyRows));
  }

  function renderStatsEntitiesTable(data, rate) {
    const tbl = document.getElementById("stats-entities-table");
    if (!tbl) return;
    const now = data.now || (Date.now() / 1000);
    const q = (statsEntitySearch || "").trim().toLowerCase();

    const thead = el("thead", null, [
      el("tr", null, [
        el("th", { textContent: statsEntityTab === "swarms" ? "Swarm / Member" : "Session" }),
        el("th", { textContent: "Model" }),
        el("th", { className: "num", textContent: "Reqs" }),
        el("th", { className: "num", textContent: "Input (Uncached)" }),
        el("th", { className: "num", textContent: "Hit %" }),
        el("th", { className: "num", textContent: "Output" }),
        el("th", { className: "num", textContent: "Decode" }),
        el("th", { className: "num", textContent: "~Energy" }),
        el("th", { className: "num", textContent: "Est $" }),
        el("th", { className: "num", textContent: "Last" }),
      ]),
    ]);

    const bodyRows = [];
    if (statsEntityTab === "swarms") {
      const swarms = (Array.isArray(data.by_swarm) ? data.by_swarm : []).filter((sw) => {
        if (!q) return true;
        if (String(sw.swarm || "").toLowerCase().includes(q)) return true;
        return Array.isArray(sw.members) && sw.members.some((m) => String(m.member || "").toLowerCase().includes(q));
      });
      if (!swarms.length) {
        bodyRows.push(el("tr", null, [
          el("td", {
            colSpan: "10",
            className: "meta",
            textContent: q
              ? "No swarms match \"" + statsEntitySearch + "\"."
              : "No swarm-tagged traffic in this window yet (requests carrying X-Swarm-Room / X-Swarm-Member appear here).",
          }),
        ]));
      } else {
        for (const sw of swarms) {
          const swName = String(sw.swarm || "");
          const members = Array.isArray(sw.members) ? sw.members : [];
          const expanded = statsExpandedSwarms.has(swName) || (q !== "" && members.some((m) => String(m.member == null ? "(unnamed)" : m.member).toLowerCase().includes(q)));
          const selected = statsFilter.swarm === swName && !statsFilter.member && !statsFilter.memberMissing;
          const wh = Number.isFinite(sw.attributed_active_wh) ? sw.attributed_active_wh : null;
          const usd = wh != null ? (wh / 1000) * rate : null;

          const expBtn = el("button", {
            type: "button",
            className: "stats-expand-btn",
            textContent: members.length ? (expanded ? "▾" : "▸") : "·",
            title: expanded ? "Collapse members" : "Expand members",
          });
          expBtn.addEventListener("click", (ev) => {
            ev.stopPropagation();
            if (statsExpandedSwarms.has(swName)) statsExpandedSwarms.delete(swName);
            else statsExpandedSwarms.add(swName);
            if (lastStatsHistory) renderStatsEntitiesTable(lastStatsHistory, effectiveKwhRate(lastStatsHistory));
          });

          const tr = el("tr", {
            className: "is-clickable" + (selected ? " is-selected" : ""),
            title: selected ? "Click to clear swarm filter" : "Click to filter by swarm " + swName,
          }, [
            el("td", { className: "mono" }, [
              expBtn,
              el("span", { textContent: swName }),
              el("span", { className: "stats-tag is-swarm", textContent: fmtInt(sw.members_count || members.length) + " seats" }),
            ]),
            el("td", { className: "mono", textContent: Array.isArray(sw.models) && sw.models.length ? sw.models.join(", ") : "—" }),
            el("td", { className: "num mono", textContent: fmtInt(sw.requests) }),
            el("td", { className: "num mono", textContent: fmtTokCompact(sw.prompt_tokens) + " (" + fmtTokCompact(sw.uncached_tokens) + ")" }),
            el("td", { className: "num mono", textContent: fmtRatioPct(sw.cache_hit_rate) }),
            el("td", { className: "num mono", textContent: fmtTokCompact(sw.completion_tokens) }),
            el("td", { className: "num mono", textContent: sw.decode_tps != null ? fmtRate(sw.decode_tps, "t/s") : "—" }),
            el("td", { className: "num mono", textContent: wh != null ? "~" + fmtEnergy(wh) : "—" }),
            el("td", { className: "num mono", textContent: usd != null ? fmtUsd(usd) : "—" }),
            el("td", { className: "num mono", textContent: fmtRelTs(sw.last_ts, now) }),
          ]);
          tr.addEventListener("click", () => {
            if (statsFilter.swarm === swName && !statsFilter.member && !statsFilter.memberMissing) {
              statsFilter.swarm = "";
            } else {
              statsFilter.swarm = swName;
              statsFilter.member = "";
              statsFilter.memberMissing = false;
            }
            pollStatsHistory(true);
          });
          bodyRows.push(tr);

          if (expanded) {
            for (const m of members) {
              const mMissing = m.member == null;
              const mName = mMissing ? "(unnamed)" : String(m.member);
              const mSelected = statsFilter.swarm === swName && (mMissing ? statsFilter.memberMissing : (!statsFilter.memberMissing && statsFilter.member === mName));
              const mWh = Number.isFinite(m.attributed_active_wh) ? m.attributed_active_wh : null;
              const mUsd = mWh != null ? (mWh / 1000) * rate : null;
              const mTr = el("tr", {
                className: "is-clickable is-member-row" + (mSelected ? " is-selected" : ""),
                title: "Click to filter by " + swName + " / " + mName,
              }, [
                el("td", { className: "mono stats-member-indent", textContent: "↳ " + mName }),
                el("td", { className: "mono meta", textContent: fmtInt(m.sessions_count || 0) + " sess" }),
                el("td", { className: "num mono", textContent: fmtInt(m.requests) }),
                el("td", { className: "num mono", textContent: fmtTokCompact(m.prompt_tokens) + " (" + fmtTokCompact(m.uncached_tokens) + ")" }),
                el("td", { className: "num mono", textContent: fmtRatioPct(m.cache_hit_rate) }),
                el("td", { className: "num mono", textContent: fmtTokCompact(m.completion_tokens) }),
                el("td", { className: "num mono", textContent: m.decode_tps != null ? fmtRate(m.decode_tps, "t/s") : "—" }),
                el("td", { className: "num mono", textContent: mWh != null ? "~" + fmtEnergy(mWh) : "—" }),
                el("td", { className: "num mono", textContent: mUsd != null ? fmtUsd(mUsd) : "—" }),
                el("td", { className: "num mono", textContent: fmtRelTs(m.last_ts, now) }),
              ]);
              mTr.addEventListener("click", () => {
                if (mSelected) {
                  statsFilter.member = "";
                  statsFilter.memberMissing = false;
                } else {
                  statsFilter.swarm = swName;
                  statsFilter.member = mMissing ? "" : mName;
                  statsFilter.memberMissing = mMissing;
                }
                pollStatsHistory(true);
              });
              bodyRows.push(mTr);
            }
          }
        }
      }
    } else {
      const sessions = (Array.isArray(data.by_session) ? data.by_session : []).filter((s) => {
        if (!q) return true;
        const hay = [s.session_id, s.swarm, s.member, s.model, s.ua].filter(Boolean).join(" ").toLowerCase();
        return hay.includes(q);
      });
      if (!sessions.length) {
        bodyRows.push(el("tr", null, [
          el("td", { colSpan: "10", className: "meta", textContent: "No sessions in this window / filter." }),
        ]));
      } else {
        for (const s of sessions) {
          const sid = String(s.session_id || "");
          const shortId = sid.length > 18 ? sid.slice(0, 16) + "…" : sid;
          const selected = statsFilter.session === sid;
          const wh = Number.isFinite(s.attributed_active_wh) ? s.attributed_active_wh : null;
          const usd = wh != null ? (wh / 1000) * rate : null;
          const nameChildren = [el("span", { textContent: shortId, title: sid })];
          if (s.swarm) {
            nameChildren.push(el("span", {
              className: "stats-tag is-swarm",
              textContent: s.swarm + (s.member ? "/" + s.member : ""),
            }));
          } else if (s.ua) {
            nameChildren.push(el("span", { className: "stats-tag", textContent: String(s.ua) }));
          }
          const tr = el("tr", {
            className: "is-clickable" + (selected ? " is-selected" : ""),
            title: selected ? "Click to clear session filter" : "Click to filter by session " + sid,
          }, [
            el("td", { className: "mono" }, nameChildren),
            el("td", { className: "mono", textContent: String(s.model || "—") }),
            el("td", { className: "num mono", textContent: fmtInt(s.requests) }),
            el("td", { className: "num mono", textContent: fmtTokCompact(s.prompt_tokens) + " (" + fmtTokCompact(s.uncached_tokens) + ")" }),
            el("td", { className: "num mono", textContent: fmtRatioPct(s.cache_hit_rate) }),
            el("td", { className: "num mono", textContent: fmtTokCompact(s.completion_tokens) }),
            el("td", { className: "num mono", textContent: s.decode_tps != null ? fmtRate(s.decode_tps, "t/s") : "—" }),
            el("td", { className: "num mono", textContent: wh != null ? "~" + fmtEnergy(wh) : "—" }),
            el("td", { className: "num mono", textContent: usd != null ? fmtUsd(usd) : "—" }),
            el("td", { className: "num mono", textContent: fmtRelTs(s.last_ts, now) }),
          ]);
          tr.addEventListener("click", () => {
            statsFilter.session = statsFilter.session === sid ? "" : sid;
            pollStatsHistory(true);
          });
          bodyRows.push(tr);
        }
      }
    }

    tbl.replaceChildren(thead, el("tbody", null, bodyRows));
  }

  function redrawVisibleCanvases() {
    if (activeTab === "overview") {
      layoutOverviewGrid(false);
      if (lastStats) {
        const c = document.getElementById("overview-cluster-canvas");
        drawSeriesBars(c, (lastStats.total || {}).series_1h, measureGrowCanvasHeight(c, 140));
        renderClusterStrip(lastStats);
      }
      renderTelemetryStrip(false);
      renderOverviewNodes();
      renderGenSpeedChart();
      renderPromptSpeedChart();
    }
    if (activeTab === "backends" && lastBackends) {
      const backends = lastBackends.backends || {};
      const byKey = new Map();
      for (const c of document.querySelectorAll("canvas[data-backend-chart]")) {
        byKey.set(c.dataset.backendChart, c);
      }
      for (const name of Object.keys(backends)) {
        const s = (backends[name] || {}).series || {};
        const cSpeed = byKey.get(name + ":speed");
        const cQueue = byKey.get(name + ":queue");
        const cGpu = byKey.get(name + ":gpu");
        const cMem = byKey.get(name + ":mem");
        if (cSpeed && cQueue && cGpu && cMem) {
          drawBackendCharts(name, s, cSpeed, cQueue, cGpu, cMem);
        }
      }
    }
    if (activeTab === "stats" && lastStatsHistory) {
      drawStatsSeriesChart(lastStatsHistory);
    }
  }

  function switchTab(tab) {
    activeTab = tab;
    const lockBtn = document.getElementById("overview-rgl-lock");
    const resetBtn = document.getElementById("overview-rgl-reset");
    if (lockBtn) lockBtn.hidden = tab !== "overview";
    if (resetBtn) resetBtn.hidden = tab !== "overview";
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
    scheduleDraw("tab", () => {
      redrawVisibleCanvases();
      if (tab === "stats") {
        pollStatsHistory(true);
      }
      if (tab === "display" && lastDisplay) {
        const layouts = Array.isArray(lastDisplay.layouts) && lastDisplay.layouts.length ? lastDisplay.layouts : DEFAULT_LAYOUTS;
        renderDisplayGallery(layouts, lastDisplay.layout || "auto", lastDisplay.current || layouts[0]);
      }
    });
  }

  function initEvents() {
    for (const btn of document.querySelectorAll(".tab[data-tab]")) {
      btn.addEventListener("click", () => switchTab(btn.dataset.tab));
    }

    const themeBtn = document.getElementById("theme-toggle");
    if (themeBtn) themeBtn.addEventListener("click", cycleTheme);

    const refreshBtn = document.getElementById("refresh-btn");
    if (refreshBtn) refreshBtn.addEventListener("click", pollAll);

    const keyBtn = document.getElementById("key-btn");
    if (keyBtn) {
      keyBtn.addEventListener("click", () => {
        const drawer = document.getElementById("key-drawer");
        showKeyDrawer(drawer ? drawer.hidden : true);
      });
    }

    const reqPromptBtn = document.getElementById("req-key-prompt-btn");
    if (reqPromptBtn) reqPromptBtn.addEventListener("click", () => showKeyDrawer(true));

    const keyCancel = document.getElementById("key-cancel");
    if (keyCancel) keyCancel.addEventListener("click", () => showKeyDrawer(false));

    const keyClear = document.getElementById("key-clear");
    if (keyClear) {
      keyClear.addEventListener("click", () => {
        saveKey(null);
        showKeyDrawer(false);
        pollRequests();
        pollDisplay();
        if (activeTab === "stats") pollStatsHistory(true);
      });
    }

    const keyForm = document.getElementById("key-form");
    if (keyForm) {
      keyForm.addEventListener("submit", (ev) => {
        ev.preventDefault();
        const inp = document.getElementById("key-input");
        const val = inp ? inp.value.trim() : "";
        if (inp) inp.value = "";
        saveKey(val || null);
        showKeyDrawer(false);
        pollRequests();
        pollDisplay();
        if (activeTab === "stats") pollStatsHistory(true);
      });
    }

    const autoBtn = document.getElementById("display-auto-btn");
    if (autoBtn) autoBtn.addEventListener("click", () => selectLayout("auto"));

    const mirrorBtn = document.getElementById("display-mirror-btn");
    if (mirrorBtn) mirrorBtn.addEventListener("click", toggleMirror);

    const ovMirrorBtn = document.getElementById("overview-mirror-btn");
    if (ovMirrorBtn) ovMirrorBtn.addEventListener("click", toggleMirror);

    const ovModes = document.getElementById("overview-pixo-modes");
    if (ovModes) {
      ovModes.addEventListener("click", (ev) => {
        const btn = ev.target.closest(".pixo-glyph-btn[data-layout]");
        if (btn && btn.dataset.layout) selectLayout(btn.dataset.layout);
      });
    }

    const gallery = document.getElementById("display-gallery");
    if (gallery) {
      gallery.addEventListener("click", (ev) => {
        const tile = ev.target.closest(".gallery-tile[data-layout]");
        if (tile && tile.dataset.layout) {
          selectLayout(tile.dataset.layout);
        }
      });
    }

    const winGroup = document.getElementById("stats-window-group");
    if (winGroup) {
      winGroup.addEventListener("click", (ev) => {
        const btn = ev.target.closest(".stats-win-btn[data-window]");
        if (btn && btn.dataset.window) setStatsWindow(btn.dataset.window);
      });
    }
    const mdlSel = document.getElementById("stats-filter-model");
    if (mdlSel) {
      mdlSel.addEventListener("change", () => {
        const parsed = decodeModelOption(mdlSel.value);
        statsFilter.model = parsed.model;
        statsFilter.modelMissing = parsed.modelMissing;
        pollStatsHistory(true);
      });
    }
    const swSel = document.getElementById("stats-filter-swarm");
    if (swSel) {
      swSel.addEventListener("change", () => {
        statsFilter.swarm = swSel.value;
        statsFilter.member = "";
        statsFilter.memberMissing = false;
        pollStatsHistory(true);
      });
    }
    const seInp = document.getElementById("stats-filter-session");
    if (seInp) {
      seInp.addEventListener("focus", () => {
        if (statsFilter.session && seInp.value && seInp.value.includes(" · ")) {
          seInp.value = statsFilter.session;
          if (typeof seInp.select === "function") seInp.select();
        }
        statsSessionComboIdx = -1;
        renderSessionComboList(seInp.value);
      });
      seInp.addEventListener("input", () => {
        statsSessionComboIdx = 0;
        renderSessionComboList(seInp.value);
        if (!seInp.value.trim() && statsFilter.session) {
          statsFilter.session = "";
          const clr = document.getElementById("stats-session-clear");
          if (clr) clr.hidden = true;
          pollStatsHistory(true);
        }
      });
      seInp.addEventListener("keydown", (ev) => {
        const matches = filteredSessionOptions(seInp.value);
        if (ev.key === "ArrowDown") {
          ev.preventDefault();
          if (!statsSessionComboOpen) {
            statsSessionComboIdx = matches.length ? 0 : -1;
          } else if (matches.length) {
            statsSessionComboIdx = (statsSessionComboIdx + 1) % matches.length;
          }
          renderSessionComboList(seInp.value);
        } else if (ev.key === "ArrowUp") {
          ev.preventDefault();
          if (matches.length) {
            statsSessionComboIdx = statsSessionComboIdx <= 0 ? matches.length - 1 : statsSessionComboIdx - 1;
          }
          renderSessionComboList(seInp.value);
        } else if (ev.key === "Enter") {
          ev.preventDefault();
          if (statsSessionComboIdx >= 0 && statsSessionComboIdx < matches.length) {
            applySessionFilter(matches[statsSessionComboIdx].value);
          } else {
            applySessionFilter(seInp.value.trim());
          }
        } else if (ev.key === "Escape") {
          ev.preventDefault();
          closeSessionCombo(true);
          if (typeof seInp.blur === "function") seInp.blur();
        }
      });
      seInp.addEventListener("blur", () => {
        closeSessionCombo(true);
      });
    }
    const seClr = document.getElementById("stats-session-clear");
    if (seClr) {
      seClr.addEventListener("click", () => {
        applySessionFilter("");
      });
    }
    const clrBtn = document.getElementById("stats-filter-clear");
    if (clrBtn) clrBtn.addEventListener("click", clearStatsFilters);

    const rateInp = document.getElementById("stats-rate-input");
    if (rateInp) {
      rateInp.addEventListener("change", () => {
        const raw = rateInp.value.trim();
        if (raw === "") {
          statsCustomRate = null;
          safeSetStorage(STATS_RATE_SLOT, null);
        } else {
          const val = Number(raw);
          if (Number.isFinite(val) && val >= 0 && val <= 5) {
            statsCustomRate = val;
            safeSetStorage(STATS_RATE_SLOT, String(val));
          }
        }
        if (lastStatsHistory) renderStatsHistory(lastStatsHistory);
      });
    }

    for (const btn of document.querySelectorAll(".stats-subtab[data-entity-tab]")) {
      btn.addEventListener("click", () => {
        statsEntityTab = btn.dataset.entityTab;
        statsEntityTabPinned = true;
        if (lastStatsHistory) renderStatsHistory(lastStatsHistory);
      });
    }

    const searchInp = document.getElementById("stats-entity-search");
    if (searchInp) {
      searchInp.addEventListener("input", () => {
        statsEntitySearch = searchInp.value;
        if (lastStatsHistory) renderStatsEntitiesTable(lastStatsHistory, effectiveKwhRate(lastStatsHistory));
      });
    }

    const statsCanvas = document.getElementById("stats-series-canvas");
    const statsHover = document.getElementById("stats-chart-hover");
    if (statsCanvas && statsHover) {
      statsCanvas.addEventListener("mousemove", (ev) => {
        if (!statsChartState || !statsChartState.series.length) {
          statsHover.hidden = true;
          return;
        }
        const rect = statsCanvas.getBoundingClientRect();
        const x = ev.clientX - rect.left;
        const idx = Math.floor((x - statsChartState.padL) / statsChartState.step);
        if (idx < 0 || idx >= statsChartState.series.length) {
          statsHover.hidden = true;
          return;
        }
        const b = statsChartState.series[idx];
        const parts = [
          fmtBucketAxisLabel(b.ts, statsChartState.window),
          fmtInt(b.requests || 0) + " reqs",
          "cached " + fmtTokCompact(b.cached_tokens || 0),
          "uncached " + fmtTokCompact(b.uncached_tokens || 0),
          "out " + fmtTokCompact(b.completion_tokens || 0),
        ];
        if (statsChartState.isFiltered && b.attributed_active_wh != null) {
          parts.push("~" + fmtEnergy(b.attributed_active_wh));
        } else if (!statsChartState.isFiltered && b.avg_watts != null) {
          parts.push(Math.round(b.avg_watts) + "W");
        }
        statsHover.textContent = parts.join(" · ");
        statsHover.hidden = false;
      });
      statsCanvas.addEventListener("mouseleave", () => {
        statsHover.hidden = true;
      });
    }

    initOverviewRglInteractions();

    const reqWideBtn = document.getElementById("overview-req-wide-btn");
    if (reqWideBtn) {
      reqWideBtn.addEventListener("click", () => {
        toggleOverviewRequestsWide();
      });
    }

    const genModeWrap = document.getElementById("overview-gen-mode");
    if (genModeWrap) {
      genModeWrap.addEventListener("click", (ev) => {
        const btn = ev.target && typeof ev.target.closest === "function"
          ? ev.target.closest(".seg-btn[data-gen-mode]")
          : null;
        if (!btn) return;
        const nextMode = btn.dataset.genMode;
        if (nextMode === "aggregate" || nextMode === "node") {
          genSpeedMode = nextMode;
          renderGenSpeedChart();
        }
      });
    }

    const genCanvas = document.getElementById("overview-gen-canvas");
    const genHover = document.getElementById("overview-gen-hover");
    if (genCanvas && genHover) {
      genCanvas.addEventListener("mousemove", (ev) => {
        if (!genChartState || !genChartState.aggPts.length) {
          genHover.hidden = true;
          return;
        }
        const rect = genCanvas.getBoundingClientRect();
        const x = ev.clientX - rect.left;
        if (x < genChartState.padL || x > genChartState.padL + genChartState.plotW) {
          genHover.hidden = true;
          return;
        }
        const targetT = genChartState.plotStart + ((x - genChartState.padL) / genChartState.plotW) * genChartState.spanS;
        let best = null;
        let bestDist = Infinity;
        for (const p of genChartState.aggPts) {
          const d = Math.abs(p.t - targetT);
          if (d < bestDist) {
            bestDist = d;
            best = p;
          }
        }
        if (!best) {
          genHover.hidden = true;
          return;
        }
        const parts = [fmtClock(best.t), best.v.toFixed(1) + " tok/s"];
        if (genChartState.mode === "node" && best.byNode) {
          const nb = Object.entries(best.byNode)
            .sort((a, b) => a[0].localeCompare(b[0]))
            .map(([k, v]) => k + " " + v.toFixed(1));
          if (nb.length) parts.push(nb.join(" · "));
        }
        genHover.textContent = parts.join(" · ");
        genHover.hidden = false;
      });
      genCanvas.addEventListener("mouseleave", () => {
        genHover.hidden = true;
      });
    }

    const preCanvas = document.getElementById("overview-pre-canvas");
    const preHover = document.getElementById("overview-pre-hover");
    if (preCanvas && preHover) {
      preCanvas.addEventListener("mousemove", (ev) => {
        if (!promptChartState || !promptChartState.screenPts.length) {
          preHover.hidden = true;
          return;
        }
        const rect = preCanvas.getBoundingClientRect();
        const x = ev.clientX - rect.left;
        let bestIdx = -1;
        let bestDist = 18;
        for (let i = 0; i < promptChartState.screenPts.length; i += 1) {
          const d = Math.abs(promptChartState.screenPts[i].x - x);
          if (d < bestDist) {
            bestDist = d;
            bestIdx = i;
          }
        }
        if (bestIdx !== promptHoverIdx) {
          promptHoverIdx = bestIdx;
          renderPromptSpeedChart();
        }
        if (bestIdx < 0) {
          preHover.hidden = true;
          return;
        }
        const p = promptChartState.screenPts[bestIdx].pt;
        const parts = [
          fmtClock(p.t),
          p.node,
          p.model || null,
          fmtInt(Math.round(p.tps)) + " tok/s",
          p.uncached > 0 ? fmtTokCompact(p.uncached) + " new" : null,
          p.ttftMs != null ? fmtMs(p.ttftMs) + " TTFT" : null,
        ].filter(Boolean);
        preHover.textContent = parts.join(" · ");
        preHover.hidden = false;
      });
      preCanvas.addEventListener("mouseleave", () => {
        if (promptHoverIdx !== -1) {
          promptHoverIdx = -1;
          renderPromptSpeedChart();
        }
        preHover.hidden = true;
      });
    }

    window.addEventListener("resize", redrawVisibleCanvases);
  }

  function pollAll() {
    pollStats();
    pollBackends();
    pollRequests();
    pollDisplay();
    if (activeTab === "stats") {
      pollStatsHistory(false);
    }
  }

  function startPollTimer() {
    if (pollTimerId != null) return;
    pollTimerId = setInterval(onPollTick, POLL_MS);
  }

  function stopPollTimer() {
    if (pollTimerId != null) {
      clearInterval(pollTimerId);
      pollTimerId = null;
    }
  }

  function onPollTick() {
    if (document.hidden) return;
    if (telemetryDirty) {
      telemetryDirty = false;
      renderTelemetryStrip(true);
    }
    pollStats();
    pollBackends();
    pollRequests();
    pollDisplay();
    statsPollCounter += 1;
    if (activeTab === "stats" && statsPollCounter % 3 === 0) {
      pollStatsHistory(false);
    }
  }

  if (typeof document !== "undefined" && typeof document.addEventListener === "function") {
    document.addEventListener("visibilitychange", () => {
      if (document.hidden) {
        cancelScheduledDraws();
      } else {
        pollAll();
        scheduleDraw("tab", redrawVisibleCanvases);
      }
    });
  }
  if (typeof window !== "undefined" && typeof window.addEventListener === "function") {
    window.addEventListener("pagehide", () => {
      stopPollTimer();
      cancelScheduledDraws();
    });
    window.addEventListener("pageshow", () => {
      if (!document.hidden) {
        startPollTimer();
        pollAll();
      }
    });
  }

  applyTheme(memTheme);
  updateKeyButton();
  initEvents();

  const initialHash = (window.location.hash || "").replace(/^#/, "");
  if (["overview", "backends", "requests", "stats", "display"].includes(initialHash)) {
    switchTab(initialHash);
  } else {
    switchTab("overview");
  }

  pollAll();
  startPollTimer();
})();
