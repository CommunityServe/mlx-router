(function () {
  "use strict";

  const ROUTES = {
    stats: "/stats.json",
    backends: "/backends.json",
    requests: "/requests.json?limit=200",
    displayState: "/display/state.json",
    displayFrame: "/display/frame.png",
    displaySelect: "/display/select",
    displayMirror: "/display/mirror",
  };

  const POLL_MS = 3000;
  const FETCH_TIMEOUT_MS = 8000;
  const KEY_SLOT = "mlx-router-key";
  const THEME_SLOT = "mlx-router-theme";
  const DEFAULT_LAYOUTS = ["rows", "cols", "quad", "spark", "focus"];

  let memKey = null;
  let memTheme = "auto";
  let activeTab = "overview";
  let lastStats = null;
  let lastBackends = null;
  let lastDisplay = null;
  let frameTick = 0;

  const openTails = new Map();
  const sourceErrors = new Map();
  const busy = {
    stats: false,
    backends: false,
    requests: false,
    display: false,
  };

  function safeGetStorage(slot) {
    try {
      return window.sessionStorage.getItem(slot);
    } catch (e) {
      return null;
    }
  }

  function safeSetStorage(slot, value) {
    try {
      if (value == null || value === "") {
        window.sessionStorage.removeItem(slot);
      } else {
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
    if (!btn) return;
    btn.textContent = loadKey() ? "API Key (set)" : "API Key";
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
    const btn = document.getElementById("theme-toggle");
    if (btn) {
      const label = mode === "light" ? "Light" : mode === "dark" ? "Dark" : "Auto";
      btn.textContent = "Theme: " + label;
    }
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

  function setBanner(source, message, level) {
    if (!message) {
      sourceErrors.delete(source);
    } else {
      sourceErrors.set(source, { message, level: level || "error" });
    }
    renderBanners();
  }

  function renderBanners() {
    const wrap = document.getElementById("banners");
    if (!wrap) return;
    const nodes = [];
    for (const [src, info] of sourceErrors.entries()) {
      const cls = info.level === "warn" ? "banner warn" : "banner";
      nodes.push(
        el("div", { className: cls }, [
          el("span", { textContent: src + ": " + info.message }),
        ])
      );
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

  function fmtPair(p) {
    if (!p || (p.p50 == null && p.p90 == null)) return "—";
    return fmtMs(p.p50) + " / " + fmtMs(p.p90);
  }

  function fmtErrRate(w) {
    if (!w || !w.requests) return "0.0%";
    return ((w.error_rate || 0) * 100).toFixed(1) + "%";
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

  function fmtTok(prompt, cached, completion) {
    if (prompt == null && completion == null) return "—";
    const p = prompt == null ? "?" : String(prompt);
    const c = cached ? " (" + cached + " cached)" : "";
    const g = completion == null ? "?" : String(completion);
    return p + c + " → " + g;
  }

  function cssVar(name, fallback) {
    const val = getComputedStyle(document.documentElement).getPropertyValue(name).trim();
    return val || fallback;
  }

  function setupCanvas(canvas, cssHeight) {
    if (!canvas) return null;
    const width = canvas.clientWidth || 320;
    const height = cssHeight || canvas.clientHeight || 96;
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    canvas.width = Math.max(1, Math.floor(width * dpr));
    canvas.height = Math.max(1, Math.floor(height * dpr));
    const ctx = canvas.getContext("2d");
    if (!ctx) return null;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    return { ctx, width, height };
  }

  function drawSeriesBars(canvas, series, heightPx) {
    const view = setupCanvas(canvas, heightPx);
    if (!view) return;
    const { ctx, width, height } = view;
    ctx.clearRect(0, 0, width, height);

    const reqs = (series && Array.isArray(series.requests) && series.requests.length) ? series.requests : new Array(60).fill(0);
    const errs = (series && Array.isArray(series.errors) && series.errors.length) ? series.errors : new Array(60).fill(0);
    const count = Math.max(reqs.length, errs.length, 1);
    const peak = Math.max(1, ...reqs.map((v) => v || 0), ...errs.map((v) => v || 0));

    const padX = 6;
    const padY = 8;
    const plotW = Math.max(10, width - padX * 2);
    const plotH = Math.max(10, height - padY * 2);
    const slotW = plotW / count;
    const barW = Math.max(1.5, slotW - 1.5);

    ctx.strokeStyle = cssVar("--border", "#30363d");
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(padX, padY + plotH + 0.5);
    ctx.lineTo(padX + plotW, padY + plotH + 0.5);
    ctx.stroke();

    const barColor = cssVar("--accent", "#2563eb");
    const errColor = cssVar("--err", "#dc2626");

    for (let i = 0; i < count; i += 1) {
      const r = reqs[i] || 0;
      const e = errs[i] || 0;
      const x = padX + i * slotW + 0.5;
      if (r > 0) {
        const rh = Math.max(2, (r / peak) * plotH);
        ctx.fillStyle = barColor;
        ctx.fillRect(x, padY + plotH - rh, barW, rh);
      }
      if (e > 0) {
        const eh = Math.max(2, (e / peak) * plotH);
        ctx.fillStyle = errColor;
        ctx.fillRect(x, padY + plotH - eh, barW, eh);
      }
    }
  }

  function drawLineChart(canvas, seriesList, options) {
    const view = setupCanvas(canvas, (options && options.height) || 88);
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

    const border = cssVar("--border", "#30363d");
    const muted = cssVar("--muted", "#8b949e");
    ctx.strokeStyle = border;
    ctx.lineWidth = 1;
    ctx.fillStyle = muted;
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
      ctx.lineJoin = "round";
      ctx.lineCap = "round";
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

  function makeTile(label, value, sub) {
    return el("div", { className: "tile" }, [
      el("div", { className: "tile-label", textContent: label }),
      el("div", { className: "tile-val", textContent: value }),
      el("div", { className: "tile-sub", textContent: sub || "" }),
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

  function kvRow(label, value) {
    return el("div", { className: "cluster-kv" }, [
      el("span", { className: "cluster-kv-k", textContent: label }),
      el("span", { className: "cluster-kv-v", textContent: value }),
    ]);
  }

  function clusterBadgeCls(val) {
    const s = String(val || "").toLowerCase();
    if (s === "tp4") return "st-tp4";
    if (s === "rdma" || s === "serving" || s === "ok" || s === "active") return "st-ok";
    if (s === "failed" || s === "stalled" || s === "down" || s === "err" || s === "error") return "st-err";
    return "st-warn";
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

  function renderClusterStrip(d) {
    const card = document.getElementById("overview-cluster-card");
    if (!card) return;
    const cl = d && typeof d.cluster === "object" ? d.cluster : null;
    if (!cl || !cl.enabled) {
      card.hidden = true;
      return;
    }
    card.hidden = false;

    const sw = (cl.switcher && typeof cl.switcher === "object") ? cl.switcher : ((cl.switch && typeof cl.switch === "object") ? cl.switch : {});
    const adm = (cl.admission && typeof cl.admission === "object") ? cl.admission : null;
    const pf = (cl.peer_fetch && typeof cl.peer_fetch === "object") ? cl.peer_fetch : {};
    const mv = (cl.mover && typeof cl.mover === "object") ? cl.mover : {};
    const wd = (cl.watchdog && typeof cl.watchdog === "object") ? cl.watchdog : {};
    const lay = (cl.layout && typeof cl.layout === "object") ? cl.layout : ((d.layout && typeof d.layout === "object") ? d.layout : {});

    const modeRaw = String(cl.mode || sw.mode || "tp1").toLowerCase();
    const modeLabel = modeRaw.toUpperCase();
    const nVal = cl.N != null ? cl.N : (sw.N != null ? sw.N : (cl.n != null ? cl.n : sw.n));
    const swState = String(cl.state || sw.state || "idle");
    const leader = cl.leader != null ? cl.leader : sw.leader;
    const upBlocker = cl.up_blocker != null ? cl.up_blocker : sw.up_blocker;
    const switchesUp = numOr(sw.switches_up != null ? sw.switches_up : cl.switches_up, 0);
    const switchesDown = numOr(sw.switches_down != null ? sw.switches_down : cl.switches_down, 0);
    const aborts = numOr(sw.aborts != null ? sw.aborts : cl.aborts, 0);
    const transport = String(pf.transport || cl.transport || "auto");

    const metaEl = document.getElementById("overview-cluster-meta");
    if (metaEl) {
      const parts = ["N=" + (nVal != null ? nVal : 0)];
      if (leader) parts.push("leader " + String(leader));
      if (sw.on != null) parts.push("switch " + (sw.on ? "on" : "off"));
      metaEl.textContent = parts.join(" · ");
    }

    const badgesEl = document.getElementById("overview-cluster-badges");
    if (badgesEl) {
      badgesEl.replaceChildren(
        el("span", { className: "badge " + clusterBadgeCls(modeRaw), textContent: modeLabel }),
        el("span", { className: "badge " + clusterBadgeCls(swState), textContent: swState }),
        el("span", { className: "badge " + clusterBadgeCls(transport), textContent: transport })
      );
    }

    // Pane 1: TP Mode & Switcher
    const admHolding = adm ? (adm.holding === true || adm.holding === "yes" || adm.holding === "true") : false;
    const admText = adm
      ? ("holding " + (admHolding ? (adm.down_draining ? "yes (draining)" : "yes") : "no") +
        " · " + numOr(adm.waiters, 0) + " waiters · " + numOr(adm.recovery_waiters, 0) + " recovery")
      : "—";
    const swRows = [
      kvRow("Mode / N", modeLabel + " (N=" + (nVal != null ? nVal : 0) + ")"),
      kvRow("State", swState),
      kvRow("Leader", leader ? String(leader) : "—"),
      kvRow("Switches", "up " + switchesUp + " · down " + switchesDown + " · abort " + aborts),
      kvRow("Admission Queue", admText),
    ];
    const swChildren = [
      el("div", { className: "cluster-pane-head" }, [
        el("span", { className: "cluster-pane-title", textContent: "TP Mode & Switcher" }),
        el("span", { className: "badge " + clusterBadgeCls(modeRaw), textContent: modeLabel }),
      ]),
      el("div", { className: "cluster-kv-list" }, swRows),
    ];
    if (upBlocker) {
      swChildren.push(el("div", { className: "cluster-blocker", textContent: "up_blocker: " + String(upBlocker) }));
    }
    const swPane = el("div", { className: "cluster-pane" }, swChildren);

    // Pane 2: KV-Cache Transfers (TB5 RDMA / Relay)
    const rdmaLinksRaw = pf.rdma_links != null ? pf.rdma_links : cl.rdma_links;
    const rdmaLinks = Array.isArray(rdmaLinksRaw) ? rdmaLinksRaw.length : (rdmaLinksRaw != null ? numOr(rdmaLinksRaw, null) : null);
    const rdmaCount = numOr(pf.rdma, 0);
    const relayCount = numOr(pf.relay, 0);
    const completedPf = numOr(pf.imported != null ? pf.imported : (pf.completed != null ? pf.completed : pf.total), rdmaCount + relayCount);
    const fallbackPf = numOr(pf.fallback, 0);
    const bytesPf = numOr(pf.bytes_total != null ? pf.bytes_total : pf.bytes, 0);
    const activePf = numOr(pf.active != null ? pf.active : (pf.inflight != null ? pf.inflight : pf.in_flight), 0);
    const failedPf = numOr(pf.failed != null ? pf.failed : pf.failures, 0);
    const refusedPf = pf.refused != null ? numOr(pf.refused, 0) : (pf.refusals != null ? numOr(pf.refusals, 0) : null);

    const lastTx = (pf.last && typeof pf.last === "object") ? pf.last
      : (pf.last_transfer && typeof pf.last_transfer === "object") ? pf.last_transfer
      : (Array.isArray(pf.recent) && pf.recent.length && typeof pf.recent[0] === "object" ? pf.recent[0] : null);

    let lastRateStr = fmtThroughput(
      pf.gb_per_s != null ? pf.gb_per_s : (lastTx && lastTx.gb_per_s),
      pf.mb_per_s != null ? pf.mb_per_s : (lastTx && lastTx.mb_per_s),
      pf.bytes_per_s != null ? pf.bytes_per_s : (pf.throughput_bps != null ? pf.throughput_bps : (lastTx && lastTx.bytes_per_s))
    );
    if (lastRateStr === "—" && lastTx && lastTx.bytes > 0) {
      const ms = numOr(lastTx.total_ms != null ? lastTx.total_ms : (lastTx.stage_ms && lastTx.stage_ms.total), 0);
      if (ms > 0) {
        lastRateStr = fmtThroughput(null, null, (Number(lastTx.bytes) * 1000) / ms);
      }
    }

    const pfChildren = [
      el("div", { className: "cluster-pane-head" }, [
        el("span", { className: "cluster-pane-title", textContent: "KV-Cache Transfers (TB5)" }),
        el("span", { className: "badge " + clusterBadgeCls(transport), textContent: transport }),
      ]),
      el("div", { className: "cluster-kv-list" }, [
        kvRow("Transport / Links", transport + (rdmaLinks != null ? " · " + rdmaLinks + " RDMA links" : "")),
        kvRow("Completed", completedPf + " (rdma " + rdmaCount + " · relay " + relayCount + (fallbackPf ? " · fb " + fallbackPf : "") + ")"),
        kvRow("Volume / Rate", fmtBytes(bytesPf) + " · " + lastRateStr),
        kvRow("In-flight / Fail", activePf + " active · " + failedPf + " fail" + (refusedPf != null ? " · " + refusedPf + " refused" : "")),
      ]),
    ];
    if (lastTx) {
      const route = (lastTx.src || "?") + "→" + (lastTx.dst || "?");
      const txParts = ["last: " + route];
      if (lastTx.transport) txParts.push(String(lastTx.transport));
      if (lastTx.bytes != null) txParts.push(fmtBytes(numOr(lastTx.bytes, 0)));
      const txRate = fmtThroughput(lastTx.gb_per_s, lastTx.mb_per_s, lastTx.bytes_per_s);
      if (txRate !== "—") txParts.push(txRate);
      if (lastTx.stage_ms != null && typeof lastTx.stage_ms === "object") {
        const totalMs = lastTx.stage_ms.total != null ? lastTx.stage_ms.total : lastTx.total_ms;
        const stageBits = [];
        if (lastTx.stage_ms.offer != null && Number.isFinite(Number(lastTx.stage_ms.offer))) {
          stageBits.push("off " + fmtMs(Number(lastTx.stage_ms.offer)));
        }
        if (lastTx.stage_ms.transfer != null && Number.isFinite(Number(lastTx.stage_ms.transfer))) {
          stageBits.push("xfer " + fmtMs(Number(lastTx.stage_ms.transfer)));
        }
        if (lastTx.stage_ms.attach != null && Number.isFinite(Number(lastTx.stage_ms.attach))) {
          stageBits.push("att " + fmtMs(Number(lastTx.stage_ms.attach)));
        }
        if (totalMs != null && Number.isFinite(Number(totalMs))) {
          txParts.push(fmtMs(Number(totalMs)) + (stageBits.length ? " (" + stageBits.join("/") + ")" : ""));
        } else if (stageBits.length) {
          txParts.push(stageBits.join("/"));
        }
      } else if (lastTx.stage_ms != null && Number.isFinite(Number(lastTx.stage_ms))) {
        txParts.push(fmtMs(Number(lastTx.stage_ms)));
      } else if (lastTx.total_ms != null && Number.isFinite(Number(lastTx.total_ms))) {
        txParts.push(fmtMs(Number(lastTx.total_ms)));
      }
      if (lastTx.outcome) txParts.push(String(lastTx.outcome));
      pfChildren.push(el("div", { className: "cluster-detail", textContent: txParts.join(" · ") }));
    } else if (pf.failed_by_stage && typeof pf.failed_by_stage === "object") {
      const stageEntries = Object.entries(pf.failed_by_stage).filter(([, v]) => numOr(v, 0) > 0);
      if (stageEntries.length) {
        pfChildren.push(el("div", {
          className: "cluster-detail",
          textContent: "failed stages: " + stageEntries.map(([k, v]) => k + "=" + v).join(", "),
        }));
      }
    }
    const pfPane = el("div", { className: "cluster-pane" }, pfChildren);

    // Pane 3: Mover & Watchdog
    const mvActive = numOr(mv.active != null ? mv.active : mv.queued, 0);
    const mvCompleted = numOr(mv.moved != null ? mv.moved : mv.completed, 0);
    const mvParked = numOr(mv.parked, 0);
    const mvEvac = numOr(mv.evacuations, 0);
    const mvFail = sumObjCounts(mv.failed) + numOr(mv.dropped, 0);
    const wdStalled = numOr(wd.stalled != null ? wd.stalled : (wd.stalls != null ? wd.stalls : wd.stall_count), 0);
    const wdRestarted = numOr(
      wd.restarted != null ? wd.restarted
        : (wd.restarts != null ? wd.restarts
          : (wd.restarts_ordered != null ? wd.restarts_ordered : sw.restarts_ordered)),
      0
    );
    const layBoxes = collectLayoutBoxes(lay);
    const borrowedStr = layBoxes.borrowed.length ? layBoxes.borrowed.join(", ") : "none";
    const drainingStr = layBoxes.draining.length ? layBoxes.draining.join(", ") : "none";
    const wdStatus = wdStalled > 0 ? "stalled" : (mv.enabled === false && wd.enabled === false ? "disabled" : "ok");

    const mvPane = el("div", { className: "cluster-pane" }, [
      el("div", { className: "cluster-pane-head" }, [
        el("span", { className: "cluster-pane-title", textContent: "Mover & Watchdog" }),
        el("span", { className: "badge " + clusterBadgeCls(wdStatus), textContent: wdStatus }),
      ]),
      el("div", { className: "cluster-kv-list" }, [
        kvRow("Mover (act / done)", mvActive + " active · " + mvCompleted + " moved" + (mvParked ? " · " + mvParked + " parked" : "")),
        kvRow("Evac / Failures", mvEvac + " evac · " + mvFail + " fail"),
        kvRow("Watchdog", wdStalled + " stalled · " + wdRestarted + " restarted"),
        kvRow("Borrowed / Draining", borrowedStr + " / " + drainingStr),
      ]),
    ]);

    const bodyEl = document.getElementById("overview-cluster-body");
    if (bodyEl) {
      bodyEl.replaceChildren(swPane, pfPane, mvPane);
    }

    const footEl = document.getElementById("overview-cluster-foot");
    if (footEl) {
      const boxes = (sw.boxes && typeof sw.boxes === "object") ? sw.boxes : ((cl.boxes && typeof cl.boxes === "object") ? cl.boxes : null);
      const boxEntries = boxes ? Object.entries(boxes).sort((a, b) => a[0].localeCompare(b[0])) : [];
      if (boxEntries.length) {
        const boxSummaries = boxEntries.map(([name, info]) => {
          const b = info && typeof info === "object" ? info : {};
          const m = b.mode || "?";
          const s = b.state || (b.poll_ok === false ? "unreachable" : "?");
          return name + ": " + m + "/" + s;
        });
        footEl.replaceChildren(
          el("span", { textContent: "Boxes: " + boxSummaries.join(" · ") }),
          el("span", { textContent: "Borrowed: " + borrowedStr + " · Draining: " + drainingStr })
        );
        footEl.hidden = false;
      } else {
        footEl.replaceChildren();
        footEl.hidden = true;
      }
    }
  }

  function renderOverview(d) {
    lastStats = d;
    const title = d.title || "mlx-router";
    document.title = title;
    const h1 = document.getElementById("router-title");
    if (h1) h1.textContent = title;
    const meta = document.getElementById("header-meta");
    if (meta) {
      meta.textContent = "Uptime " + fmtDur(d.uptime_s) + " · Updated " + new Date().toLocaleTimeString();
    }

    const t = d.total || {};
    const wins = t.windows || {};
    const w1 = wins["1m"] || {};
    const w5 = wins["5m"] || {};
    const w1h = wins["1h"] || {};

    const kpis = document.getElementById("overview-kpis");
    if (kpis) {
      kpis.replaceChildren(
        makeTile("Inflight", String(t.inflight != null ? t.inflight : 0), "routed " + (t.routed || 0)),
        makeTile("Req (1m / 5m / 1h)", String(w1.requests || 0), "5m " + (w5.requests || 0) + " · 1h " + (w1h.requests || 0)),
        makeTile("Error Rate (1m)", fmtErrRate(w1), (w1.errors || 0) + " err · 1h " + fmtErrRate(w1h)),
        makeTile("TTFB p50 / p90 (1m)", fmtPair(w1.ttfb_ms), "5m " + fmtPair(w5.ttfb_ms)),
        makeTile("Sessions / Keys", String(d.sessions || 0), (d.keys || 0) + " sticky keys"),
        makeTile("Traffic Out / In", fmtBytes(t.bytes_out || 0), "in " + fmtBytes(t.bytes_in || 0))
      );
    }

    renderClusterStrip(d);

    const winTbl = document.getElementById("overview-windows-table");
    if (winTbl) {
      const winRows = ["1m", "5m", "1h"].map((label) => {
        const w = wins[label] || {};
        return el("tr", null, [
          el("td", { textContent: label }),
          el("td", { textContent: String(w.requests || 0) }),
          el("td", { textContent: String(w.errors || 0) }),
          el("td", { textContent: fmtErrRate(w) }),
          el("td", { textContent: fmtMs(w.ttfb_ms && w.ttfb_ms.p50) }),
          el("td", { textContent: fmtMs(w.ttfb_ms && w.ttfb_ms.p90) }),
          el("td", { textContent: fmtMs(w.ttfb_ms && w.ttfb_ms.p99) }),
          el("td", { textContent: fmtMs(w.duration_ms && w.duration_ms.p50) }),
          el("td", { textContent: fmtMs(w.duration_ms && w.duration_ms.p90) }),
          el("td", { textContent: fmtBytes(w.bytes_in || 0) }),
          el("td", { textContent: fmtBytes(w.bytes_out || 0) }),
        ]);
      });
      buildTable(
        winTbl,
        ["Window", "Requests", "Errors", "Error Rate", "TTFB p50", "TTFB p90", "TTFB p99", "Dur p50", "Dur p90", "Bytes In", "Bytes Out"],
        winRows,
        "No window metrics"
      );
    }

    const series = t.series_1h || {};
    const reqSum = (series.requests || []).reduce((a, b) => a + (b || 0), 0);
    const errSum = (series.errors || []).reduce((a, b) => a + (b || 0), 0);
    const peak = Math.max(0, ...(series.requests || [0]));
    const sMeta = document.getElementById("overview-series-meta");
    if (sMeta) {
      sMeta.textContent = "1h total: " + reqSum + " req · " + errSum + " err · peak " + peak + " req per min";
    }
    if (activeTab === "overview") {
      drawSeriesBars(document.getElementById("overview-cluster-canvas"), series, 110);
    }

    const groupsWrap = document.getElementById("overview-groups");
    if (groupsWrap) {
      const names = Object.keys(d.groups || {}).sort();
      const cards = [];
      for (const name of names) {
        const g = d.groups[name] || {};
        const gw = g.windows || {};
        const gw1 = gw["1m"] || {};
        const gw5 = gw["5m"] || {};
        const gw60 = gw["1h"] || {};
        const st = g.state || (g.down ? "down" : "serving");
        const stCls = st === "serving" ? "st-serving" : st === "down" ? "st-down" : "st-warn";

        const canvas = el("canvas", { className: "spark-canvas", height: "64" });
        canvas.dataset.groupSeries = name;

        const card = el("section", { className: "card" }, [
          el("div", { className: "card-head" }, [
            el("div", null, [
              el("div", { className: "card-title", textContent: name + (g.box ? " · " + g.box : "") }),
              el("div", { className: "card-sub mono", textContent: g.at || "—" }),
              g.last_error ? el("div", { className: "card-sub mono st-err", textContent: g.last_error }) : null,
            ]),
            el("span", { className: "badge " + stCls, textContent: st }),
          ]),
          el("div", { className: "group-metrics" }, [
            makeCell("Inflight / Routed", (g.inflight || 0) + " / " + (g.routed || 0), "sessions " + (g.sessions || 0)),
            makeCell("Req (1m / 5m / 1h)", String(gw1.requests || 0), "5m " + (gw5.requests || 0) + " · 1h " + (gw60.requests || 0)),
            makeCell("Errors (1m)", fmtErrRate(gw1), (gw1.errors || 0) + " err · 1h " + (gw60.errors || 0)),
            makeCell("TTFB p50 / p90", fmtPair(gw1.ttfb_ms), "dur " + fmtPair(gw1.duration_ms)),
          ]),
          canvas,
          el("div", { className: "card-foot" }, [
            el("span", {
              textContent:
                "2xx " + (g.s2xx || 0) +
                " · 4xx " + (g.s4xx || 0) +
                " · 5xx " + (g.s5xx || 0) +
                " · fail " + (g.failed || 0) +
                " · cut " + (g.cut || 0) +
                " · refused " + (g.refused || 0),
            }),
            el("span", {
              textContent: "in " + fmtBytes(g.bytes_in || 0) + " · out " + fmtBytes(g.bytes_out || 0),
            }),
          ]),
        ]);
        cards.push(card);
        if (activeTab === "overview") {
          requestAnimationFrame(() => drawSeriesBars(canvas, g.series_1h, 64));
        }
      }
      if (!cards.length) {
        cards.push(el("section", { className: "card" }, el("div", { className: "empty-state meta", textContent: "No backend groups configured" })));
      }
      groupsWrap.replaceChildren(...cards);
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
      const card = el("section", { className: "card" }, [
        el("div", { className: "card-head" }, [
          el("div", null, [
            el("div", { className: "card-title", textContent: name + (b.box ? " · " + b.box : "") }),
            el("div", { className: "card-sub mono", textContent: (b.at || "—") + " · fetched " + ageText + (b.note ? " · " + b.note : "") }),
          ]),
          el("span", { className: "badge " + (ok ? "st-ok" : "st-err"), textContent: ok ? "OK" : "DOWN" }),
        ]),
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
      ]);
      cards.push(card);

      if (activeTab === "backends") {
        requestAnimationFrame(() => drawBackendCharts(name, series, cSpeed, cQueue, cGpu, cMem));
      }

      for (const sess of b.sessions || []) {
        sessionRows.push(
          el("tr", null, [
            el("td", { textContent: name }),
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
        cards.push(el("section", { className: "card" }, el("div", { className: "empty-state meta", textContent: "No backends reported" })));
      }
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
        ["Backend", "Phase", "Context Tokens", "Cached Tokens", "Generated Tokens", "Client"],
        sessionRows,
        "No active sessions"
      );
    }
  }

  function drawBackendCharts(name, series, cSpeed, cQueue, cGpu, cMem) {
    const s = series || {};
    drawLineChart(
      cSpeed,
      [
        { data: s.decode_tps || [], color: cssVar("--accent", "#2563eb") },
        { data: s.prefill_tps || [], color: cssVar("--accent-3", "#d97706") },
      ],
      { min: 0, defaultMax: 10, height: 88 }
    );
    drawLineChart(
      cQueue,
      [
        { data: s.running || [], color: cssVar("--ok", "#15803d") },
        { data: s.waiting || [], color: cssVar("--err", "#dc2626") },
      ],
      { min: 0, defaultMax: 2, height: 88 }
    );
    drawLineChart(
      cGpu,
      [{ data: s.gpu_pct || [], color: cssVar("--accent-4", "#7c3aed") }],
      { min: 0, max: 100, height: 88 }
    );
    drawLineChart(
      cMem,
      [{ data: s.memory_gb || [], color: cssVar("--accent-2", "#0891b2") }],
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
        rows.push(
          el("tr", { className: "live" }, [
            el("td", { textContent: fmtTime(r.ts_start) }),
            el("td", { textContent: r.group || "routing" }),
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
        rows.push(
          el("tr", { className: bad ? "bad" : "" }, [
            el("td", { textContent: fmtTime(r.ts_start) }),
            el("td", { textContent: r.group || "—" }),
            el("td", { textContent: (r.method || "POST") + " " + (r.path || "") }),
            el("td", { className: "st", textContent: r.status == null ? "none" : String(r.status) }),
            el("td", { textContent: fmtTok(r.prompt_tokens, r.cached_tokens, r.completion_tokens) }),
            el("td", { textContent: fmtMs(r.ttfb_ms) }),
            el("td", { textContent: fmtMs(r.dur_ms) }),
            el("td", { className: "sans", textContent: [r.client, r.ua].filter(Boolean).join(" ") || "—" }),
            el("td", { textContent: r.key || "—" }),
            el("td", { className: "sans", textContent: routerNotes(r) }),
            buildTailCell(r.prompt_tail, rowId(r)),
          ])
        );
      }
      buildTable(
        routerTbl,
        ["Started", "Group", "Request", "Status", "Tokens in → out", "TTFB", "Duration", "Client", "Session", "Notes", "Prompt tail"],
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
            return el("tr", { className: bad ? "bad" : "" }, [
              el("td", { textContent: fmtTime(r.ts_end) }),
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
            ["Ended", "Request", "Outcome", "Tokens in → out", "TTFT", "Duration", "Client", "Peer", "Prompt tail"],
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
  }

  function renderDisplayGallery(layouts, pinned, current) {
    const gallery = document.getElementById("display-gallery");
    if (!gallery) return;

    const existingKey = gallery.dataset.layouts || "";
    const nextKey = layouts.join(",");
    frameTick += 1;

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
    } else if (activeTab === "display") {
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
  }

  async function fetchJson(url, options) {
    const ctl = new AbortController();
    const timer = setTimeout(() => ctl.abort(), FETCH_TIMEOUT_MS);
    try {
      const opts = Object.assign({ cache: "no-store", signal: ctl.signal }, options || {});
      const res = await fetch(url, opts);
      return res;
    } finally {
      clearTimeout(timer);
    }
  }

  async function pollStats() {
    if (busy.stats) return;
    busy.stats = true;
    try {
      const res = await fetchJson(ROUTES.stats);
      if (!res.ok) throw new Error("HTTP " + res.status);
      const data = await res.json();
      setBanner("stats", null);
      renderOverview(data);
    } catch (err) {
      setBanner("stats", "Failed to poll /stats.json (" + err.message + ")");
    } finally {
      busy.stats = false;
    }
  }

  async function pollBackends() {
    if (busy.backends) return;
    busy.backends = true;
    try {
      const res = await fetchJson(ROUTES.backends);
      if (!res.ok) throw new Error("HTTP " + res.status);
      const data = await res.json();
      setBanner("backends", null);
      renderBackends(data);
    } catch (err) {
      setBanner("backends", "Failed to poll /backends.json (" + err.message + ")");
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
        if (usedKey && loadKey() === usedKey) saveKey(null);
        const msg = usedKey ? "Invalid router API key (401)" : "Router API key required to view request feed (401)";
        if (notice) {
          notice.textContent = msg;
          notice.hidden = false;
        }
        if (promptBtn) promptBtn.hidden = false;
        if (meta) meta.textContent = msg;
        setBanner("requests", msg, "warn");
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
      if (!res.ok) throw new Error("HTTP " + res.status);
      const data = await res.json();
      setBanner("display", null);
      renderDisplay(data);
    } catch (err) {
      setBanner("display", "Failed to poll /display/state.json (" + err.message + ")");
    } finally {
      busy.display = false;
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
        setBanner("display", "API key required to select display layout (401)", "warn");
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
        setBanner("display", "API key required to toggle mirror (401)", "warn");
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

  function redrawVisibleCanvases() {
    if (activeTab === "overview" && lastStats) {
      drawSeriesBars(document.getElementById("overview-cluster-canvas"), (lastStats.total || {}).series_1h, 110);
      for (const c of document.querySelectorAll("canvas[data-group-series]")) {
        const g = (lastStats.groups || {})[c.dataset.groupSeries];
        if (g) drawSeriesBars(c, g.series_1h, 64);
      }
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
  }

  function switchTab(tab) {
    activeTab = tab;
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
    requestAnimationFrame(() => {
      redrawVisibleCanvases();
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
      });
    }

    const autoBtn = document.getElementById("display-auto-btn");
    if (autoBtn) autoBtn.addEventListener("click", () => selectLayout("auto"));

    const mirrorBtn = document.getElementById("display-mirror-btn");
    if (mirrorBtn) mirrorBtn.addEventListener("click", toggleMirror);

    const gallery = document.getElementById("display-gallery");
    if (gallery) {
      gallery.addEventListener("click", (ev) => {
        const tile = ev.target.closest(".gallery-tile[data-layout]");
        if (tile && tile.dataset.layout) {
          selectLayout(tile.dataset.layout);
        }
      });
    }

    window.addEventListener("resize", redrawVisibleCanvases);
  }

  function pollAll() {
    pollStats();
    pollBackends();
    pollRequests();
    pollDisplay();
  }

  applyTheme(memTheme);
  updateKeyButton();
  initEvents();

  const initialHash = (window.location.hash || "").replace(/^#/, "");
  if (["overview", "backends", "requests", "display"].includes(initialHash)) {
    switchTab(initialHash);
  } else {
    switchTab("overview");
  }

  pollAll();
  setInterval(pollAll, POLL_MS);
})();
