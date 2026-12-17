const state = {
  view: "overview",
  project: "default",
  services: [],
  projects: [],
  selectedKey: null,
  redisDB: 0,
  dataDir: "",
  cliHistory: [],
  cliHistIdx: -1,
  paletteItems: [],
  paletteIdx: 0,
};

const ICONS = {
  db: `<svg width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5"><ellipse cx="8" cy="4" rx="5.5" ry="2.2"/><path d="M2.5 4v8c0 1.2 2.5 2.2 5.5 2.2s5.5-1 5.5-2.2V4"/><path d="M2.5 8c0 1.2 2.5 2.2 5.5 2.2s5.5-1 5.5-2.2"/></svg>`,
  copy: `<svg width="12" height="12" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5"><rect x="5" y="5" width="9" height="9" rx="1.5"/><path d="M11 5V3.5A1.5 1.5 0 0 0 9.5 2h-6A1.5 1.5 0 0 0 2 3.5v6A1.5 1.5 0 0 0 3.5 11H5"/></svg>`,
  sliders: `<svg width="14" height="14" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5"><path d="M2.5 4.5h11M2.5 11.5h11"/><circle cx="6" cy="4.5" r="1.6" fill="currentColor"/><circle cx="10.5" cy="11.5" r="1.6" fill="currentColor"/></svg>`,
  restart: `<svg width="14" height="14" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M13.5 8a5.5 5.5 0 1 1-1.35-3.6M13.5 2.5v2.8h-2.8"/></svg>`,
  sun: `<svg width="14" height="14" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"><circle cx="8" cy="8" r="3"/><path d="M8 1.5v1.6M8 12.9v1.6M1.5 8h1.6M12.9 8h1.6M3.4 3.4l1.1 1.1M11.5 11.5l1.1 1.1M12.6 3.4l-1.1 1.1M4.5 11.5l-1.1 1.1"/></svg>`,
  moon: `<svg width="14" height="14" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M13.2 9.6A5.5 5.5 0 0 1 6.4 2.8a5.5 5.5 0 1 0 6.8 6.8Z"/></svg>`,
};

async function api(path, opts = {}) {
  const res = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...opts,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.error || `HTTP ${res.status}`);
  }
  return data;
}

function toast(msg, isError = false) {
  const el = document.getElementById("toast");
  el.textContent = msg;
  el.classList.toggle("error", isError);
  el.classList.remove("hidden");
  clearTimeout(toast._timer);
  toast._timer = setTimeout(() => el.classList.add("hidden"), 2600);
}

async function copyText(text, label) {
  try {
    await navigator.clipboard.writeText(text);
    toast(label || `Copied ${text}`);
  } catch {
    toast(text);
  }
}

function formatBytes(b) {
  if (!b) return "0 B";
  const units = ["B", "KB", "MB", "GB"];
  let i = 0;
  let v = b;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }
  return `${v.toFixed(i === 0 ? 0 : 1)} ${units[i]}`;
}

function escapeHtml(s) {
  return String(s)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

// --- Theme (Porcelain Light default, optional Dark toggle) ---

function applyTheme(theme) {
  const next = theme === "dark" ? "dark" : "light";
  document.documentElement.setAttribute("data-theme", next);
  try { localStorage.setItem("midbox-theme", next); } catch {}
  const ico = next === "dark" ? ICONS.sun : ICONS.moon;
  document.getElementById("themeToggleBtn").innerHTML = ico;
  document.getElementById("mobileThemeBtn").innerHTML = ico;
}

function toggleTheme() {
  const cur = document.documentElement.getAttribute("data-theme") || "light";
  applyTheme(cur === "light" ? "dark" : "light");
}

// --- View Switching ---

function switchView(view) {
  state.view = view;
  document.querySelectorAll(".nav-item, .mobile-nav-item").forEach((b) => {
    b.classList.toggle("active", b.dataset.view === view);
  });
  document.getElementById("viewOverview").classList.toggle("active", view === "overview");
  document.getElementById("viewRedis").classList.toggle("active", view === "redis");
  document.getElementById("viewCatalog").classList.toggle("active", view === "catalog");

  if (view === "redis") loadRedisKeys();
  if (view === "catalog") loadCatalog();
}

// --- Data Refresh ---

async function refreshAll() {
  try {
    const [overview, projRes] = await Promise.all([
      api("/api/overview"),
      api("/api/projects"),
    ]);

    state.project = projRes.active;
    state.projects = projRes.projects || [];
    state.dataDir = overview.data_dir || "";

    document.getElementById("verLabel").textContent = `v${overview.version}`;
    document.getElementById("dataDirText").textContent = state.dataDir;
    document.getElementById("dataDirBtn").title = `Copy: ${state.dataDir}`;
    document.getElementById("kpiRunning").textContent = `${overview.running_count} / ${overview.total_services}`;
    document.getElementById("kpiOps").textContent = Math.round(overview.ops_per_sec).toLocaleString();
    document.getElementById("kpiConns").textContent = String(overview.connections);
    document.getElementById("kpiMem").textContent = `${overview.memory_mb.toFixed(1)} MB`;
    document.getElementById("activeProjectPill").textContent = state.project;

    renderProjectSelects();

    const svcRes = await api(`/api/services?project=${encodeURIComponent(state.project)}`);
    state.services = svcRes.services || [];
    renderSidebarServices();
    renderServiceCards();
    syncRedisHeader();
  } catch (err) {
    toast(err.message, true);
  }
}

function renderProjectSelects() {
  const html = state.projects
    .map((p) => `<option value="${escapeHtml(p.name)}" ${p.name === state.project ? "selected" : ""}>${escapeHtml(p.name)} (${p.running_count})</option>`)
    .join("");
  ["projectSelect", "mobileProjectSelect"].forEach((id) => {
    const sel = document.getElementById(id);
    if (!sel || document.activeElement === sel) return;
    if (sel.innerHTML !== html) sel.innerHTML = html;
  });
}

function renderSidebarServices() {
  const wrap = document.getElementById("navServices");
  wrap.innerHTML = state.services
    .map((s) => `
      <button class="nav-item ${state.view === s.meta.type ? "active" : ""}" type="button" data-view="${escapeHtml(s.meta.type)}">
        <span class="nav-left">
          <span class="dot ${escapeHtml(s.state)}"></span>
          <span>${escapeHtml(s.meta.display_name)}</span>
        </span>
        <span class="nav-port mono">:${s.port}</span>
      </button>
    `)
    .join("");
  wrap.querySelectorAll(".nav-item").forEach((btn) => {
    btn.addEventListener("click", () => switchView(btn.dataset.view));
  });
}

function renderServiceCards() {
  const grid = document.getElementById("serviceGrid");
  grid.innerHTML = state.services
    .map((s) => {
      const running = s.state === "running";
      const addr = `${s.host}:${s.port}`;
      return `
        <div class="card">
          <div class="card-head">
            <div class="card-id">
              <div class="svc-icon" aria-hidden="true">${ICONS.db}</div>
              <div>
                <div class="card-title">${escapeHtml(s.meta.display_name)}</div>
                <div class="card-sub">${escapeHtml(s.meta.protocol)} · ${escapeHtml(s.meta.engine)}</div>
              </div>
            </div>
            <span class="status-pill ${escapeHtml(s.state)}">${escapeHtml(s.state)}</span>
          </div>

          <div class="card-stats tnum">
            <div><div class="stat-k">Items</div><div class="stat-v mono">${running ? s.metrics.item_count.toLocaleString() : "—"}</div></div>
            <div><div class="stat-k">Ops/s</div><div class="stat-v mono">${running ? Math.round(s.metrics.ops_per_sec).toLocaleString() : "—"}</div></div>
            <div><div class="stat-k">Storage</div><div class="stat-v mono">${formatBytes(s.metrics.storage_bytes)}</div></div>
          </div>

          ${s.last_error ? `<div class="card-error">${escapeHtml(s.last_error)}</div>` : ""}

          <div class="card-foot">
            <button class="addr-chip" type="button" data-action="copy" data-addr="${escapeHtml(addr)}" title="Copy address">
              <span class="mono">${escapeHtml(addr)}</span>
              ${ICONS.copy}
            </button>
            <div class="card-actions">
              <button class="icon-btn subtle" type="button" data-action="config" data-type="${escapeHtml(s.meta.type)}" title="Configure" aria-label="Configure">
                ${ICONS.sliders}
              </button>
              ${running
                ? `<button class="icon-btn subtle" type="button" data-action="restart" data-type="${escapeHtml(s.meta.type)}" title="Restart" aria-label="Restart">${ICONS.restart}</button>`
                : ""
              }
              ${running && s.inspectable
                ? `<button class="btn ghost small" type="button" data-action="open" data-type="${escapeHtml(s.meta.type)}">Open</button>`
                : ""
              }
              ${running
                ? `<button class="btn danger small" type="button" data-action="stop" data-type="${escapeHtml(s.meta.type)}">Stop</button>`
                : `<button class="btn primary small" type="button" data-action="start" data-type="${escapeHtml(s.meta.type)}">Start</button>`
              }
            </div>
          </div>
        </div>
      `;
    })
    .join("");

  grid.querySelectorAll("button[data-action]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const act = btn.dataset.action;
      const svcType = btn.dataset.type;
      if (act === "copy") {
        await copyText(btn.dataset.addr);
        return;
      }
      if (act === "open") {
        switchView(svcType);
        return;
      }
      if (act === "config") {
        openConfigModal(svcType);
        return;
      }
      await runServiceAction(svcType, act);
    });
  });
}

async function runServiceAction(svcType, act) {
  try {
    await api(`/api/services/${encodeURIComponent(svcType)}/${act}?project=${encodeURIComponent(state.project)}`, { method: "POST" });
    toast(`${svcType}: ${act} ok`);
    await refreshAll();
  } catch (err) {
    toast(err.message, true);
  }
}

function openConfigModal(svcType) {
  const svc = state.services.find((s) => s.meta.type === svcType);
  if (!svc) return;

  document.getElementById("configModalTitle").textContent = `Configure ${svc.meta.display_name}`;
  document.getElementById("cfgServiceType").value = svcType;
  document.getElementById("cfgHost").value = svc.host;
  document.getElementById("cfgPort").value = svc.port;

  const optsWrap = document.getElementById("cfgDynamicOptions");
  optsWrap.innerHTML = (svc.meta.options || [])
    .map((opt) => {
      const val = svc.options?.[opt.key] ?? opt.default;
      if (opt.type === "bool") {
        return `
          <div class="field field-check">
            <input type="checkbox" id="opt_${escapeHtml(opt.key)}" data-opt="${escapeHtml(opt.key)}" data-type="bool" ${val ? "checked" : ""} />
            <label for="opt_${escapeHtml(opt.key)}">${escapeHtml(opt.label)}</label>
          </div>`;
      }
      if (opt.type === "select") {
        const choices = (opt.choices || [])
          .map((c) => `<option value="${escapeHtml(c)}" ${c === val ? "selected" : ""}>${escapeHtml(c)}</option>`)
          .join("");
        return `
          <div class="field">
            <label for="opt_${escapeHtml(opt.key)}">${escapeHtml(opt.label)}</label>
            <select id="opt_${escapeHtml(opt.key)}" data-opt="${escapeHtml(opt.key)}" data-type="select">${choices}</select>
          </div>`;
      }
      const inputType = opt.type === "int" ? "number" : "text";
      return `
        <div class="field">
          <label for="opt_${escapeHtml(opt.key)}">${escapeHtml(opt.label)}</label>
          <input type="${inputType}" id="opt_${escapeHtml(opt.key)}" data-opt="${escapeHtml(opt.key)}" data-type="${escapeHtml(opt.type)}" value="${escapeHtml(val ?? "")}" />
        </div>`;
    })
    .join("");

  document.getElementById("configModal").classList.remove("hidden");
}

// --- Redis Workbench ---

function syncRedisHeader() {
  const svc = state.services.find((s) => s.meta.type === "redis");
  if (!svc) return;
  const pill = document.getElementById("redisStatusPill");
  pill.textContent = svc.state;
  pill.className = `status-pill ${svc.state}`;
  const addr = `${svc.host}:${svc.port}`;
  document.getElementById("redisAddrText").textContent = addr;
  document.getElementById("redisAddrChip").dataset.addr = addr;

  const running = svc.state === "running";
  document.getElementById("redisOfflineBanner").classList.toggle("hidden", running);
  document.getElementById("redisWorkbench").classList.toggle("hidden", !running);
}

async function redisInspect(action, params = {}) {
  return api(`/api/services/redis/inspect?project=${encodeURIComponent(state.project)}`, {
    method: "POST",
    body: JSON.stringify({ action, params: { db: state.redisDB, ...params } }),
  });
}

async function loadRedisKeys() {
  const svc = state.services.find((s) => s.meta.type === "redis");
  if (!svc || svc.state !== "running") return;

  try {
    const pattern = document.getElementById("redisSearchInput").value.trim() || "*";
    const data = await redisInspect("keys", { pattern, limit: 200 });
    const keys = data.keys || [];
    document.getElementById("redisKeyCount").textContent = `${data.total} keys · DB ${state.redisDB}`;

    const list = document.getElementById("redisKeyList");
    if (keys.length === 0) {
      list.innerHTML = `<div class="placeholder" style="padding:18px 14px">No keys matched. Click "Seed Demo" or run SET below.</div>`;
      return;
    }
    list.innerHTML = keys
      .map((k) => `
        <div class="key-row ${state.selectedKey === k.key ? "selected" : ""}" data-key="${escapeHtml(k.key)}">
          <span class="key-name" title="${escapeHtml(k.key)}">${escapeHtml(k.key)}</span>
          <span class="badge ${escapeHtml(k.type)}">${escapeHtml(k.type)}</span>
        </div>
      `)
      .join("");

    list.querySelectorAll(".key-row").forEach((row) => {
      row.addEventListener("click", () => selectRedisKey(row.dataset.key));
    });
  } catch (err) {
    toast(err.message, true);
  }
}

async function selectRedisKey(key) {
  state.selectedKey = key;
  document.querySelectorAll(".key-row").forEach((r) => {
    r.classList.toggle("selected", r.dataset.key === key);
  });
  try {
    const detail = await redisInspect("get", { key });
    document.getElementById("detailKeyName").textContent = detail.key;
    const typeEl = document.getElementById("detailKeyType");
    typeEl.textContent = detail.type;
    typeEl.className = `badge ${detail.type}`;
    const ttlEl = document.getElementById("detailKeyTTL");
    ttlEl.textContent = detail.ttl < 0 ? "persistent" : `TTL ${detail.ttl}s`;
    ttlEl.classList.remove("hidden");
    document.getElementById("detailDeleteBtn").classList.remove("hidden");

    const body = document.getElementById("detailBody");
    if (detail.type === "string") {
      let formatted = detail.value;
      try {
        formatted = JSON.stringify(JSON.parse(detail.value), null, 2);
      } catch {}
      body.innerHTML = `<pre class="code-block">${escapeHtml(formatted)}</pre>`;
    } else if (detail.type === "hash") {
      const rows = Object.entries(detail.value || {})
        .map(([k, v]) => `<tr><td>${escapeHtml(k)}</td><td>${escapeHtml(v)}</td></tr>`)
        .join("");
      body.innerHTML = `<table class="kv-table"><thead><tr><th>Field</th><th>Value</th></tr></thead><tbody>${rows}</tbody></table>`;
    } else if (detail.type === "list") {
      const rows = (detail.value || [])
        .map((v, i) => `<tr><td>${i}</td><td>${escapeHtml(v)}</td></tr>`)
        .join("");
      body.innerHTML = `<table class="kv-table"><thead><tr><th>Index</th><th>Value</th></tr></thead><tbody>${rows}</tbody></table>`;
    } else if (detail.type === "set") {
      const rows = (detail.value || [])
        .map((v) => `<tr><td>${escapeHtml(v)}</td></tr>`)
        .join("");
      body.innerHTML = `<table class="kv-table"><thead><tr><th>Member</th></tr></thead><tbody>${rows}</tbody></table>`;
    } else if (detail.type === "zset") {
      const rows = (detail.value || [])
        .map((it, i) => `<tr><td>${i + 1}</td><td>${escapeHtml(it.member)}</td><td>${escapeHtml(it.score)}</td></tr>`)
        .join("");
      body.innerHTML = `<table class="kv-table"><thead><tr><th>Rank</th><th>Member</th><th>Score</th></tr></thead><tbody>${rows}</tbody></table>`;
    }
  } catch (err) {
    toast(err.message, true);
  }
}

// --- Catalog ---

async function loadCatalog() {
  try {
    const data = await api("/api/catalog");
    const regList = data.registered || [];
    const planList = data.planned || [];
    document.getElementById("catalogSummaryPill").textContent = `${regList.length} built-in · ${planList.length} planned`;

    const grid = document.getElementById("catalogGrid");
    const registered = regList.map((m) => `
      <div class="card">
        <div class="card-head">
          <div>
            <div class="card-title">${escapeHtml(m.display_name)} <span class="status-pill running">built-in</span></div>
            <div class="card-sub mono">${escapeHtml(m.protocol)} · :${m.default_port}</div>
          </div>
          <span class="engine-tag">${escapeHtml(m.engine)}</span>
        </div>
        ${m.description ? `<div class="card-sub">${escapeHtml(m.description)}</div>` : ""}
      </div>
    `);
    const planned = planList.map((m) => `
      <div class="card">
        <div class="card-head">
          <div>
            <div class="card-title">${escapeHtml(m.display_name)} <span class="status-pill">roadmap</span></div>
            <div class="card-sub mono">${escapeHtml(m.protocol)} · :${m.default_port}</div>
          </div>
          <span class="engine-tag">${escapeHtml(m.engine)}</span>
        </div>
      </div>
    `);
    grid.innerHTML = registered.concat(planned).join("");
  } catch (err) {
    toast(err.message, true);
  }
}

// --- Command Palette (⌘K) ---

function buildPaletteItems() {
  const items = [
    { label: "Go to Overview", hint: "View", run: () => switchView("overview") },
    { label: "Go to Engine Catalog", hint: "View", run: () => switchView("catalog") },
    { label: "Refresh Metrics", hint: "Action", run: () => refreshAll() },
    { label: "New Workspace", hint: "Action", run: () => openProjectModal() },
    { label: "Toggle Light / Dark Theme", hint: "Theme", run: () => toggleTheme() },
  ];

  state.services.forEach((s) => {
    const running = s.state === "running";
    if (s.inspectable) {
      items.push({ label: `Open ${s.meta.display_name} Workbench`, hint: "Service", run: () => switchView(s.meta.type) });
    }
    items.push({
      label: `${running ? "Stop" : "Start"} ${s.meta.display_name}`,
      hint: `:${s.port}`,
      run: () => runServiceAction(s.meta.type, running ? "stop" : "start"),
    });
    items.push({
      label: `Configure ${s.meta.display_name}`,
      hint: "Config",
      run: () => openConfigModal(s.meta.type),
    });
  });

  state.projects.forEach((p) => {
    if (p.name !== state.project) {
      items.push({
        label: `Switch workspace → ${p.name}`,
        hint: "Workspace",
        run: () => activateWorkspace(p.name),
      });
    }
  });
  return items;
}

function openPalette() {
  state.paletteItems = buildPaletteItems();
  state.paletteIdx = 0;
  const input = document.getElementById("paletteInput");
  input.value = "";
  renderPalette("");
  document.getElementById("paletteModal").classList.remove("hidden");
  setTimeout(() => input.focus(), 10);
}

function renderPalette(query) {
  const q = query.trim().toLowerCase();
  const filtered = q
    ? state.paletteItems.filter((it) => it.label.toLowerCase().includes(q) || it.hint.toLowerCase().includes(q))
    : state.paletteItems;

  state._filteredPalette = filtered;
  if (state.paletteIdx >= filtered.length) state.paletteIdx = 0;

  const list = document.getElementById("paletteList");
  if (!filtered.length) {
    list.innerHTML = `<div class="placeholder" style="padding:14px 10px">No matching commands.</div>`;
    return;
  }
  list.innerHTML = filtered
    .map((it, i) => `
      <button type="button" class="palette-item ${i === state.paletteIdx ? "selected" : ""}" data-pidx="${i}">
        <span>${escapeHtml(it.label)}</span>
        <small class="mono">${escapeHtml(it.hint)}</small>
      </button>
    `)
    .join("");

  list.querySelectorAll(".palette-item").forEach((btn) => {
    btn.addEventListener("click", () => executePalette(Number(btn.dataset.pidx)));
  });
}

function executePalette(idx) {
  const item = (state._filteredPalette || [])[idx];
  document.getElementById("paletteModal").classList.add("hidden");
  if (item) item.run();
}

function openProjectModal() {
  document.getElementById("projectForm").reset();
  document.getElementById("projectModal").classList.remove("hidden");
  setTimeout(() => document.getElementById("projName").focus(), 10);
}

async function activateWorkspace(name) {
  try {
    await api(`/api/projects/${encodeURIComponent(name)}/activate`, { method: "POST" });
    state.selectedKey = null;
    await refreshAll();
    if (state.view === "redis") await loadRedisKeys();
    toast(`Workspace: ${name}`);
  } catch (err) {
    toast(err.message, true);
  }
}

function closeAllModals() {
  document.querySelectorAll(".modal-backdrop").forEach((m) => m.classList.add("hidden"));
}

// --- Event Bindings ---

function init() {
  let savedTheme = "light";
  try { savedTheme = localStorage.getItem("midbox-theme") || "light"; } catch {}
  applyTheme(savedTheme);

  const dbSel = document.getElementById("redisDbSelect");
  dbSel.innerHTML = Array.from({ length: 16 }, (_, i) => `<option value="${i}">DB ${i}</option>`).join("");
  dbSel.addEventListener("change", () => {
    state.redisDB = Number(dbSel.value);
    state.selectedKey = null;
    loadRedisKeys();
  });

  document.querySelectorAll(".nav-item[data-view], .mobile-nav-item[data-view]").forEach((btn) => {
    btn.addEventListener("click", () => switchView(btn.dataset.view));
  });

  document.getElementById("refreshBtn").addEventListener("click", refreshAll);
  document.getElementById("themeToggleBtn").addEventListener("click", toggleTheme);
  document.getElementById("mobileThemeBtn").addEventListener("click", toggleTheme);
  document.getElementById("cmdPaletteBtn").addEventListener("click", openPalette);

  document.getElementById("dataDirBtn").addEventListener("click", () => {
    if (state.dataDir) copyText(state.dataDir, "Copied data directory");
  });

  document.getElementById("redisAddrChip").addEventListener("click", (e) => {
    const addr = e.currentTarget.dataset.addr || document.getElementById("redisAddrText").textContent;
    copyText(addr);
  });

  ["projectSelect", "mobileProjectSelect"].forEach((id) => {
    document.getElementById(id).addEventListener("change", (e) => activateWorkspace(e.target.value));
  });

  document.getElementById("newProjectBtn").addEventListener("click", openProjectModal);

  document.getElementById("projectForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      await api("/api/projects", {
        method: "POST",
        body: JSON.stringify({
          name: document.getElementById("projName").value.trim(),
          description: document.getElementById("projDesc").value.trim(),
          activate: true,
        }),
      });
      document.getElementById("projectModal").classList.add("hidden");
      toast("Workspace created");
      await refreshAll();
    } catch (err) {
      toast(err.message, true);
    }
  });

  document.getElementById("configForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    const svcType = document.getElementById("cfgServiceType").value;
    const host = document.getElementById("cfgHost").value.trim();
    const port = Number(document.getElementById("cfgPort").value);
    const options = {};
    document.querySelectorAll("#cfgDynamicOptions [data-opt]").forEach((el) => {
      const key = el.dataset.opt;
      const t = el.dataset.type;
      if (t === "bool") options[key] = el.checked;
      else if (t === "int") options[key] = Number(el.value);
      else options[key] = el.value;
    });
    try {
      await api(`/api/services/${encodeURIComponent(svcType)}/config?project=${encodeURIComponent(state.project)}`, {
        method: "PUT",
        body: JSON.stringify({ host, port, options }),
      });
      document.getElementById("configModal").classList.add("hidden");
      toast("Configuration saved");
      await refreshAll();
    } catch (err) {
      toast(err.message, true);
    }
  });

  document.getElementById("redisQuickStartBtn").addEventListener("click", async () => {
    await runServiceAction("redis", "start");
    await loadRedisKeys();
  });

  document.getElementById("redisSearchBtn").addEventListener("click", loadRedisKeys);
  document.getElementById("redisSearchInput").addEventListener("keydown", (e) => {
    if (e.key === "Enter") loadRedisKeys();
  });

  document.getElementById("redisDemoBtn").addEventListener("click", async () => {
    try {
      await redisInspect("demo");
      toast("Demo data seeded");
      await refreshAll();
      await loadRedisKeys();
    } catch (err) {
      toast(err.message, true);
    }
  });

  document.getElementById("redisRewriteBtn").addEventListener("click", async () => {
    try {
      const r = await redisInspect("rewrite");
      toast(`AOF compacted (${formatBytes(r.size_bytes || 0)})`);
      await refreshAll();
    } catch (err) {
      toast(err.message, true);
    }
  });

  document.getElementById("redisNewKeyBtn").addEventListener("click", () => {
    document.getElementById("newKeyForm").reset();
    document.getElementById("newKeyModal").classList.remove("hidden");
    setTimeout(() => document.getElementById("nkKey").focus(), 10);
  });

  document.getElementById("newKeyForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const key = document.getElementById("nkKey").value.trim();
      const value = document.getElementById("nkVal").value;
      const ttl = Number(document.getElementById("nkTTL").value || 0);
      await redisInspect("set", { key, value, ttl });
      document.getElementById("newKeyModal").classList.add("hidden");
      toast(`Saved ${key}`);
      await loadRedisKeys();
      await selectRedisKey(key);
    } catch (err) {
      toast(err.message, true);
    }
  });

  document.getElementById("detailDeleteBtn").addEventListener("click", async () => {
    if (!state.selectedKey) return;
    try {
      await redisInspect("del", { key: state.selectedKey });
      toast(`Deleted ${state.selectedKey}`);
      state.selectedKey = null;
      document.getElementById("detailKeyName").textContent = "Select a key";
      document.getElementById("detailKeyType").classList.add("hidden");
      document.getElementById("detailKeyTTL").classList.add("hidden");
      document.getElementById("detailDeleteBtn").classList.add("hidden");
      document.getElementById("detailBody").innerHTML = `<div class="placeholder">Key deleted.</div>`;
      await loadRedisKeys();
      await refreshAll();
    } catch (err) {
      toast(err.message, true);
    }
  });

  const cliInput = document.getElementById("cliInput");
  cliInput.addEventListener("keydown", (e) => {
    if (e.key === "ArrowUp" && state.cliHistory.length) {
      e.preventDefault();
      state.cliHistIdx = Math.max(0, state.cliHistIdx === -1 ? state.cliHistory.length - 1 : state.cliHistIdx - 1);
      cliInput.value = state.cliHistory[state.cliHistIdx];
    } else if (e.key === "ArrowDown" && state.cliHistory.length) {
      e.preventDefault();
      if (state.cliHistIdx === -1 || state.cliHistIdx >= state.cliHistory.length - 1) {
        state.cliHistIdx = -1;
        cliInput.value = "";
      } else {
        state.cliHistIdx++;
        cliInput.value = state.cliHistory[state.cliHistIdx];
      }
    }
  });

  document.getElementById("cliForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    const cmd = cliInput.value.trim();
    if (!cmd) return;
    state.cliHistory.push(cmd);
    state.cliHistIdx = -1;
    cliInput.value = "";
    try {
      const res = await redisInspect("exec", { command: cmd });
      const out = document.getElementById("cliOutput");
      const isErr = res.type === "-";
      const formatted = typeof res.reply === "string" ? res.reply : JSON.stringify(res.reply);
      const entry = document.createElement("div");
      entry.className = "cli-entry";
      entry.innerHTML = `
        <div class="cli-cmd">&gt; ${escapeHtml(cmd)}<span class="cli-time">${res.elapsed_us} µs</span></div>
        <div class="cli-res ${isErr ? "err" : ""}">${escapeHtml(formatted)}</div>
      `;
      out.appendChild(entry);
      out.scrollTop = out.scrollHeight;
      await loadRedisKeys();
      await refreshAll();
    } catch (err) {
      toast(err.message, true);
    }
  });

  // Modal close buttons & backdrop click
  document.querySelectorAll("[data-close]").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.getElementById(btn.dataset.close).classList.add("hidden");
    });
  });
  document.querySelectorAll(".modal-backdrop").forEach((bg) => {
    bg.addEventListener("click", (e) => {
      if (e.target === bg) bg.classList.add("hidden");
    });
  });

  // Palette input & keyboard navigation
  const palInput = document.getElementById("paletteInput");
  palInput.addEventListener("input", () => {
    state.paletteIdx = 0;
    renderPalette(palInput.value);
  });
  palInput.addEventListener("keydown", (e) => {
    const len = (state._filteredPalette || []).length;
    if (e.key === "ArrowDown" && len) {
      e.preventDefault();
      state.paletteIdx = (state.paletteIdx + 1) % len;
      renderPalette(palInput.value);
    } else if (e.key === "ArrowUp" && len) {
      e.preventDefault();
      state.paletteIdx = (state.paletteIdx - 1 + len) % len;
      renderPalette(palInput.value);
    } else if (e.key === "Enter" && len) {
      e.preventDefault();
      executePalette(state.paletteIdx);
    }
  });

  // Global keyboard shortcuts (⌘K / Ctrl+K, Escape)
  document.addEventListener("keydown", (e) => {
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
      e.preventDefault();
      const modal = document.getElementById("paletteModal");
      if (modal.classList.contains("hidden")) openPalette();
      else modal.classList.add("hidden");
    } else if (e.key === "Escape") {
      closeAllModals();
    }
  });

  refreshAll();
  setInterval(refreshAll, 3000);
}

init();
