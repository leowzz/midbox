const state = {
  view: "overview",
  project: "default",
  services: [],
  projects: [],
  selectedKey: null,
  redisDB: 0,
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
  toast._timer = setTimeout(() => el.classList.add("hidden"), 2800);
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

function switchView(view) {
  state.view = view;
  document.querySelectorAll(".nav-item").forEach((b) => {
    b.classList.toggle("active", b.dataset.view === view);
  });
  document.getElementById("viewOverview").classList.toggle("active", view === "overview");
  document.getElementById("viewRedis").classList.toggle("active", view === "redis");
  document.getElementById("viewCatalog").classList.toggle("active", view === "catalog");

  if (view === "redis") loadRedisKeys();
  if (view === "catalog") loadCatalog();
}

async function refreshAll() {
  try {
    const [overview, projRes] = await Promise.all([
      api("/api/overview"),
      api("/api/projects"),
    ]);

    state.project = projRes.active;
    state.projects = projRes.projects || [];

    document.getElementById("verLabel").textContent = `v${overview.version}`;
    document.getElementById("dataDirText").textContent = overview.data_dir;
    document.getElementById("dataDirText").title = overview.data_dir;
    document.getElementById("kpiRunning").textContent = `${overview.running_count} / ${overview.total_services}`;
    document.getElementById("kpiOps").textContent = Math.round(overview.ops_per_sec).toLocaleString();
    document.getElementById("kpiConns").textContent = String(overview.connections);
    document.getElementById("kpiMem").textContent = `${overview.memory_mb.toFixed(1)} MB`;
    document.getElementById("activeProjectPill").textContent = state.project;

    renderProjectSelect();

    const svcRes = await api(`/api/services?project=${encodeURIComponent(state.project)}`);
    state.services = svcRes.services || [];
    renderSidebarServices();
    renderServiceCards();
    syncRedisHeader();
  } catch (err) {
    toast(err.message, true);
  }
}

function renderProjectSelect() {
  const sel = document.getElementById("projectSelect");
  sel.innerHTML = state.projects
    .map((p) => `<option value="${escapeHtml(p.name)}" ${p.name === state.project ? "selected" : ""}>${escapeHtml(p.name)} (${p.running_count})</option>`)
    .join("");
}

function renderSidebarServices() {
  const wrap = document.getElementById("navServices");
  wrap.innerHTML = state.services
    .map((s) => `
      <button class="nav-item ${state.view === s.meta.type ? "active" : ""}" data-view="${escapeHtml(s.meta.type)}">
        <span class="nav-dot ${s.state === "running" ? "running" : ""}"></span>
        <span>${escapeHtml(s.meta.display_name)}</span>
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
            <div>
              <div class="card-title">
                <span>${escapeHtml(s.meta.display_name)}</span>
                <span class="status-pill ${escapeHtml(s.state)}">${escapeHtml(s.state)}</span>
              </div>
              <div class="card-sub">${escapeHtml(s.meta.protocol)} · <code>${escapeHtml(addr)}</code></div>
            </div>
            <span class="engine-tag">${escapeHtml(s.meta.engine)}</span>
          </div>

          <div class="card-stats">
            <div><div class="stat-k">Items</div><div class="stat-v">${s.metrics.item_count}</div></div>
            <div><div class="stat-k">Ops/s</div><div class="stat-v">${Math.round(s.metrics.ops_per_sec)}</div></div>
            <div><div class="stat-k">Storage</div><div class="stat-v">${formatBytes(s.metrics.storage_bytes)}</div></div>
          </div>

          ${s.last_error ? `<div class="card-error">${escapeHtml(s.last_error)}</div>` : ""}

          <div class="card-actions">
            ${running
              ? `<button class="btn danger small" data-action="stop" data-type="${escapeHtml(s.meta.type)}">Stop</button>
                 <button class="btn ghost small" data-action="restart" data-type="${escapeHtml(s.meta.type)}">Restart</button>`
              : `<button class="btn primary small" data-action="start" data-type="${escapeHtml(s.meta.type)}">Start</button>`
            }
            <button class="btn ghost small" data-action="config" data-type="${escapeHtml(s.meta.type)}">Config</button>
            ${running && s.inspectable ? `<button class="btn ghost small" data-action="open" data-type="${escapeHtml(s.meta.type)}">Workbench</button>` : ""}
            <button class="btn ghost small" data-action="copy" data-addr="${escapeHtml(addr)}">Copy Addr</button>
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
        await navigator.clipboard?.writeText(btn.dataset.addr);
        toast(`Copied ${btn.dataset.addr}`);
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
      try {
        await api(`/api/services/${encodeURIComponent(svcType)}/${act}?project=${encodeURIComponent(state.project)}`, { method: "POST" });
        toast(`${svcType}: ${act} ok`);
        await refreshAll();
      } catch (err) {
        toast(err.message, true);
      }
    });
  });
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
  document.getElementById("redisAddrChip").textContent = `${svc.host}:${svc.port}`;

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
    document.getElementById("redisKeyCount").textContent = `${data.total} keys (DB ${state.redisDB})`;

    const list = document.getElementById("redisKeyList");
    if (keys.length === 0) {
      list.innerHTML = `<div class="placeholder" style="padding:16px">No keys matched. Click "Seed Demo" or run SET below.</div>`;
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

async function loadCatalog() {
  try {
    const data = await api("/api/catalog");
    const grid = document.getElementById("catalogGrid");
    const registered = (data.registered || []).map((m) => `
      <div class="card">
        <div class="card-head">
          <div>
            <div class="card-title">${escapeHtml(m.display_name)} <span class="status-pill running">built-in</span></div>
            <div class="card-sub">${escapeHtml(m.protocol)} · Default :${m.default_port}</div>
          </div>
          <span class="engine-tag">${escapeHtml(m.engine)}</span>
        </div>
        <div class="card-sub">${escapeHtml(m.description)}</div>
      </div>
    `);
    const planned = (data.planned || []).map((m) => `
      <div class="card">
        <div class="card-head">
          <div>
            <div class="card-title">${escapeHtml(m.display_name)} <span class="pill">roadmap</span></div>
            <div class="card-sub">${escapeHtml(m.protocol)} · Default :${m.default_port}</div>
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

// --- Event Bindings ---

function init() {
  const dbSel = document.getElementById("redisDbSelect");
  dbSel.innerHTML = Array.from({ length: 16 }, (_, i) => `<option value="${i}">DB ${i}</option>`).join("");
  dbSel.addEventListener("change", () => {
    state.redisDB = Number(dbSel.value);
    state.selectedKey = null;
    loadRedisKeys();
  });

  document.querySelectorAll(".nav-item[data-view]").forEach((btn) => {
    btn.addEventListener("click", () => switchView(btn.dataset.view));
  });

  document.getElementById("refreshBtn").addEventListener("click", refreshAll);

  document.getElementById("projectSelect").addEventListener("change", async (e) => {
    try {
      await api(`/api/projects/${encodeURIComponent(e.target.value)}/activate`, { method: "POST" });
      state.selectedKey = null;
      await refreshAll();
      if (state.view === "redis") await loadRedisKeys();
    } catch (err) {
      toast(err.message, true);
    }
  });

  document.getElementById("newProjectBtn").addEventListener("click", () => {
    document.getElementById("projectForm").reset();
    document.getElementById("projectModal").classList.remove("hidden");
  });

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
    try {
      await api(`/api/services/redis/start?project=${encodeURIComponent(state.project)}`, { method: "POST" });
      await refreshAll();
      await loadRedisKeys();
    } catch (err) {
      toast(err.message, true);
    }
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

  document.getElementById("cliForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    const input = document.getElementById("cliInput");
    const cmd = input.value.trim();
    if (!cmd) return;
    input.value = "";
    try {
      const res = await redisInspect("exec", { command: cmd });
      const out = document.getElementById("cliOutput");
      const isErr = res.type === "-";
      const formatted = typeof res.reply === "string" ? res.reply : JSON.stringify(res.reply);
      const entry = document.createElement("div");
      entry.className = "cli-entry";
      entry.innerHTML = `
        <div class="cli-cmd">&gt; ${escapeHtml(cmd)}<span class="cli-time">${res.elapsed_us} us</span></div>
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

  document.querySelectorAll("[data-close]").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.getElementById(btn.dataset.close).classList.add("hidden");
    });
  });

  refreshAll();
  setInterval(refreshAll, 3000);
}

init();
