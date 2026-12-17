import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Copy, KeyRound, Pencil, Plus, RefreshCw, Sparkles, Trash2 } from "lucide-react";
import { api, formatBytes } from "@/api/client";
import type {
  RedisExecResult,
  RedisKeyDetail,
  RedisKeyEntry,
  RedisKeysResult,
  RedisRewriteResult,
  RedisZSetItem,
} from "@/api/types";
import { Button, EmptyState, IconButton, SegmentedTabs, SlideDrawer } from "@/components/ui";
import {
  JsonCodeBlock,
  KeyValueTable,
  SplitBrowser,
  StructuredTable,
  WorkbenchShell,
} from "@/components/workbench";
import type { WorkbenchProps } from "@/workbenches/registry";

interface CliEntry {
  id: number;
  cmd: string;
  reply: string;
  isErr: boolean;
  elapsedUs: number;
}

function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  const m = Math.floor(seconds / 60);
  if (m < 60) return `${m}m ${Math.floor(seconds % 60)}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

type RedisSnippetLang = "cli" | "go" | "python" | "node";

export default function RedisWorkbench({
  project,
  service,
  initialTab,
  onTabNavigate,
  onCopy,
  onToast,
  onRefresh,
  onConfigure,
  onServiceAction,
}: WorkbenchProps) {
  const resolveTab = (t?: string): "keys" | "runtime" =>
    t === "runtime" || t === "quickstart" ? "runtime" : "keys";
  const [activeTab, setActiveTab] = useState<"keys" | "runtime">(() => resolveTab(initialTab));
  const [snippetLang, setSnippetLang] = useState<RedisSnippetLang>("cli");

  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);
  const [db, setDb] = useState(0);
  const [pattern, setPattern] = useState("*");
  const [total, setTotal] = useState(0);
  const [keys, setKeys] = useState<RedisKeyEntry[]>([]);
  const [selectedKey, setSelectedKey] = useState<string | null>(null);
  const [detail, setDetail] = useState<RedisKeyDetail | null>(null);

  const [dockOpen, setDockOpen] = useState(false);
  const [cliInput, setCliInput] = useState("");
  const [cliLog, setCliLog] = useState<CliEntry[]>([]);
  const [cliHistory, setCliHistory] = useState<string[]>([]);
  const [histIdx, setHistIdx] = useState(-1);
  const cliOutRef = useRef<HTMLDivElement | null>(null);

  const [editorOpen, setEditorOpen] = useState(false);
  const [editingExisting, setEditingExisting] = useState(false);
  const [nkKey, setNkKey] = useState("");
  const [nkVal, setNkVal] = useState("");
  const [nkTTL, setNkTTL] = useState(0);
  const [savingKey, setSavingKey] = useState(false);

  const running = service.state === "running";

  const inspect = useCallback(
    <T,>(action: string, params: Record<string, unknown> = {}) =>
      api.inspectService<T>(project, "redis", action, { db, ...params }),
    [project, db],
  );

  const loadKeys = useCallback(
    async (pat?: string) => {
      if (!running) return;
      try {
        const res = await inspect<RedisKeysResult>("keys", {
          pattern: (pat ?? pattern).trim() || "*",
          limit: 500,
        });
        setTotal(res.total || 0);
        setKeys(res.keys || []);
      } catch (err) {
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [inspect, onToast, pattern, running],
  );

  const selectKey = useCallback(
    async (key: string) => {
      setSelectedKey(key);
      try {
        const res = await inspect<RedisKeyDetail>("get", { key });
        setDetail(res);
      } catch (err) {
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [inspect, onToast],
  );

  useEffect(() => {
    setSelectedKey(null);
    setDetail(null);
    if (running) {
      void loadKeys();
    } else {
      setKeys([]);
      setTotal(0);
    }
  }, [project, db, running]); // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => {
    if (cliOutRef.current) {
      cliOutRef.current.scrollTop = cliOutRef.current.scrollHeight;
    }
  }, [cliLog, dockOpen]);

  const handleSeedDemo = async () => {
    try {
      await inspect("demo");
      onToast("Demo data seeded");
      await onRefresh();
      await loadKeys();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleCompactAof = async () => {
    try {
      const res = await inspect<RedisRewriteResult>("rewrite");
      onToast(`AOF compacted (${formatBytes(res.size_bytes || 0)})`);
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const openNewKeyDrawer = () => {
    setEditingExisting(false);
    setNkKey("");
    setNkVal("");
    setNkTTL(0);
    setEditorOpen(true);
  };

  const openEditStringDrawer = () => {
    if (!detail || detail.type !== "string") return;
    setEditingExisting(true);
    setNkKey(detail.key);
    setNkVal(String(detail.value ?? ""));
    setNkTTL(detail.ttl > 0 ? detail.ttl : 0);
    setEditorOpen(true);
  };

  const handleSaveKey = async (e: React.FormEvent) => {
    e.preventDefault();
    const k = nkKey.trim();
    if (!k) return;
    setSavingKey(true);
    try {
      await inspect("set", { key: k, value: nkVal, ttl: Number(nkTTL || 0) });
      setEditorOpen(false);
      onToast(`Saved ${k}`);
      await loadKeys();
      await selectKey(k);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setSavingKey(false);
    }
  };

  const handleDeleteKey = async () => {
    if (!selectedKey) return;
    try {
      await inspect("del", { key: selectedKey });
      onToast(`Deleted ${selectedKey}`);
      setSelectedKey(null);
      setDetail(null);
      await loadKeys();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleCliSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const cmd = cliInput.trim();
    if (!cmd) return;
    setCliHistory((h) => [...h, cmd]);
    setHistIdx(-1);
    setCliInput("");
    setDockOpen(true);
    try {
      const res = await inspect<RedisExecResult>("exec", { command: cmd });
      const formatted = typeof res.reply === "string" ? res.reply : JSON.stringify(res.reply);
      setCliLog((prev) => [
        ...prev.slice(-60),
        {
          id: Date.now() + Math.random(),
          cmd,
          reply: formatted,
          isErr: res.type === "-",
          elapsedUs: res.elapsed_us,
        },
      ]);
      await loadKeys();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleCliKeyDown = (e: React.KeyboardEvent<HTMLInputElement>) => {
    if (e.key === "ArrowUp" && cliHistory.length) {
      e.preventDefault();
      const next = histIdx === -1 ? cliHistory.length - 1 : Math.max(0, histIdx - 1);
      setHistIdx(next);
      setCliInput(cliHistory[next]);
    } else if (e.key === "ArrowDown" && cliHistory.length) {
      e.preventDefault();
      if (histIdx === -1 || histIdx >= cliHistory.length - 1) {
        setHistIdx(-1);
        setCliInput("");
      } else {
        const next = histIdx + 1;
        setHistIdx(next);
        setCliInput(cliHistory[next]);
      }
    }
  };

  const listItems = useMemo(
    () =>
      keys.map((k) => ({
        id: k.key,
        label: k.key,
        badge: k.type,
        badgeClass: `badge-${k.type}`,
      })),
    [keys],
  );

  const renderDetailValue = () => {
    if (!detail) {
      return (
        <EmptyState
          icon={<KeyRound className="w-4 h-4" />}
          title={keys.length === 0 ? `DB ${db} is empty` : "Select a key to inspect"}
          description={
            keys.length === 0
              ? "Seed sample data, create a string key, or run a Redis command in the bottom console (⌘J)."
              : "Choose any key from the explorer on the left, or press / to filter."
          }
          action={
            keys.length === 0 ? (
              <>
                <Button onClick={() => void handleSeedDemo()}>
                  <Sparkles className="w-3.5 h-3.5" />
                  <span>Seed Demo</span>
                </Button>
                <Button variant="primary" onClick={openNewKeyDrawer}>
                  <Plus className="w-3.5 h-3.5" />
                  <span>New Key</span>
                </Button>
              </>
            ) : undefined
          }
        />
      );
    }

    if (detail.type === "string") {
      return <JsonCodeBlock value={String(detail.value ?? "")} onCopy={onCopy} />;
    }

    if (detail.type === "hash") {
      const entries = Object.entries((detail.value as Record<string, string>) || {});
      return (
        <KeyValueTable
          keyHeader="Field"
          valueHeader="Value"
          rows={entries.map(([k, v]) => ({ key: k, value: v }))}
        />
      );
    }

    if (detail.type === "list") {
      const rows = (detail.value as string[]) || [];
      return (
        <StructuredTable
          columns={[
            { key: "idx", header: "Index", width: "76px", render: (_, i) => i },
            { key: "val", header: "Value", render: (v) => <span className="break-all">{v}</span> },
          ]}
          rows={rows}
          rowKey={(v, i) => `${i}-${v}`}
        />
      );
    }

    if (detail.type === "set") {
      const rows = (detail.value as string[]) || [];
      return (
        <StructuredTable
          columns={[
            {
              key: "member",
              header: "Member",
              render: (v) => <span className="break-all">{v}</span>,
            },
          ]}
          rows={rows}
          rowKey={(v) => v}
        />
      );
    }

    if (detail.type === "zset") {
      const rows = (detail.value as RedisZSetItem[]) || [];
      return (
        <StructuredTable
          columns={[
            {
              key: "rank",
              header: "Rank",
              width: "68px",
              render: (_, i) => <span className="text-muted">{i + 1}</span>,
            },
            {
              key: "member",
              header: "Member",
              render: (it) => <span className="break-all">{it.member}</span>,
            },
            {
              key: "score",
              header: "Score",
              width: "120px",
              align: "right",
              render: (it) => it.score,
            },
          ]}
          rows={rows}
          rowKey={(it) => it.member}
        />
      );
    }

    return <JsonCodeBlock value={detail.value} onCopy={onCopy} />;
  };

  const lastEntry = cliLog[cliLog.length - 1];

  const cliForm = (compact: boolean) => (
    <form
      onSubmit={(e) => void handleCliSubmit(e)}
      className={`flex items-center gap-2 ${
        compact ? "w-full" : "px-3.5 py-2 border-t border-line bg-surface shrink-0"
      }`}
    >
      <span className="font-mono text-ok font-bold text-[12px] shrink-0">redis:{db}&gt;</span>
      <input
        type="text"
        value={cliInput}
        onChange={(e) => setCliInput(e.target.value)}
        onKeyDown={handleCliKeyDown}
        autoComplete="off"
        placeholder="SET hello midbox | ZRANGE leaderboard:latency 0 -1 WITHSCORES"
        className="flex-1 min-w-0 border-0 bg-transparent outline-none font-mono text-[12px] text-ink placeholder:text-faint"
      />
      <Button type="submit" variant={compact ? "default" : "primary"} size="xs">
        Run
      </Button>
    </form>
  );

  const runtimeRows = useMemo(() => {
    const rows: Array<{ key: string; value: string }> = [
      { key: "protocol", value: service.meta.protocol },
      { key: "engine", value: service.meta.engine },
      { key: "endpoint", value: `${service.host}:${service.port}` },
      { key: "data_dir", value: service.data_dir || "-" },
      { key: "uptime", value: formatDuration(service.metrics.uptime_seconds || 0) },
      { key: "error_count", value: String(service.metrics.error_count ?? 0) },
    ];
    for (const [k, v] of Object.entries(service.options ?? {})) {
      const displayVal =
        k === "password"
          ? v
            ? "••••••••"
            : "—"
          : v === "" || v === null || v === undefined
            ? "—"
            : String(v);
      rows.push({
        key: `option.${k}`,
        value: displayVal,
      });
    }
    for (const [k, v] of Object.entries(service.metrics.extra ?? {})) {
      rows.push({
        key: `metric.${k}`,
        value: typeof v === "object" ? JSON.stringify(v) : String(v),
      });
    }
    return rows;
  }, [service]);

  const clientSnippets = useMemo<Record<RedisSnippetLang, { label: string; code: string }>>(() => {
    const addr = `${service.host}:${service.port}`;
    const pwd = String(service.options?.password ?? "");
    const cliAuth = pwd ? ` -a '${pwd.replace(/'/g, "'\\''")}'` : "";
    const uri = pwd ? `redis://:${encodeURIComponent(pwd)}@${addr}/0` : `redis://${addr}/0`;
    return {
      cli: {
        label: "SHELL",
        code: `redis-cli -h ${service.host} -p ${service.port}${cliAuth} PING
redis-cli -h ${service.host} -p ${service.port}${cliAuth} SET greeting "hello midbox"
redis-cli -h ${service.host} -p ${service.port}${cliAuth} GET greeting`,
      },
      go: {
        label: "GO (go-redis)",
        code: `// go get github.com/redis/go-redis/v9
rdb := redis.NewClient(&redis.Options{
\tAddr:     "${addr}",
\tPassword: "${pwd}",
\tDB:       0,
})
ctx := context.Background()
_ = rdb.Set(ctx, "greeting", "hello midbox", 0).Err()
val, _ := rdb.Get(ctx, "greeting").Result()
fmt.Println(val)`,
      },
      python: {
        label: "PYTHON (redis-py)",
        code: `import redis

r = redis.from_url("${uri}", decode_responses=True, protocol=2)
r.set("greeting", "hello midbox")
print(r.get("greeting"))`,
      },
      node: {
        label: "NODE.JS (ioredis)",
        code: `import Redis from "ioredis";

const redis = new Redis("${uri}");
await redis.set("greeting", "hello midbox");
console.log(await redis.get("greeting"));`,
      },
    };
  }, [service.host, service.port, service.options]);

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          { id: "keys", label: "Keys", badge: running ? total : undefined },
          { id: "runtime", label: "Quick Start / Runtime" },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          const next = id as "keys" | "runtime";
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "runtime"}
        contextSlot={
          <select
            aria-label="Redis DB"
            value={db}
            onChange={(e) => setDb(Number(e.target.value))}
            className="field-input font-mono h-7 !py-0 !px-2 text-[12px] shadow-xs"
          >
            {Array.from({ length: 16 }, (_, i) => (
              <option key={i} value={i}>
                DB {i}
              </option>
            ))}
          </select>
        }
        actions={
          <Button size="sm" variant="primary" disabled={!running} onClick={openNewKeyDrawer}>
            <Plus className="w-3.5 h-3.5" />
            <span>New Key</span>
          </Button>
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
        dock={{
          title: `Redis CLI · DB ${db}`,
          summary: lastEntry ? `${lastEntry.cmd} (${lastEntry.elapsedUs} µs)` : undefined,
          open: dockOpen,
          onToggle: () => setDockOpen((o) => !o),
          collapsedBar: cliForm(true),
          children: (
            <>
              <div
                ref={cliOutRef}
                className="flex-1 overflow-y-auto px-3.5 py-2.5 font-mono text-[12px] flex flex-col gap-2 min-h-0"
              >
                {cliLog.length === 0 ? (
                  <div className="text-faint text-[12px]">
                    Type any RESP2 command below (ArrowUp/ArrowDown for history).
                  </div>
                ) : (
                  cliLog.map((entry) => (
                    <div key={entry.id} className="flex flex-col gap-0.5">
                      <div className="text-muted">
                        &gt; {entry.cmd}
                        <span className="text-faint text-[10.5px] ml-2 tnum">
                          {entry.elapsedUs} µs
                        </span>
                      </div>
                      <div
                        className={`whitespace-pre-wrap break-words ${
                          entry.isErr ? "text-err" : "text-ok"
                        }`}
                      >
                        {entry.reply}
                      </div>
                    </div>
                  ))
                )}
              </div>
              {cliForm(false)}
            </>
          ),
        }}
      >
        {activeTab === "keys" ? (
          <SplitBrowser
            filter={pattern}
            filterPlaceholder="Filter (user:*, *)"
            onFilterChange={setPattern}
            onFilterSubmit={(override) => void loadKeys(override)}
            toolbarExtra={
              <IconButton
                subtle
                onClick={() => void loadKeys()}
                title="Refresh keys"
                aria-label="Refresh keys"
              >
                <RefreshCw className="w-3.5 h-3.5" />
              </IconButton>
            }
            countLabel={`${total.toLocaleString()} keys · DB ${db}`}
            items={listItems}
            selectedId={selectedKey}
            emptyText='No keys matched. Seed demo data or run SET below.'
            onSelect={(k) => void selectKey(k)}
            detailHeader={
              <>
                <div className="flex items-center gap-2 min-w-0">
                  <strong className="font-mono text-[13px] font-semibold truncate text-ink">
                    {detail ? detail.key : "Inspector"}
                  </strong>
                  {detail && (
                    <>
                      <span
                        className={`text-[10px] font-mono uppercase px-1.5 py-0.5 rounded-[5px] font-semibold shrink-0 badge-${detail.type}`}
                      >
                        {detail.type}
                      </span>
                      <span className="text-[11px] font-mono px-1.5 py-0.5 rounded-[5px] bg-warn-soft text-warn shrink-0 tnum">
                        {detail.ttl < 0 ? "persistent" : `TTL ${detail.ttl}s`}
                      </span>
                    </>
                  )}
                </div>
                {detail && (
                  <div className="flex items-center gap-1.5 shrink-0">
                    <IconButton
                      subtle
                      onClick={() => onCopy(detail.key)}
                      title="Copy key name"
                      aria-label="Copy key name"
                    >
                      <Copy className="w-3.5 h-3.5" />
                    </IconButton>
                    {detail.type === "string" && (
                      <Button size="sm" onClick={openEditStringDrawer}>
                        <Pencil className="w-3 h-3" />
                        <span>Edit</span>
                      </Button>
                    )}
                    <Button size="sm" variant="danger" onClick={() => void handleDeleteKey()}>
                      <Trash2 className="w-3 h-3" />
                      <span>Delete</span>
                    </Button>
                  </div>
                )}
              </>
            }
            detailBody={renderDetailValue()}
          />
        ) : (
          <div className="flex-1 overflow-y-auto min-h-0">
            <div className="w-full max-w-[960px] mx-auto flex flex-col gap-4 pb-4">
              <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Keys</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {service.metrics.item_count.toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Throughput</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {Math.round(service.metrics.ops_per_sec).toLocaleString()}{" "}
                    <span className="text-[11.5px] font-normal text-muted">ops/s</span>
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Connections</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {service.metrics.connections}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">AOF Storage</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {formatBytes(service.metrics.storage_bytes)}
                  </div>
                </div>
              </div>

              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
                <div>
                  <div className="text-[13.5px] font-semibold text-ink">Maintenance Actions</div>
                  <div className="text-[12px] text-muted mt-0.5">
                    Seed sample data structures or atomically compact the append-only log.
                  </div>
                </div>
                <div className="flex items-center gap-2">
                  <Button
                    size="sm"
                    variant="primary"
                    disabled={!running}
                    title={!running ? "Start Redis first" : undefined}
                    onClick={() => void handleSeedDemo()}
                  >
                    <Sparkles className="w-3.5 h-3.5" />
                    <span>Seed Demo</span>
                  </Button>
                  <Button
                    size="sm"
                    disabled={!running}
                    title={!running ? "Start Redis first" : undefined}
                    onClick={() => void handleCompactAof()}
                  >
                    Compact AOF
                  </Button>
                </div>
              </div>

              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
                <div className="flex items-center justify-between gap-2 flex-wrap">
                  <div>
                    <div className="text-[13.5px] font-semibold text-ink">Client Quick Start</div>
                    <div className="text-[12px] text-muted mt-0.5">
                      Connect standard Redis clients directly to{" "}
                      <span className="font-mono text-ink">
                        {service.host}:{service.port}
                      </span>
                      .
                    </div>
                  </div>
                  <SegmentedTabs
                    items={[
                      { id: "cli", label: "redis-cli" },
                      { id: "go", label: "Go" },
                      { id: "python", label: "Python" },
                      { id: "node", label: "Node.js" },
                    ]}
                    value={snippetLang}
                    onChange={(id) => setSnippetLang(id as RedisSnippetLang)}
                  />
                </div>
                <JsonCodeBlock
                  value={clientSnippets[snippetLang].code}
                  label={clientSnippets[snippetLang].label}
                  onCopy={onCopy}
                />
              </div>

              <KeyValueTable
                keyHeader="Runtime Property"
                valueHeader="Value"
                rows={runtimeRows}
              />
            </div>
          </div>
        )}
      </WorkbenchShell>

      <SlideDrawer
        open={editorOpen}
        title={editingExisting ? "Edit String Key" : "New String Key"}
        subtitle={`DB ${db} · ${service.host}:${service.port}`}
        onClose={() => setEditorOpen(false)}
        footer={
          <>
            <Button onClick={() => setEditorOpen(false)}>Cancel</Button>
            <Button type="submit" form="redis-key-form" variant="primary" disabled={savingKey}>
              {savingKey ? "Saving..." : "Save Key"}
            </Button>
          </>
        }
      >
        <form
          id="redis-key-form"
          onSubmit={(e) => void handleSaveKey(e)}
          className="flex flex-col gap-3.5"
        >
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Key</span>
            <input
              autoFocus={!editingExisting}
              type="text"
              required
              readOnly={editingExisting}
              placeholder="app:feature:flag"
              value={nkKey}
              onChange={(e) => setNkKey(e.target.value)}
              className={`field-input font-mono ${editingExisting ? "opacity-70" : ""}`}
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Value</span>
            <textarea
              autoFocus={editingExisting}
              rows={8}
              placeholder="String or JSON payload"
              value={nkVal}
              onChange={(e) => setNkVal(e.target.value)}
              className="field-input font-mono leading-relaxed"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">
              TTL (seconds, 0 = persistent)
            </span>
            <input
              type="number"
              min={0}
              value={nkTTL}
              onChange={(e) => setNkTTL(Number(e.target.value))}
              className="field-input font-mono"
            />
          </label>
        </form>
      </SlideDrawer>
    </>
  );
}
