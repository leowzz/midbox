import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Copy, Database, KeyRound, Pencil, Plus, RefreshCw, Sparkles, Trash2 } from "lucide-react";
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
import { useI18n, useScopedT } from "@/i18n";
import { redisMessages } from "@/i18n/workbenches/redis";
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
  const { t } = useI18n();
  const wt = useScopedT(redisMessages);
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
      onToast(wt("toast.demoSeeded"));
      await onRefresh();
      await loadKeys();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleCompactAof = async () => {
    try {
      const res = await inspect<RedisRewriteResult>("rewrite");
      onToast(wt("toast.aofCompacted", { size: formatBytes(res.size_bytes || 0) }));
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
      onToast(wt("toast.keySaved", { key: k }));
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
      onToast(wt("toast.keyDeleted", { key: selectedKey }));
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
          title={keys.length === 0 ? wt("empty.dbEmpty", { db }) : wt("empty.selectKey")}
          description={keys.length === 0 ? wt("empty.dbEmptyDesc") : wt("empty.selectKeyDesc")}
          action={
            keys.length === 0 ? (
              <>
                <Button onClick={() => void handleSeedDemo()}>
                  <Sparkles className="w-3.5 h-3.5" />
                  <span>{t("common.seedDemo")}</span>
                </Button>
                <Button variant="primary" onClick={openNewKeyDrawer}>
                  <Plus className="w-3.5 h-3.5" />
                  <span>{wt("btn.newKey")}</span>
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
          keyHeader={t("common.field")}
          valueHeader={t("common.value")}
          rows={entries.map(([k, v]) => ({ key: k, value: v }))}
        />
      );
    }

    if (detail.type === "list") {
      const rows = (detail.value as string[]) || [];
      return (
        <StructuredTable
          columns={[
            { key: "idx", header: wt("col.index"), width: "76px", render: (_, i) => i },
            {
              key: "val",
              header: t("common.value"),
              render: (v) => <span className="break-all">{v}</span>,
            },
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
              header: wt("col.member"),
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
              header: wt("col.rank"),
              width: "68px",
              render: (_, i) => <span className="text-muted">{i + 1}</span>,
            },
            {
              key: "member",
              header: wt("col.member"),
              render: (it) => <span className="break-all">{it.member}</span>,
            },
            {
              key: "score",
              header: wt("col.score"),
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
        {t("common.run")}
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
          { id: "keys", label: wt("tab.keys"), badge: running ? total : undefined },
          { id: "runtime", label: t("common.quickStartRuntime") },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          const next = id as "keys" | "runtime";
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "runtime"}
        contextSlot={
          activeTab === "keys" ? (
            <div className="flex items-center gap-1.5">
              <Database className="w-3.5 h-3.5 text-muted shrink-0" />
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
            </div>
          ) : undefined
        }
        actions={
          activeTab === "keys" ? (
            <>
              <Button size="sm" disabled={!running} onClick={() => void handleSeedDemo()}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{t("common.seedDemo")}</span>
              </Button>
              <Button size="sm" variant="primary" disabled={!running} onClick={openNewKeyDrawer}>
                <Plus className="w-3.5 h-3.5" />
                <span>{wt("btn.newKey")}</span>
              </Button>
            </>
          ) : undefined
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
                  <div className="text-faint text-[12px]">{wt("cli.hint")}</div>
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
            filterPlaceholder={wt("filter.placeholder")}
            onFilterChange={setPattern}
            onFilterSubmit={(override) => void loadKeys(override)}
            toolbarExtra={
              <IconButton
                subtle
                onClick={() => void loadKeys()}
                title={wt("filter.refreshKeys")}
                aria-label={wt("filter.refreshKeys")}
              >
                <RefreshCw className="w-3.5 h-3.5" />
              </IconButton>
            }
            countLabel={wt("filter.countLabel", { total: total.toLocaleString(), db })}
            items={listItems}
            selectedId={selectedKey}
            emptyText={wt("filter.empty")}
            onSelect={(k) => void selectKey(k)}
            detailHeader={
              <>
                <div className="flex items-center gap-2 min-w-0">
                  <strong className="font-mono text-[13px] font-semibold truncate text-ink">
                    {detail ? detail.key : t("common.inspector")}
                  </strong>
                  {detail && (
                    <>
                      <span
                        className={`text-[10px] font-mono uppercase px-1.5 py-0.5 rounded-[5px] font-semibold shrink-0 badge-${detail.type}`}
                      >
                        {detail.type}
                      </span>
                      <span className="text-[11px] font-mono px-1.5 py-0.5 rounded-[5px] bg-warn-soft text-warn shrink-0 tnum">
                        {detail.ttl < 0 ? wt("detail.persistent") : `TTL ${detail.ttl}s`}
                      </span>
                    </>
                  )}
                </div>
                {detail && (
                  <div className="flex items-center gap-1.5 shrink-0">
                    <IconButton
                      subtle
                      onClick={() => onCopy(detail.key)}
                      title={wt("detail.copyKey")}
                      aria-label={wt("detail.copyKey")}
                    >
                      <Copy className="w-3.5 h-3.5" />
                    </IconButton>
                    {detail.type === "string" && (
                      <Button size="sm" onClick={openEditStringDrawer}>
                        <Pencil className="w-3 h-3" />
                        <span>{t("common.edit")}</span>
                      </Button>
                    )}
                    <Button size="sm" variant="danger" onClick={() => void handleDeleteKey()}>
                      <Trash2 className="w-3 h-3" />
                      <span>{t("common.delete")}</span>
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
                  <div className="text-[11.5px] text-muted">{wt("metric.keys")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {service.metrics.item_count.toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{t("common.throughput")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {Math.round(service.metrics.ops_per_sec).toLocaleString()}{" "}
                    <span className="text-[11.5px] font-normal text-muted">ops/s</span>
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{t("common.connections")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {service.metrics.connections}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{wt("metric.aofStorage")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {formatBytes(service.metrics.storage_bytes)}
                  </div>
                </div>
              </div>

              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
                <div>
                  <div className="text-[13.5px] font-semibold text-ink">{wt("maint.title")}</div>
                  <div className="text-[12px] text-muted mt-0.5">{wt("maint.desc")}</div>
                </div>
                <div className="flex items-center gap-2">
                  <Button
                    size="sm"
                    variant="primary"
                    disabled={!running}
                    title={!running ? wt("maint.startFirst") : undefined}
                    onClick={() => void handleSeedDemo()}
                  >
                    <Sparkles className="w-3.5 h-3.5" />
                    <span>{t("common.seedDemo")}</span>
                  </Button>
                  <Button
                    size="sm"
                    disabled={!running}
                    title={!running ? wt("maint.startFirst") : undefined}
                    onClick={() => void handleCompactAof()}
                  >
                    {wt("maint.compactAof")}
                  </Button>
                </div>
              </div>

              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
                <div className="flex items-center justify-between gap-2 flex-wrap">
                  <div>
                    <div className="text-[13.5px] font-semibold text-ink">
                      {wt("quickstart.title")}
                    </div>
                    <div className="text-[12px] text-muted mt-0.5">
                      {wt("quickstart.descPrefix")}
                      <span className="font-mono text-ink">
                        {service.host}:{service.port}
                      </span>
                      {wt("quickstart.descSuffix")}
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
                keyHeader={wt("runtime.property")}
                valueHeader={t("common.value")}
                rows={runtimeRows}
              />
            </div>
          </div>
        )}
      </WorkbenchShell>

      <SlideDrawer
        open={editorOpen}
        title={editingExisting ? wt("drawer.editTitle") : wt("drawer.newTitle")}
        subtitle={`DB ${db} · ${service.host}:${service.port}`}
        onClose={() => setEditorOpen(false)}
        footer={
          <>
            <Button onClick={() => setEditorOpen(false)}>{t("common.cancel")}</Button>
            <Button type="submit" form="redis-key-form" variant="primary" disabled={savingKey}>
              {savingKey ? t("common.saving") : wt("drawer.saveKey")}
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
            <span className="text-[12px] font-medium text-muted">{t("common.key")}</span>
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
            <span className="text-[12px] font-medium text-muted">{t("common.value")}</span>
            <textarea
              autoFocus={editingExisting}
              rows={8}
              placeholder={wt("drawer.valuePlaceholder")}
              value={nkVal}
              onChange={(e) => setNkVal(e.target.value)}
              className="field-input font-mono leading-relaxed"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("drawer.ttlLabel")}</span>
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
