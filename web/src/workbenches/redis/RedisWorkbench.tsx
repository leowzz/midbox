import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { api, formatBytes } from "@/api/client";
import type {
  RedisExecResult,
  RedisKeyDetail,
  RedisKeyEntry,
  RedisKeysResult,
  RedisRewriteResult,
  RedisZSetItem,
} from "@/api/types";
import { AddrChip, Button, Modal, StatusPill } from "@/components/ui";
import { KeyInspectorLayout } from "@/components/workbench/KeyInspectorLayout";
import type { WorkbenchProps } from "@/workbenches/registry";

interface CliEntry {
  id: number;
  cmd: string;
  reply: string;
  isErr: boolean;
  elapsedUs: number;
}

export default function RedisWorkbench({
  project,
  service,
  onCopy,
  onToast,
  onRefresh,
  onServiceAction,
}: WorkbenchProps) {
  const [db, setDb] = useState(0);
  const [pattern, setPattern] = useState("*");
  const [total, setTotal] = useState(0);
  const [keys, setKeys] = useState<RedisKeyEntry[]>([]);
  const [selectedKey, setSelectedKey] = useState<string | null>(null);
  const [detail, setDetail] = useState<RedisKeyDetail | null>(null);

  const [cliInput, setCliInput] = useState("");
  const [cliLog, setCliLog] = useState<CliEntry[]>([]);
  const [cliHistory, setCliHistory] = useState<string[]>([]);
  const [histIdx, setHistIdx] = useState(-1);
  const cliOutRef = useRef<HTMLDivElement | null>(null);

  const [newKeyOpen, setNewKeyOpen] = useState(false);
  const [nkKey, setNkKey] = useState("");
  const [nkVal, setNkVal] = useState("");
  const [nkTTL, setNkTTL] = useState(0);

  const running = service.state === "running";
  const addr = `${service.host}:${service.port}`;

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
  }, [cliLog]);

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

  const handleSaveKey = async (e: React.FormEvent) => {
    e.preventDefault();
    const k = nkKey.trim();
    if (!k) return;
    try {
      await inspect("set", { key: k, value: nkVal, ttl: Number(nkTTL || 0) });
      setNewKeyOpen(false);
      setNkKey("");
      setNkVal("");
      setNkTTL(0);
      onToast(`Saved ${k}`);
      await loadKeys();
      await selectKey(k);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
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
    try {
      const res = await inspect<RedisExecResult>("exec", { command: cmd });
      const formatted = typeof res.reply === "string" ? res.reply : JSON.stringify(res.reply);
      setCliLog((prev) => [
        ...prev.slice(-40),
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
        <div className="text-faint text-[13px] py-6 px-1.5">
          Select any key on the left or run a Redis command below.
        </div>
      );
    }
    if (detail.type === "string") {
      let formatted = String(detail.value ?? "");
      try {
        formatted = JSON.stringify(JSON.parse(formatted), null, 2);
      } catch {
        // plain string
      }
      return (
        <pre className="m-0 px-3.5 py-3 bg-code border border-line rounded-[8px] font-mono text-[12.5px] leading-[1.55] whitespace-pre-wrap break-words">
          {formatted}
        </pre>
      );
    }
    if (detail.type === "hash") {
      const entries = Object.entries((detail.value as Record<string, string>) || {});
      return (
        <table className="w-full border-collapse font-mono text-[12.5px]">
          <thead>
            <tr>
              <th className="text-left px-2.5 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                Field
              </th>
              <th className="text-left px-2.5 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                Value
              </th>
            </tr>
          </thead>
          <tbody>
            {entries.map(([k, v]) => (
              <tr key={k}>
                <td className="px-2.5 py-2 border-b border-line align-top">{k}</td>
                <td className="px-2.5 py-2 border-b border-line align-top break-all">{v}</td>
              </tr>
            ))}
          </tbody>
        </table>
      );
    }
    if (detail.type === "list") {
      const rows = (detail.value as string[]) || [];
      return (
        <table className="w-full border-collapse font-mono text-[12.5px]">
          <thead>
            <tr>
              <th className="text-left px-2.5 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em] w-20">
                Index
              </th>
              <th className="text-left px-2.5 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                Value
              </th>
            </tr>
          </thead>
          <tbody>
            {rows.map((v, i) => (
              <tr key={`${i}-${v}`}>
                <td className="px-2.5 py-2 border-b border-line text-muted">{i}</td>
                <td className="px-2.5 py-2 border-b border-line break-all">{v}</td>
              </tr>
            ))}
          </tbody>
        </table>
      );
    }
    if (detail.type === "set") {
      const rows = (detail.value as string[]) || [];
      return (
        <table className="w-full border-collapse font-mono text-[12.5px]">
          <thead>
            <tr>
              <th className="text-left px-2.5 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                Member
              </th>
            </tr>
          </thead>
          <tbody>
            {rows.map((v) => (
              <tr key={v}>
                <td className="px-2.5 py-2 border-b border-line break-all">{v}</td>
              </tr>
            ))}
          </tbody>
        </table>
      );
    }
    if (detail.type === "zset") {
      const rows = (detail.value as RedisZSetItem[]) || [];
      return (
        <table className="w-full border-collapse font-mono text-[12.5px]">
          <thead>
            <tr>
              <th className="text-left px-2.5 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em] w-16">
                Rank
              </th>
              <th className="text-left px-2.5 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                Member
              </th>
              <th className="text-left px-2.5 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em] w-28">
                Score
              </th>
            </tr>
          </thead>
          <tbody>
            {rows.map((it, i) => (
              <tr key={it.member}>
                <td className="px-2.5 py-2 border-b border-line text-muted">{i + 1}</td>
                <td className="px-2.5 py-2 border-b border-line break-all">{it.member}</td>
                <td className="px-2.5 py-2 border-b border-line tnum">{it.score}</td>
              </tr>
            ))}
          </tbody>
        </table>
      );
    }
    return (
      <pre className="m-0 px-3.5 py-3 bg-code border border-line rounded-[8px] font-mono text-[12.5px] whitespace-pre-wrap">
        {JSON.stringify(detail.value, null, 2)}
      </pre>
    );
  };

  return (
    <div className="flex-1 flex flex-col gap-4 px-4 py-4 md:px-7 md:py-[22px] overflow-y-auto md:overflow-hidden min-h-0">
      <div className="flex items-center justify-between gap-3 flex-wrap">
        <div className="flex items-center gap-2 flex-wrap">
          <h1 className="m-0 text-[20px] font-semibold tracking-[-0.025em]">Redis</h1>
          <StatusPill state={service.state} />
          <AddrChip addr={addr} onCopy={onCopy} />
        </div>
        <div className="flex items-center gap-2 flex-wrap">
          <select
            aria-label="Redis DB"
            value={db}
            onChange={(e) => setDb(Number(e.target.value))}
            className="field-input font-mono h-8 !py-0 !px-2.5 text-[12px] shadow-xs"
          >
            {Array.from({ length: 16 }, (_, i) => (
              <option key={i} value={i}>
                DB {i}
              </option>
            ))}
          </select>
          <Button onClick={handleSeedDemo} disabled={!running}>
            Seed Demo
          </Button>
          <Button onClick={handleCompactAof} disabled={!running}>
            Compact AOF
          </Button>
          <Button
            variant="primary"
            disabled={!running}
            onClick={() => {
              setNkKey("");
              setNkVal("");
              setNkTTL(0);
              setNewKeyOpen(true);
            }}
          >
            + New Key
          </Button>
        </div>
      </div>

      {!running ? (
        <div className="bg-surface border border-line rounded-[12px] p-6 flex items-center justify-between gap-4 shadow-sm flex-wrap">
          <div>
            <strong className="block text-[15px] mb-0.5">Redis is stopped</strong>
            <p className="m-0 text-muted text-[13px]">
              Start the embedded Redis service in this workspace to inspect keys and run commands.
            </p>
          </div>
          <Button variant="primary" onClick={() => onServiceAction("redis", "start")}>
            Start Redis
          </Button>
        </div>
      ) : (
        <KeyInspectorLayout
          filter={pattern}
          filterPlaceholder="Filter (user:*, *)"
          onFilterChange={setPattern}
          onFilterSubmit={() => void loadKeys()}
          countLabel={`${total} keys · DB ${db}`}
          items={listItems}
          selectedId={selectedKey}
          emptyText='No keys matched. Click "Seed Demo" or run SET below.'
          onSelect={(k) => void selectKey(k)}
          detailHeader={
            <>
              <div className="flex items-center gap-2 min-w-0">
                <strong className="font-mono text-[13px] font-semibold truncate">
                  {detail ? detail.key : "Select a key"}
                </strong>
                {detail && (
                  <>
                    <span
                      className={`text-[10px] font-mono uppercase px-1.5 py-0.5 rounded-[5px] font-semibold shrink-0 badge-${detail.type}`}
                    >
                      {detail.type}
                    </span>
                    <span className="text-[11px] font-mono px-1.5 py-0.5 rounded-[5px] bg-warn-soft text-warn shrink-0">
                      {detail.ttl < 0 ? "persistent" : `TTL ${detail.ttl}s`}
                    </span>
                  </>
                )}
              </div>
              {detail && (
                <Button size="sm" variant="danger" onClick={() => void handleDeleteKey()}>
                  Delete
                </Button>
              )}
            </>
          }
          detailBody={renderDetailValue()}
          detailFooter={
            <div className="border-t border-line bg-code flex flex-col">
              {cliLog.length > 0 && (
                <div
                  ref={cliOutRef}
                  className="max-h-[150px] overflow-y-auto px-3.5 py-2.5 font-mono text-[12px] flex flex-col gap-1.5"
                >
                  {cliLog.map((entry) => (
                    <div key={entry.id} className="flex flex-col gap-0.5">
                      <div className="text-muted">
                        &gt; {entry.cmd}
                        <span className="text-faint text-[10.5px] ml-2">{entry.elapsedUs} µs</span>
                      </div>
                      <div
                        className={`whitespace-pre-wrap break-words ${
                          entry.isErr ? "text-err" : "text-ok"
                        }`}
                      >
                        {entry.reply}
                      </div>
                    </div>
                  ))}
                </div>
              )}
              <form
                onSubmit={(e) => void handleCliSubmit(e)}
                className="flex items-center gap-2 px-3 py-2 border-t border-line bg-surface"
              >
                <span className="font-mono text-ok font-bold text-[12.5px]">redis&gt;</span>
                <input
                  type="text"
                  value={cliInput}
                  onChange={(e) => setCliInput(e.target.value)}
                  onKeyDown={(e) => {
                    if (e.key === "ArrowUp" && cliHistory.length) {
                      e.preventDefault();
                      const next =
                        histIdx === -1 ? cliHistory.length - 1 : Math.max(0, histIdx - 1);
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
                  }}
                  autoComplete="off"
                  placeholder="SET hello midbox | ZRANGE leaderboard:latency 0 -1 WITHSCORES"
                  className="flex-1 min-w-0 border-0 bg-transparent outline-none font-mono text-[12.5px] text-ink placeholder:text-faint"
                />
                <Button type="submit" variant="primary" size="sm">
                  Run
                </Button>
              </form>
            </div>
          }
        />
      )}

      <Modal open={newKeyOpen} title="Set String Key" onClose={() => setNewKeyOpen(false)}>
        <form onSubmit={(e) => void handleSaveKey(e)} className="p-[18px] flex flex-col gap-3.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Key</span>
            <input
              autoFocus
              type="text"
              required
              placeholder="app:feature:flag"
              value={nkKey}
              onChange={(e) => setNkKey(e.target.value)}
              className="field-input font-mono"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Value</span>
            <textarea
              rows={4}
              placeholder="String or JSON payload"
              value={nkVal}
              onChange={(e) => setNkVal(e.target.value)}
              className="field-input font-mono"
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
          <div className="flex justify-end gap-2 mt-1">
            <Button onClick={() => setNewKeyOpen(false)}>Cancel</Button>
            <Button type="submit" variant="primary">
              Save Key
            </Button>
          </div>
        </form>
      </Modal>
    </div>
  );
}
