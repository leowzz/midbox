import { useEffect, useMemo, useRef, useState } from "react";
import { CheckCircle2, Code2, Loader2, Play } from "lucide-react";
import { Button, Kbd } from "@/components/ui";
import type { WorkbenchDockConfig } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";
import type { QueryResultView, SqlInspectFn, SqlQueryResult } from "../types";
import { isMutatingCommandTag, resultsToJson } from "../utils";
import { SqlDataGrid } from "./SqlDataGrid";

interface UseQuickSqlDockOptions {
  activeDb: string;
  generationKey: string;
  inspect: SqlInspectFn;
  onOpenInQuery: (sql: string, db: string) => void;
  onMutated: () => Promise<void>;
  onToast: (msg: string, isError?: boolean) => void;
}

const QUICK_SQL_ROW_LIMIT = 100;
const MAX_DOCK_HISTORY = 30;

export function useQuickSqlDock({
  activeDb,
  generationKey,
  inspect,
  onOpenInQuery,
  onMutated,
  onToast,
}: UseQuickSqlDockOptions): WorkbenchDockConfig {
  const { t } = useI18n();
  const wt = useScopedT(sqlMessages);

  const [dockOpen, setDockOpen] = useState(false);
  const [sql, setSql] = useState("");
  const [executing, setExecuting] = useState(false);
  const [result, setResult] = useState<SqlQueryResult | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [lastSql, setLastSql] = useState("");
  const [viewMode, setViewMode] = useState<QueryResultView>("table");
  const [history, setHistory] = useState<string[]>([]);
  const [histIdx, setHistIdx] = useState(-1);

  const reqRef = useRef(0);

  useEffect(() => {
    reqRef.current += 1;
    setResult(null);
    setError(null);
    setLastSql("");
    setExecuting(false);
  }, [generationKey]);

  const executeSql = async (rawSql?: string) => {
    const trimmed = (rawSql ?? sql).trim();
    if (!trimmed || executing) return;

    const reqId = ++reqRef.current;
    setDockOpen(true);
    setExecuting(true);
    setError(null);
    setHistIdx(-1);
    setHistory((prev) => {
      if (prev[prev.length - 1] === trimmed) return prev;
      return [...prev.slice(-(MAX_DOCK_HISTORY - 1)), trimmed];
    });

    try {
      const res = await inspect<SqlQueryResult>("query", {
        database: activeDb,
        sql: trimmed,
        limit: QUICK_SQL_ROW_LIMIT,
      });
      if (reqId !== reqRef.current) return;
      setResult(res);
      setLastSql(trimmed);
      if (isMutatingCommandTag(res.command_tag)) {
        await onMutated();
      }
    } catch (err) {
      if (reqId !== reqRef.current) return;
      const msg = err instanceof Error ? err.message : String(err);
      setResult(null);
      setError(msg);
      setLastSql(trimmed);
      onToast(msg, true);
    } finally {
      if (reqId === reqRef.current) {
        setExecuting(false);
      }
    }
  };

  const handleCollapsedSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    void executeSql();
  };

  const handleCollapsedKeyDown = (e: React.KeyboardEvent<HTMLInputElement>) => {
    if (e.key === "ArrowUp" && history.length > 0) {
      e.preventDefault();
      const next = histIdx === -1 ? history.length - 1 : Math.max(0, histIdx - 1);
      setHistIdx(next);
      setSql(history[next]);
    } else if (e.key === "ArrowDown" && history.length > 0) {
      e.preventDefault();
      if (histIdx === -1 || histIdx >= history.length - 1) {
        setHistIdx(-1);
        setSql("");
      } else {
        const next = histIdx + 1;
        setHistIdx(next);
        setSql(history[next]);
      }
    }
  };

  const handleScratchKeyDown = (e: React.KeyboardEvent<HTMLTextAreaElement>) => {
    if ((e.metaKey || e.ctrlKey) && e.key === "Enter") {
      e.preventDefault();
      void executeSql();
    }
  };

  const hasTabular = Boolean(result && result.columns && result.columns.length > 0);
  const jsonText = useMemo(() => {
    if (!result || !hasTabular) return "";
    return resultsToJson(result.columns, result.rows || []);
  }, [hasTabular, result]);

  const resultSummary = result
    ? `${wt("query.resultMeta", {
        rows: (result.row_count ?? result.rows?.length ?? 0).toLocaleString(),
        tag: result.command_tag || "OK",
        ms: result.duration_ms ?? 0,
      })}${result.truncated ? ` · ${wt("query.truncatedBadge")}` : ""}`
    : error
      ? "ERR"
      : undefined;

  const openQueryTarget = sql.trim() || lastSql;

  return {
    title: wt("dock.title", { db: activeDb }),
    summary: resultSummary,
    open: dockOpen,
    defaultHeight: 260,
    onToggle: () => setDockOpen((o) => !o),
    collapsedBar: (
      <form onSubmit={handleCollapsedSubmit} className="flex items-center gap-2 w-full">
        <span className="font-mono text-muted text-[11.5px] font-semibold shrink-0">
          db: {activeDb}&gt;
        </span>
        <input
          type="text"
          data-dock-focus
          value={sql}
          onChange={(e) => setSql(e.target.value)}
          onKeyDown={handleCollapsedKeyDown}
          autoComplete="off"
          placeholder={wt("dock.placeholder")}
          className="flex-1 min-w-0 border-0 bg-transparent outline-none font-mono text-[12px] text-ink placeholder:text-faint"
        />
        <Button
          type="submit"
          variant="default"
          size="xs"
          disabled={executing || !sql.trim()}
        >
          {executing ? (
            <Loader2 className="w-3 h-3 animate-spin" />
          ) : (
            <Play className="w-3 h-3 fill-current" />
          )}
          <span>{executing ? t("common.running") : t("common.run")}</span>
        </Button>
      </form>
    ),
    children: (
      <>
        <div className="flex-1 min-h-0 overflow-auto px-3.5 py-2 flex flex-col gap-2">
          {error ? (
            <div className="text-[12px] font-mono text-err bg-err-soft px-3 py-2 rounded-[6px] whitespace-pre-wrap break-words">
              {error}
            </div>
          ) : !result ? (
            <div className="text-faint font-mono text-[12px]">
              {wt("dock.hint", { db: activeDb })}
            </div>
          ) : !hasTabular ? (
            <div className="flex items-center gap-2 px-3 py-2 rounded-[7px] bg-surface border border-line text-[12px] font-mono">
              <CheckCircle2 className="w-3.5 h-3.5 text-ok shrink-0" />
              <span className="text-ink font-medium">{wt("query.commandOkTitle")}</span>
              <span className="text-muted tnum">
                {wt("query.commandOkMeta", {
                  tag: result.command_tag || "OK",
                  rows: result.row_count ?? 0,
                  ms: result.duration_ms ?? 0,
                })}
              </span>
            </div>
          ) : (
            <>
              <div className="flex items-center justify-between gap-2 shrink-0 flex-wrap">
                <span className="text-[11px] font-mono text-muted tnum">{resultSummary}</span>
                <div className="inline-flex items-center gap-1">
                  <Button
                    size="xs"
                    variant={viewMode === "table" ? "default" : "subtle"}
                    onClick={() => setViewMode("table")}
                  >
                    {wt("dock.tableView")}
                  </Button>
                  <Button
                    size="xs"
                    variant={viewMode === "json" ? "default" : "subtle"}
                    onClick={() => setViewMode("json")}
                  >
                    {wt("dock.jsonView")}
                  </Button>
                </div>
              </div>
              {viewMode === "table" ? (
                <div className="flex-1 min-h-0 overflow-auto">
                  <SqlDataGrid
                    columns={result.columns}
                    rows={result.rows || []}
                    emptyText={wt("query.zeroRows")}
                  />
                </div>
              ) : (
                <pre className="m-0 flex-1 min-h-0 overflow-auto bg-surface border border-line rounded-[7px] px-3 py-2 font-mono text-[11.5px] text-ink whitespace-pre-wrap break-words">
                  {jsonText}
                </pre>
              )}
            </>
          )}
        </div>

        <div className="px-3.5 py-2 border-t border-line bg-surface shrink-0 flex items-start gap-2">
          <span className="font-mono text-muted text-[11.5px] font-semibold shrink-0 pt-1.5">
            db: {activeDb}&gt;
          </span>
          <textarea
            data-dock-focus
            rows={2}
            value={sql}
            onChange={(e) => setSql(e.target.value)}
            onKeyDown={handleScratchKeyDown}
            placeholder={wt("dock.scratchPlaceholder")}
            className="flex-1 min-w-0 field-input font-mono text-[12px] !py-1.5 leading-snug resize-none"
          />
          <div className="flex flex-col gap-1.5 shrink-0">
            <Button
              size="xs"
              variant="primary"
              disabled={executing || !sql.trim()}
              onClick={() => void executeSql()}
            >
              {executing ? (
                <Loader2 className="w-3 h-3 animate-spin" />
              ) : (
                <Play className="w-3 h-3 fill-current" />
              )}
              <span>{executing ? t("common.running") : t("common.run")}</span>
              {!executing && <Kbd className="!bg-white/15 !border-white/25 !text-accent-fg">⌘↵</Kbd>}
            </Button>
            <Button
              size="xs"
              disabled={!openQueryTarget}
              onClick={() => {
                if (openQueryTarget) {
                  onOpenInQuery(openQueryTarget, activeDb);
                }
              }}
            >
              <Code2 className="w-3 h-3" />
              <span>{wt("dock.openInQuery")}</span>
            </Button>
          </div>
        </div>
      </>
    ),
  };
}
