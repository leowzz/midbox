import { useEffect, useMemo, useState } from "react";
import { CheckCircle2, Clock, Copy, History, Table2, Trash2 } from "lucide-react";
import { Button, EmptyState } from "@/components/ui";
import { JsonCodeBlock, QueryStudio } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";
import type {
  QueryHistoryEntry,
  QueryResultView,
  SqlDatabaseEntry,
  SqlInspectFn,
  SqlQueryResult,
} from "../types";
import {
  SQL_SNIPPET_PRESETS,
  formatSnapshotTime,
  isMutatingCommandTag,
  resultsToCsv,
  resultsToJson,
  rowToObject,
} from "../utils";
import { SqlRowDetailDrawer } from "./SchemaAndModals";
import { SqlDataGrid } from "./SqlDataGrid";

interface QueryTabProps {
  activeDb: string;
  databases: SqlDatabaseEntry[];
  sqlText: string;
  onSqlTextChange: (sql: string) => void;
  inspect: SqlInspectFn;
  onSchemaMaybeChanged: () => void;
  onToast: (msg: string, isError?: boolean) => void;
  onCopy: (text: string) => void;
}

const MAX_HISTORY = 30;
const LIMIT_OPTIONS = [100, 500, 1000];

export function QueryTab({
  activeDb,
  databases,
  sqlText,
  onSqlTextChange,
  inspect,
  onSchemaMaybeChanged,
  onToast,
  onCopy,
}: QueryTabProps) {
  const { locale } = useI18n();
  const wt = useScopedT(sqlMessages);

  const [queryDb, setQueryDb] = useState(activeDb);
  const [rowLimit, setRowLimit] = useState(500);
  const [executing, setExecuting] = useState(false);
  const [result, setResult] = useState<SqlQueryResult | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [resultView, setResultView] = useState<QueryResultView>("table");
  const [historyOpen, setHistoryOpen] = useState(false);
  const [history, setHistory] = useState<QueryHistoryEntry[]>([]);
  const [inspectedRow, setInspectedRow] = useState<unknown[] | null>(null);

  useEffect(() => {
    if (activeDb) {
      setQueryDb(activeDb);
    }
  }, [activeDb]);

  const dbOptions = useMemo(() => {
    const names = new Set<string>();
    if (activeDb) names.add(activeDb);
    if (queryDb) names.add(queryDb);
    for (const d of databases) names.add(d.name);
    return Array.from(names).sort();
  }, [activeDb, databases, queryDb]);

  const handleRun = async () => {
    const trimmed = sqlText.trim();
    if (!trimmed || executing) return;
    setExecuting(true);
    setError(null);
    setInspectedRow(null);
    const targetDb = queryDb || activeDb;
    const entryId = `${Date.now()}-${Math.random().toString(36).slice(2, 7)}`;
    const nowIso = new Date().toISOString();

    try {
      const res = await inspect<SqlQueryResult>("query", {
        database: targetDb,
        sql: trimmed,
        limit: rowLimit,
      });
      setResult(res);
      setHistory((prev) =>
        [
          {
            id: entryId,
            database: targetDb,
            sql: trimmed,
            timestamp: nowIso,
            duration_ms: res.duration_ms,
            row_count: res.row_count,
            command_tag: res.command_tag,
          },
          ...prev,
        ].slice(0, MAX_HISTORY),
      );
      if (isMutatingCommandTag(res.command_tag)) {
        onSchemaMaybeChanged();
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      setError(msg);
      setHistory((prev) =>
        [
          {
            id: entryId,
            database: targetDb,
            sql: trimmed,
            timestamp: nowIso,
            error: msg,
          },
          ...prev,
        ].slice(0, MAX_HISTORY),
      );
      onToast(msg, true);
    } finally {
      setExecuting(false);
    }
  };

  const jsonObjects = useMemo(() => {
    if (!result || !result.columns || result.columns.length === 0) return [];
    return (result.rows || []).map((row) => rowToObject(result.columns, row));
  }, [result]);

  const hasTabular = Boolean(result && result.columns && result.columns.length > 0);

  const resultMeta = result
    ? `${wt("query.resultMeta", {
        rows: (result.row_count ?? result.rows?.length ?? 0).toLocaleString(),
        tag: result.command_tag || "OK",
        ms: result.duration_ms ?? 0,
      })}${result.truncated ? ` · ${wt("query.truncatedBadge")}` : ""}`
    : undefined;

  return (
    <div className="flex flex-col md:flex-row flex-1 min-w-0 min-h-0 gap-3">
      <div className="flex-1 flex flex-col min-w-0 min-h-0">
        <QueryStudio
          title={wt("query.title")}
          query={sqlText}
          placeholder={wt("query.placeholder")}
          onQueryChange={onSqlTextChange}
          onRun={() => void handleRun()}
          running={executing}
          defaultEditorHeight={210}
          editorToolbarExtra={
            <div className="flex items-center gap-1.5 flex-wrap">
              <select
                aria-label={wt("browser.dbSelectAria")}
                value={queryDb}
                onChange={(e) => setQueryDb(e.target.value)}
                className="field-input font-mono h-6 !py-0 !px-2 text-[11.5px]"
              >
                {dbOptions.map((name) => (
                  <option key={name} value={name}>
                    db: {name}
                  </option>
                ))}
              </select>

              <select
                aria-label={wt("query.limitAria")}
                value={rowLimit}
                onChange={(e) => setRowLimit(Number(e.target.value))}
                className="field-input font-mono h-6 !py-0 !px-2 text-[11.5px]"
              >
                {LIMIT_OPTIONS.map((n) => (
                  <option key={n} value={n}>
                    {wt("query.limitOption", { n })}
                  </option>
                ))}
              </select>

              <div className="hidden lg:flex items-center gap-1 ml-1">
                {SQL_SNIPPET_PRESETS.map((preset) => (
                  <Button
                    key={preset.id}
                    size="xs"
                    variant="subtle"
                    onClick={() => onSqlTextChange(preset.sql)}
                  >
                    {wt(preset.labelKey)}
                  </Button>
                ))}
              </div>

              <Button
                size="xs"
                variant={historyOpen ? "default" : "subtle"}
                onClick={() => setHistoryOpen((v) => !v)}
              >
                <History className="w-3 h-3" />
                <span>{wt("query.historyBtn")}</span>
                {history.length > 0 && (
                  <span className="font-mono text-[10px] px-1 rounded-full bg-subtle text-muted tnum">
                    {history.length}
                  </span>
                )}
              </Button>
            </div>
          }
          resultMeta={resultMeta}
          resultTabs={
            hasTabular
              ? [
                  {
                    id: "table",
                    label: wt("browser.viewData"),
                    badge: result?.rows?.length ?? 0,
                  },
                  { id: "json", label: "JSON" },
                ]
              : undefined
          }
          activeResultTab={resultView}
          onResultTabChange={(v) => setResultView(v as QueryResultView)}
          resultActions={
            hasTabular && result ? (
              <>
                <Button
                  size="xs"
                  onClick={() => {
                    onCopy(resultsToCsv(result.columns, result.rows || []));
                    onToast(wt("toast.csvCopied"));
                  }}
                >
                  <Copy className="w-3 h-3" />
                  <span>{wt("query.copyCsv")}</span>
                </Button>
                <Button
                  size="xs"
                  onClick={() => {
                    onCopy(resultsToJson(result.columns, result.rows || []));
                    onToast(wt("toast.jsonCopied"));
                  }}
                >
                  <Copy className="w-3 h-3" />
                  <span>{wt("query.copyJson")}</span>
                </Button>
              </>
            ) : undefined
          }
          resultBody={
            error ? (
              <div className="text-[12.5px] font-mono text-err bg-err-soft px-3.5 py-3 rounded-[8px] whitespace-pre-wrap break-words">
                {error}
              </div>
            ) : result === null ? (
              <EmptyState
                icon={<Table2 className="w-4 h-4" />}
                title={wt("query.emptyTitle")}
                description={wt("query.emptyDesc")}
              />
            ) : !hasTabular ? (
              <div className="border border-line rounded-[10px] bg-subtle px-4 py-4 flex items-center gap-3">
                <div className="w-8 h-8 rounded-[8px] bg-ok-soft text-ok grid place-items-center shrink-0">
                  <CheckCircle2 className="w-4 h-4" />
                </div>
                <div className="min-w-0">
                  <div className="text-[13px] font-semibold text-ink">
                    {wt("query.commandOkTitle")}
                  </div>
                  <div className="text-[12px] font-mono text-muted mt-0.5 tnum">
                    {wt("query.commandOkMeta", {
                      tag: result.command_tag || "OK",
                      rows: result.row_count ?? 0,
                      ms: result.duration_ms ?? 0,
                    })}
                  </div>
                </div>
              </div>
            ) : resultView === "table" ? (
              <SqlDataGrid
                columns={result.columns}
                rows={result.rows || []}
                onRowClick={(row) => setInspectedRow(row)}
                emptyText={wt("query.zeroRows")}
              />
            ) : (
              <JsonCodeBlock value={jsonObjects} label="JSON" onCopy={onCopy} />
            )
          }
        />
      </div>

      {/* Collapsible Query History Rail */}
      {historyOpen && (
        <aside className="w-full md:w-[300px] shrink-0 bg-surface border border-line rounded-[10px] shadow-xs flex flex-col overflow-hidden min-h-[180px] md:min-h-0">
          <div className="flex items-center justify-between gap-2 px-3 py-2 border-b border-line bg-subtle shrink-0">
            <div className="flex items-center gap-1.5 text-[12px] font-semibold text-ink">
              <Clock className="w-3.5 h-3.5 text-muted" />
              <span>{wt("query.historyTitle")}</span>
            </div>
            {history.length > 0 && (
              <Button size="xs" variant="subtle" onClick={() => setHistory([])}>
                <Trash2 className="w-3 h-3" />
                <span>{wt("query.clearHistory")}</span>
              </Button>
            )}
          </div>
          <div className="flex-1 overflow-y-auto min-h-0 divide-y divide-line/70">
            {history.length === 0 ? (
              <div className="px-3.5 py-6 text-[12px] text-faint text-center">
                {wt("query.historyEmpty")}
              </div>
            ) : (
              history.map((item) => (
                <button
                  key={item.id}
                  type="button"
                  onClick={() => {
                    onSqlTextChange(item.sql);
                    setQueryDb(item.database);
                  }}
                  className="w-full text-left px-3 py-2.5 bg-transparent border-0 hover:bg-hover transition-colors cursor-pointer flex flex-col gap-1"
                >
                  <div className="flex items-center justify-between gap-2 text-[10.5px] font-mono">
                    <span className="text-muted truncate">{item.database}</span>
                    <span className={item.error ? "text-err" : "text-faint tnum"}>
                      {item.error
                        ? "ERR"
                        : `${item.duration_ms ?? 0} ms · ${formatSnapshotTime(item.timestamp, locale)}`}
                    </span>
                  </div>
                  <code className="font-mono text-[11.5px] text-ink line-clamp-2 break-all">
                    {item.sql}
                  </code>
                </button>
              ))
            )}
          </div>
        </aside>
      )}

      <SqlRowDetailDrawer
        open={inspectedRow !== null}
        subtitle={queryDb}
        columns={result?.columns || []}
        row={inspectedRow}
        onClose={() => setInspectedRow(null)}
        onCopy={onCopy}
      />
    </div>
  );
}
