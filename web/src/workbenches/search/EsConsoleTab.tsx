import { useMemo } from "react";
import { Search, Sparkles } from "lucide-react";
import { Button, EmptyState } from "@/components/ui";
import {
  JsonCodeBlock,
  QueryStudio,
  StructuredTable,
  type TableColumn,
} from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { esMessages } from "@/i18n/workbenches/es";
import type {
  ConsoleResultTab,
  EsRequestResult,
  FlattenedHitRow,
  HttpMethod,
  QueryPreset,
} from "./types";
import { QUERY_PRESETS, extractHitsMeta, flattenObject } from "./utils";

interface EsConsoleTabProps {
  indicesCount: number;
  method: HttpMethod;
  onMethodChange: (method: HttpMethod) => void;
  reqPath: string;
  onReqPathChange: (path: string) => void;
  reqBody: string;
  onReqBodyChange: (body: string) => void;
  consoleRunning: boolean;
  consoleResult: EsRequestResult | null;
  resultTab: ConsoleResultTab;
  onResultTabChange: (tab: ConsoleResultTab) => void;
  onExecute: () => void;
  onApplyPreset: (preset: QueryPreset) => void;
  onSeedDemo: () => void;
  onCopy: (text: string) => void;
}

export function EsConsoleTab({
  indicesCount,
  method,
  onMethodChange,
  reqPath,
  onReqPathChange,
  reqBody,
  onReqBodyChange,
  consoleRunning,
  consoleResult,
  resultTab,
  onResultTabChange,
  onExecute,
  onApplyPreset,
  onSeedDemo,
  onCopy,
}: EsConsoleTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(esMessages);

  const hitsMeta = useMemo(
    () => extractHitsMeta(consoleResult?.body_json),
    [consoleResult?.body_json],
  );

  const flattenedHitRows = useMemo<FlattenedHitRow[]>(() => {
    return hitsMeta.hits.map((hit) => {
      const flat = hit._source ? flattenObject(hit._source) : {};
      return {
        _index: hit._index,
        _id: hit._id,
        _score: hit._score,
        flat,
      };
    });
  }, [hitsMeta.hits]);

  const hitColumns = useMemo<TableColumn<FlattenedHitRow>[]>(() => {
    if (flattenedHitRows.length === 0) return [];
    const fieldOrder: string[] = [];
    const seen = new Set<string>();
    for (const row of flattenedHitRows) {
      for (const k of Object.keys(row.flat)) {
        if (!seen.has(k)) {
          seen.add(k);
          fieldOrder.push(k);
        }
      }
    }
    const cols: TableColumn<FlattenedHitRow>[] = [
      {
        key: "_index",
        header: "_index",
        render: (r) => <span className="text-muted">{r._index}</span>,
      },
      {
        key: "_id",
        header: "_id",
        render: (r) => <span className="font-semibold text-ink">{r._id}</span>,
      },
      {
        key: "_score",
        header: "_score",
        align: "right",
        width: "84px",
        render: (r) => (
          <span className="text-muted">{r._score !== null ? r._score.toFixed(3) : "-"}</span>
        ),
      },
    ];
    for (const f of fieldOrder.slice(0, 8)) {
      cols.push({
        key: f,
        header: f,
        render: (r) => (
          <span className="block max-w-[260px] truncate" title={r.flat[f] ?? ""}>
            {r.flat[f] ?? "-"}
          </span>
        ),
      });
    }
    return cols;
  }, [flattenedHitRows]);

  const arrayTableRows = useMemo(() => {
    if (!Array.isArray(consoleResult?.body_json)) return [];
    return consoleResult.body_json.filter(
      (item): item is Record<string, unknown> =>
        typeof item === "object" && item !== null && !Array.isArray(item),
    );
  }, [consoleResult?.body_json]);

  const arrayTableColumns = useMemo<TableColumn<Record<string, unknown>>[]>(() => {
    if (arrayTableRows.length === 0) return [];
    const keys = Object.keys(arrayTableRows[0]).slice(0, 10);
    return keys.map((k) => ({
      key: k,
      header: k,
      render: (row) => (
        <span className="block max-w-[220px] truncate">
          {row[k] === null || row[k] === undefined
            ? "-"
            : typeof row[k] === "object"
              ? JSON.stringify(row[k])
              : String(row[k])}
        </span>
      ),
    }));
  }, [arrayTableRows]);

  const consoleResultMeta = useMemo(() => {
    if (!consoleResult) return undefined;
    const parts: string[] = [`HTTP ${consoleResult.status}`];
    if (hitsMeta.took !== undefined) {
      parts.push(wt("meta.took", { ms: hitsMeta.took }));
    } else {
      parts.push(`${consoleResult.elapsed_ms.toFixed(1)} ms`);
    }
    if (hitsMeta.total !== undefined) {
      parts.push(wt("meta.hits", { count: hitsMeta.total.toLocaleString() }));
    }
    return parts.join(" · ");
  }, [consoleResult, hitsMeta, wt]);

  const renderConsoleResultBody = () => {
    if (!consoleResult) {
      return (
        <EmptyState
          icon={<Search className="w-4 h-4" />}
          title={wt("console.emptyTitle")}
          description={wt("console.emptyDesc")}
          action={
            indicesCount === 0 ? (
              <Button onClick={onSeedDemo}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{wt("btn.seedDemoIndex")}</span>
              </Button>
            ) : (
              <Button variant="primary" onClick={onExecute}>
                <span>{wt("btn.runQuery")}</span>
              </Button>
            )
          }
        />
      );
    }

    if (resultTab === "raw") {
      return (
        <div className="flex flex-col gap-3">
          <div className="flex items-center gap-2 flex-wrap text-[11.5px] font-mono">
            <span
              className={`px-2 py-0.5 rounded-[5px] font-semibold ${
                consoleResult.status >= 400
                  ? "bg-err-soft text-err"
                  : "bg-ok-soft text-ok"
              }`}
            >
              HTTP {consoleResult.status}
            </span>
            {Object.entries(consoleResult.headers).map(([k, v]) => (
              <span
                key={k}
                className="px-2 py-0.5 rounded-[5px] bg-subtle border border-line text-muted"
              >
                {k}: {v}
              </span>
            ))}
          </div>
          <JsonCodeBlock value={consoleResult.body} label={wt("label.rawResponse")} onCopy={onCopy} />
        </div>
      );
    }

    if (resultTab === "json") {
      return (
        <JsonCodeBlock
          value={consoleResult.body_json ?? consoleResult.body}
          label={`HTTP ${consoleResult.status}`}
          onCopy={onCopy}
        />
      );
    }

    // Table view
    if (flattenedHitRows.length > 0) {
      return (
        <StructuredTable
          columns={hitColumns}
          rows={flattenedHitRows}
          rowKey={(r, i) => `${r._index}-${r._id}-${i}`}
          emptyText={wt("console.noHits")}
        />
      );
    }

    if (arrayTableRows.length > 0) {
      return (
        <StructuredTable
          columns={arrayTableColumns}
          rows={arrayTableRows}
          rowKey={(_, i) => String(i)}
        />
      );
    }

    return (
      <JsonCodeBlock
        value={consoleResult.body_json ?? consoleResult.body}
        label={wt("label.jsonNoHits")}
        onCopy={onCopy}
      />
    );
  };

  return (
    <div className="flex-1 flex flex-col min-w-0 min-h-0 gap-2.5">
      {/* Preset query chips */}
      <div className="flex items-center justify-between gap-2 flex-wrap shrink-0">
        <div className="flex items-center gap-1.5 flex-wrap">
          {QUERY_PRESETS.map((preset) => (
            <Button
              key={preset.id}
              size="xs"
              variant="default"
              onClick={() => onApplyPreset(preset)}
            >
              {wt(preset.labelKey)}
            </Button>
          ))}
        </div>
        {indicesCount === 0 && (
          <Button size="xs" variant="subtle" onClick={onSeedDemo}>
            <Sparkles className="w-3 h-3" />
            <span>{t("common.seedDemo")}</span>
          </Button>
        )}
      </div>

      <QueryStudio
        title="REST"
        query={reqBody}
        placeholder='{"query": {"match_all": {}}}'
        onQueryChange={onReqBodyChange}
        onRun={onExecute}
        running={consoleRunning}
        editorToolbarExtra={
          <div className="flex items-center gap-1.5 min-w-0">
            <select
              aria-label={wt("aria.httpMethod")}
              value={method}
              onChange={(e) => onMethodChange(e.target.value as HttpMethod)}
              className="field-input font-mono h-7 !py-0 !px-2 text-[11.5px] font-semibold"
            >
              <option value="GET">GET</option>
              <option value="POST">POST</option>
              <option value="PUT">PUT</option>
              <option value="DELETE">DELETE</option>
            </select>
            <input
              aria-label={wt("aria.reqPath")}
              type="text"
              value={reqPath}
              onChange={(e) => onReqPathChange(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter") {
                  e.preventDefault();
                  onExecute();
                }
              }}
              placeholder={wt("console.pathPlaceholder")}
              className="field-input font-mono h-7 !py-0 !px-2.5 text-[12px] w-[200px] sm:w-[290px]"
            />
          </div>
        }
        resultMeta={consoleResultMeta}
        resultTabs={[
          {
            id: "table",
            label: wt("view.table"),
            badge:
              flattenedHitRows.length > 0
                ? flattenedHitRows.length
                : arrayTableRows.length > 0
                  ? arrayTableRows.length
                  : undefined,
          },
          { id: "json", label: "JSON" },
          { id: "raw", label: wt("view.raw") },
        ]}
        activeResultTab={resultTab}
        onResultTabChange={(id) => onResultTabChange(id as ConsoleResultTab)}
        resultActions={
          consoleResult && (
            <span
              className={`text-[11px] font-mono font-semibold px-2 py-0.5 rounded-full tnum ${
                consoleResult.status >= 400
                  ? "bg-err-soft text-err"
                  : "bg-ok-soft text-ok"
              }`}
            >
              {hitsMeta.total !== undefined
                ? wt("console.hitsBadge", {
                    count: hitsMeta.total.toLocaleString(),
                    ms: hitsMeta.took ?? 0,
                  })
                : `HTTP ${consoleResult.status}`}
            </span>
          )
        }
        resultBody={renderConsoleResultBody()}
      />
    </div>
  );
}
