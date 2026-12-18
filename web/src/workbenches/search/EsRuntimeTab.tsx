import { useMemo } from "react";
import { Database, Sparkles } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, SegmentedTabs } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { esMessages } from "@/i18n/workbenches/es";
import type { WorkbenchProps } from "@/workbenches/registry";
import type { SnippetLang } from "./types";
import { buildClientSnippets, formatDuration } from "./utils";

interface EsRuntimeTabProps {
  service: WorkbenchProps["service"];
  endpoint: string;
  running: boolean;
  indicesCount: number;
  snippetLang: SnippetLang;
  onSnippetLangChange: (lang: SnippetLang) => void;
  onSeedDemo: () => void;
  onCompactSnapshot: () => void;
  onCopy: (text: string) => void;
}

export function EsRuntimeTab({
  service,
  endpoint,
  running,
  indicesCount,
  snippetLang,
  onSnippetLangChange,
  onSeedDemo,
  onCompactSnapshot,
  onCopy,
}: EsRuntimeTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(esMessages);

  const clientSnippets = useMemo(() => buildClientSnippets(endpoint), [endpoint]);

  const runtimeRows = useMemo(() => {
    const rows: Array<{ key: string; value: string }> = [
      { key: "protocol", value: service.meta.protocol },
      { key: "engine", value: service.meta.engine },
      { key: "endpoint", value: endpoint },
      { key: "data_dir", value: service.data_dir || "-" },
      { key: "uptime", value: formatDuration(service.metrics.uptime_seconds || 0) },
      { key: "error_count", value: String(service.metrics.error_count ?? 0) },
    ];
    for (const [k, v] of Object.entries(service.options ?? {})) {
      rows.push({ key: `option.${k}`, value: String(v) });
    }
    for (const [k, v] of Object.entries(service.metrics.extra ?? {})) {
      rows.push({
        key: `metric.${k}`,
        value: typeof v === "object" ? JSON.stringify(v) : String(v),
      });
    }
    return rows;
  }, [endpoint, service]);

  return (
    <div className="flex-1 overflow-y-auto min-h-0">
      <div className="w-full max-w-[960px] mx-auto flex flex-col gap-4 pb-4">
        {/* Live Metrics Cards */}
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.documents")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {service.metrics.item_count.toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.indices")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {indicesCount.toLocaleString()}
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
            <div className="text-[11.5px] text-muted">{wt("metric.walSnapshot")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {formatBytes(service.metrics.storage_bytes)}
            </div>
          </div>
        </div>

        {/* Quick Actions */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
          <div>
            <div className="text-[13.5px] font-semibold text-ink">{wt("maint.title")}</div>
            <div className="text-[12px] text-muted mt-0.5">{wt("maint.desc")}</div>
          </div>
          <div className="flex items-center gap-2">
            <Button size="sm" variant="primary" disabled={!running} onClick={onSeedDemo}>
              <Sparkles className="w-3.5 h-3.5" />
              <span>{wt("btn.seedDemoIndex")}</span>
            </Button>
            <Button size="sm" disabled={!running} onClick={onCompactSnapshot}>
              {wt("maint.compactSnapshot")}
            </Button>
          </div>
        </div>

        {/* Client SDK Snippets */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <div className="flex items-center gap-2">
              <Database className="w-4 h-4 text-muted" />
              <span className="text-[13.5px] font-semibold text-ink">
                {wt("quickstart.title")}
              </span>
            </div>
            <SegmentedTabs
              items={[
                { id: "curl", label: "curl" },
                { id: "go", label: "Go" },
                { id: "python", label: "Python" },
                { id: "js", label: "JS / Node" },
              ]}
              value={snippetLang}
              onChange={(id) => onSnippetLangChange(id as SnippetLang)}
            />
          </div>
          <JsonCodeBlock
            value={clientSnippets[snippetLang]}
            label={snippetLang.toUpperCase()}
            onCopy={onCopy}
          />
        </div>

        {/* Runtime Properties */}
        <KeyValueTable
          keyHeader={wt("runtime.property")}
          valueHeader={t("common.value")}
          rows={runtimeRows}
        />
      </div>
    </div>
  );
}
