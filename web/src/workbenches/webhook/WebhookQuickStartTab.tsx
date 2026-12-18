import { useMemo, useState } from "react";
import { Copy, Send, Sparkles } from "lucide-react";
import { formatBytes } from "@/api/client";
import type { ServiceSnapshot } from "@/api/types";
import { Button } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { webhookMessages } from "@/i18n/workbenches/webhook";
import type { SnippetKind, WebhookStats } from "./types";
import { buildWebhookSnippets, formatDuration } from "./utils";

interface WebhookQuickStartTabProps {
  service: ServiceSnapshot;
  stats: WebhookStats | null;
  running: boolean;
  baseUrl: string;
  onOpenSend: () => void;
  onSeedDemo: () => void;
  onCopy: (text: string) => void;
}

export function WebhookQuickStartTab({
  service,
  stats,
  running,
  baseUrl,
  onOpenSend,
  onSeedDemo,
  onCopy,
}: WebhookQuickStartTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(webhookMessages);
  const [snippetKind, setSnippetKind] = useState<SnippetKind>("curl");

  const snippets = useMemo(() => buildWebhookSnippets(baseUrl), [baseUrl]);
  const activeSnippet = snippets[snippetKind];

  return (
    <div className="flex-1 overflow-y-auto min-h-0">
      <div className="w-full max-w-[980px] mx-auto flex flex-col gap-4 pb-4">
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.captured")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {(stats?.total_requests ?? service.metrics.item_count).toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.rules")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {(stats?.total_rules ?? 0).toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.storage")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {formatBytes(stats?.storage_bytes ?? service.metrics.storage_bytes)}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.totalOps")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {(stats?.total_ops ?? service.metrics.total_ops).toLocaleString()}
            </div>
          </div>
        </div>

        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
          <div>
            <div className="text-[13.5px] font-semibold text-ink">{wt("demo.title")}</div>
            <div className="text-[12px] text-muted mt-0.5">{wt("demo.desc")}</div>
          </div>
          <div className="flex items-center gap-2">
            <Button size="sm" disabled={!running} onClick={onOpenSend}>
              <Send className="w-3.5 h-3.5" />
              <span>{wt("btn.sendTest")}</span>
            </Button>
            <Button size="sm" variant="primary" disabled={!running} onClick={onSeedDemo}>
              <Sparkles className="w-3.5 h-3.5" />
              <span>{t("common.seedDemo")}</span>
            </Button>
          </div>
        </div>

        <KeyValueTable
          keyHeader={wt("runtime.header")}
          valueHeader={t("common.value")}
          rows={[
            {
              key: wt("runtime.endpoint"),
              value: (
                <div className="flex items-center justify-between gap-2">
                  <span>{baseUrl}</span>
                  <Button size="xs" variant="subtle" onClick={() => onCopy(baseUrl)}>
                    <Copy className="w-3 h-3" />
                    <span>{t("common.copy")}</span>
                  </Button>
                </div>
              ),
            },
            {
              key: wt("runtime.defaultResp"),
              value: `HTTP ${stats?.default_status ?? service.options?.default_status ?? 200} · ${stats?.default_content_type ?? service.options?.default_content_type ?? "application/json"}`,
            },
            {
              key: wt("runtime.limits"),
              value: `${stats?.max_requests ?? service.options?.max_requests ?? 500} reqs / ${stats?.max_body_mb ?? service.options?.max_body_mb ?? 4} MB`,
            },
            {
              key: wt("runtime.persistence"),
              value: (stats?.persist ?? Boolean(service.options?.persist ?? true))
                ? wt("runtime.persistOn")
                : wt("runtime.persistOff"),
            },
            { key: wt("runtime.engine"), value: service.meta.engine },
            { key: wt("runtime.dataDir"), value: service.data_dir || "-" },
            {
              key: wt("runtime.uptime"),
              value: formatDuration(stats?.uptime_seconds ?? service.metrics.uptime_seconds ?? 0),
            },
          ]}
        />

        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <div className="text-[13.5px] font-semibold text-ink">{wt("snippets.title")}</div>
            <div className="flex items-center gap-1 flex-wrap">
              {(Object.keys(snippets) as SnippetKind[]).map((k) => (
                <Button
                  key={k}
                  size="xs"
                  variant={snippetKind === k ? "primary" : "subtle"}
                  onClick={() => setSnippetKind(k)}
                >
                  {snippets[k].label}
                </Button>
              ))}
            </div>
          </div>
          <JsonCodeBlock
            value={activeSnippet.code}
            label={activeSnippet.label}
            onCopy={() => onCopy(activeSnippet.code)}
          />
        </div>
      </div>
    </div>
  );
}
