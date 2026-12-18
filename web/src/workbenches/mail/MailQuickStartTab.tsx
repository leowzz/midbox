import { useMemo, useState } from "react";
import { Copy, Send, Sparkles } from "lucide-react";
import { formatBytes } from "@/api/client";
import type { ServiceSnapshot } from "@/api/types";
import { Button } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mailMessages } from "@/i18n/workbenches/mail";
import type { MailStats, SnippetKind } from "./types";
import { buildMailSnippets, formatDuration } from "./utils";

interface MailQuickStartTabProps {
  service: ServiceSnapshot;
  stats: MailStats | null;
  running: boolean;
  unreadCount: number;
  smtpHost: string;
  smtpPort: number;
  authEnabled: boolean;
  authUsername: string;
  authPassword: string;
  onOpenComposer: () => void;
  onSeedDemo: () => void;
  onCopy: (text: string) => void;
}

export function MailQuickStartTab({
  service,
  stats,
  running,
  unreadCount,
  smtpHost,
  smtpPort,
  authEnabled,
  authUsername,
  authPassword,
  onOpenComposer,
  onSeedDemo,
  onCopy,
}: MailQuickStartTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(mailMessages);
  const [snippetKind, setSnippetKind] = useState<SnippetKind>("go");

  const snippets = useMemo(
    () =>
      buildMailSnippets({
        smtpHost,
        smtpPort,
        authEnabled,
        authUsername,
        authPassword,
      }),
    [authEnabled, authPassword, authUsername, smtpHost, smtpPort],
  );

  return (
    <div className="flex-1 overflow-y-auto min-h-0">
      <div className="w-full max-w-[980px] mx-auto flex flex-col gap-4 pb-4">
        {/* Live Metrics */}
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.caughtEmails")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {(stats?.total_messages ?? service.metrics.item_count).toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.unread")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {(stats?.unread_messages ?? unreadCount).toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.storageUsed")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {formatBytes(stats?.storage_bytes ?? service.metrics.storage_bytes)}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.totalSmtpOps")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {(stats?.total_ops ?? service.metrics.total_ops).toLocaleString()}
            </div>
          </div>
        </div>

        {/* Demo Seed Card */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
          <div>
            <div className="text-[13.5px] font-semibold text-ink">{wt("demo.title")}</div>
            <div className="text-[12px] text-muted mt-0.5">{wt("demo.desc")}</div>
          </div>
          <div className="flex items-center gap-2">
            <Button size="sm" disabled={!running} onClick={onOpenComposer}>
              <Send className="w-3.5 h-3.5" />
              <span>{wt("btn.sendTestEmail")}</span>
            </Button>
            <Button size="sm" variant="primary" disabled={!running} onClick={onSeedDemo}>
              <Sparkles className="w-3.5 h-3.5" />
              <span>{t("common.seedDemo")}</span>
            </Button>
          </div>
        </div>

        {/* Connection & Runtime Table */}
        <KeyValueTable
          keyHeader={wt("runtime.connectionHeader")}
          valueHeader={t("common.value")}
          rows={[
            {
              key: wt("runtime.smtpAddress"),
              value: (
                <div className="flex items-center justify-between gap-2">
                  <span>
                    {smtpHost}:{smtpPort}
                  </span>
                  <Button
                    size="xs"
                    variant="subtle"
                    onClick={() => onCopy(`${smtpHost}:${smtpPort}`)}
                  >
                    <Copy className="w-3 h-3" />
                    <span>{t("common.copy")}</span>
                  </Button>
                </div>
              ),
            },
            {
              key: wt("runtime.authentication"),
              value: wt("runtime.authDisabledDesc"),
            },
            {
              key: wt("runtime.maxMessages"),
              value: String(stats?.max_messages ?? service.options?.max_messages ?? 500),
            },
            {
              key: wt("runtime.maxMessageSize"),
              value: `${stats?.max_size_mb ?? service.options?.max_size_mb ?? 10} MB`,
            },
            {
              key: wt("runtime.persistence"),
              value: (stats?.persist ?? Boolean(service.options?.persist ?? true))
                ? wt("runtime.persistEnabled")
                : wt("runtime.persistMemoryOnly"),
            },
            { key: wt("runtime.engine"), value: service.meta.engine },
            { key: wt("runtime.dataDir"), value: service.data_dir || "-" },
            {
              key: wt("runtime.uptime"),
              value: formatDuration(
                stats?.uptime_seconds ?? service.metrics.uptime_seconds ?? 0,
              ),
            },
          ]}
        />

        {/* Quick Start Snippets */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <div className="text-[13.5px] font-semibold text-ink">{wt("quickstart.title")}</div>
            <div
              role="tablist"
              className="inline-flex items-center gap-1 p-0.5 rounded-[7px] bg-sidebar border border-line"
            >
              {(["go", "python", "node", "swaks"] as SnippetKind[]).map((kind) => (
                <button
                  key={kind}
                  type="button"
                  role="tab"
                  aria-selected={snippetKind === kind}
                  onClick={() => setSnippetKind(kind)}
                  className={`px-2.5 h-6 rounded-[5px] text-[11.5px] cursor-pointer border-0 transition-colors ${
                    snippetKind === kind
                      ? "bg-surface text-ink font-semibold shadow-xs"
                      : "bg-transparent text-muted hover:text-ink"
                  }`}
                >
                  {snippets[kind].label}
                </button>
              ))}
            </div>
          </div>
          <JsonCodeBlock
            label={snippets[snippetKind].label}
            value={snippets[snippetKind].code}
            onCopy={onCopy}
          />
        </div>
      </div>
    </div>
  );
}
