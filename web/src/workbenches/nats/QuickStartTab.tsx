import { useMemo, type ReactNode } from "react";
import { ArrowLeftRight, Copy, PlugZap, Send, Sparkles } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, SegmentedTabs } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { natsMessages } from "@/i18n/workbenches/nats";
import type { WorkbenchProps } from "@/workbenches/registry";
import type { SnippetLang } from "./types";
import { buildNatsSnippet, formatDuration } from "./utils";

interface QuickStartTabProps {
  service: WorkbenchProps["service"];
  running: boolean;
  seeding: boolean;
  snippetLang: SnippetLang;
  onSnippetLangChange: (lang: SnippetLang) => void;
  subscriptionsCount: number;
  subjectsCount: number;
  onCopy: (text: string) => void;
  onSeedDemo: () => void;
  onOpenPublish: () => void;
  onOpenRequest: () => void;
}

export function QuickStartTab({
  service,
  running,
  seeding,
  snippetLang,
  onSnippetLangChange,
  subscriptionsCount,
  subjectsCount,
  onCopy,
  onSeedDemo,
  onOpenPublish,
  onOpenRequest,
}: QuickStartTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(natsMessages);

  const configuredToken = String(service.options?.auth_token ?? "");
  const configuredUser = String(service.options?.username ?? "");

  const snippetCode = useMemo(
    () =>
      buildNatsSnippet(
        snippetLang,
        service.host || "127.0.0.1",
        service.port || 4222,
        configuredToken,
        configuredUser,
      ),
    [service.host, service.port, configuredToken, configuredUser, snippetLang],
  );

  const natsUrl = `nats://${service.host || "127.0.0.1"}:${service.port || 4222}`;

  const runtimeRows = useMemo(() => {
    const extra = (service.metrics.extra ?? {}) as Record<string, unknown>;
    const maxPayloadKB = Number(
      extra.max_payload_kb ?? service.options?.max_payload_kb ?? 1024,
    );
    const maxRing = Number(
      extra.max_message_ring ?? service.options?.max_message_ring ?? 1000,
    );
    const ringCount = Number(extra.ring_messages ?? service.metrics.item_count ?? 0);
    const persistHistory = Boolean(
      extra.persist_history ?? service.options?.persist_history ?? true,
    );
    const inMsgs = Number(extra.in_msgs ?? 0);
    const outMsgs = Number(extra.out_msgs ?? 0);
    const inBytes = Number(extra.in_bytes ?? 0);
    const outBytes = Number(extra.out_bytes ?? 0);
    const subsCount = Number(extra.subscriptions ?? subscriptionsCount);
    const totalSubjects = Number(extra.subjects_count ?? subjectsCount);

    const authLabel = wt("runtime.authDisabled");

    const rows: Array<{ key: string; value: ReactNode }> = [
      {
        key: wt("runtime.natsUrl"),
        value: (
          <div className="flex items-center justify-between gap-2">
            <span>{natsUrl}</span>
            <Button size="xs" variant="subtle" onClick={() => onCopy(natsUrl)}>
              <Copy className="w-3 h-3" />
              <span>{t("common.copy")}</span>
            </Button>
          </div>
        ),
      },
      { key: wt("runtime.authentication"), value: authLabel },
      { key: wt("runtime.protocol"), value: service.meta.protocol },
      { key: wt("runtime.engine"), value: service.meta.engine },
      { key: wt("runtime.serverId"), value: String(extra.server_id || "-") },
      { key: wt("runtime.maxPayload"), value: `${maxPayloadKB.toLocaleString()} KB` },
      {
        key: wt("runtime.historyRing"),
        value: wt("runtime.ringValue", {
          count: ringCount.toLocaleString(),
          max: maxRing.toLocaleString(),
        }),
      },
      {
        key: wt("runtime.persistence"),
        value: persistHistory ? wt("runtime.persistEnabled") : wt("runtime.persistMemory"),
      },
      {
        key: wt("runtime.traffic"),
        value: wt("runtime.trafficValue", {
          inMsgs: inMsgs.toLocaleString(),
          inBytes: formatBytes(inBytes),
          outMsgs: outMsgs.toLocaleString(),
          outBytes: formatBytes(outBytes),
        }),
      },
      {
        key: wt("runtime.subsSubjects"),
        value: wt("runtime.subsSubjectsValue", {
          subs: subsCount.toLocaleString(),
          subjects: totalSubjects.toLocaleString(),
        }),
      },
      { key: wt("runtime.dataDir"), value: service.data_dir || "-" },
      { key: wt("runtime.uptime"), value: formatDuration(service.metrics.uptime_seconds || 0) },
    ];
    return rows;
  }, [
    natsUrl,
    onCopy,
    service,
    subjectsCount,
    subscriptionsCount,
    t,
    wt,
  ]);

  return (
    <div className="flex-1 overflow-y-auto min-h-0">
      <div className="w-full max-w-[980px] mx-auto flex flex-col gap-4 pb-4">
        {/* Live Metrics */}
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.connectedClients")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {service.metrics.connections.toLocaleString()}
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
            <div className="text-[11.5px] text-muted">{wt("metric.historyRing")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {service.metrics.item_count.toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.historyStorage")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {formatBytes(service.metrics.storage_bytes)}
            </div>
          </div>
        </div>

        {/* Quick Actions */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
          <div>
            <div className="text-[13.5px] font-semibold text-ink">
              {wt("quickstart.actionsTitle")}
            </div>
            <div className="text-[12px] text-muted mt-0.5">
              {wt("quickstart.actionsDesc")}
            </div>
          </div>
          <div className="flex items-center gap-2 flex-wrap">
            <Button
              size="sm"
              variant="primary"
              disabled={!running || seeding}
              onClick={onSeedDemo}
            >
              <Sparkles className="w-3.5 h-3.5" />
              <span>{seeding ? wt("btn.seeding") : t("common.seedDemo")}</span>
            </Button>
            <Button size="sm" disabled={!running} onClick={onOpenPublish}>
              <Send className="w-3.5 h-3.5" />
              <span>{wt("btn.publish")}</span>
            </Button>
            <Button size="sm" disabled={!running} onClick={onOpenRequest}>
              <ArrowLeftRight className="w-3.5 h-3.5" />
              <span>{wt("btn.requestReply")}</span>
            </Button>
          </div>
        </div>

        {/* Client SDK & CLI Snippets */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <div className="flex items-center gap-2">
              <PlugZap className="w-4 h-4 text-muted" />
              <span className="text-[13.5px] font-semibold text-ink">
                {wt("quickstart.connectTitle")}
              </span>
            </div>
            <SegmentedTabs
              items={[
                { id: "cli", label: "nats CLI" },
                { id: "go", label: "nats.go" },
                { id: "python", label: "nats.py" },
                { id: "js", label: "nats.js" },
              ]}
              value={snippetLang}
              onChange={(id) => onSnippetLangChange(id as SnippetLang)}
            />
          </div>
          <JsonCodeBlock
            label={
              snippetLang === "cli"
                ? "SHELL"
                : snippetLang === "go"
                  ? "GO"
                  : snippetLang === "python"
                    ? "PYTHON"
                    : "TYPESCRIPT / NODE"
            }
            value={snippetCode}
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
  );
}
