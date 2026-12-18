import { useMemo, type ReactNode } from "react";
import { Copy, Sparkles } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, SegmentedTabs } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable, StructuredTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { rabbitmqMessages } from "@/i18n/workbenches/rabbitmq";
import type { WorkbenchProps } from "@/workbenches/registry";
import type {
  BindingInfo,
  ConnectionInfo,
  ExchangeInfo,
  QueueInfo,
  RabbitOverview,
  SnippetLang,
} from "./types";
import { buildClientSnippets, formatDuration } from "./utils";

interface QuickStartTabProps {
  service: WorkbenchProps["service"];
  overview: RabbitOverview | null;
  exchanges: ExchangeInfo[];
  queues: QueueInfo[];
  bindings: BindingInfo[];
  connections: ConnectionInfo[];
  brokerAddr: string;
  vhost: string;
  amqpUrl: string;
  running: boolean;
  seeding: boolean;
  snippetLang: SnippetLang;
  onSnippetLangChange: (lang: SnippetLang) => void;
  onSeedDemo: () => void;
  onCopy: (text: string) => void;
}

export function QuickStartTab({
  service,
  overview,
  exchanges,
  queues,
  bindings,
  connections,
  brokerAddr,
  vhost,
  amqpUrl,
  running,
  seeding,
  snippetLang,
  onSnippetLangChange,
  onSeedDemo,
  onCopy,
}: QuickStartTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(rabbitmqMessages);

  const snippets = useMemo(() => {
    const sampleQueue = queues[0]?.name || "orders.created";
    return buildClientSnippets(amqpUrl, sampleQueue, service.host, service.port, vhost);
  }, [amqpUrl, queues, service.host, service.port, vhost]);

  const runtimeRows = useMemo(() => {
    const rows: Array<{ key: string; value: ReactNode }> = [
      {
        key: "amqp_url",
        value: (
          <div className="flex items-center justify-between gap-2">
            <span>{amqpUrl}</span>
            <Button size="xs" variant="subtle" onClick={() => onCopy(amqpUrl)}>
              <Copy className="w-3 h-3" />
              <span>{t("common.copy")}</span>
            </Button>
          </div>
        ),
      },
      { key: "protocol", value: service.meta.protocol },
      { key: "engine", value: service.meta.engine },
      { key: "vhost", value: vhost },
      { key: "data_dir", value: service.data_dir || "-" },
      { key: "uptime", value: formatDuration(service.metrics.uptime_seconds || 0) },
      { key: "connections", value: String(overview?.connections ?? service.metrics.connections ?? 0) },
      { key: "consumers", value: String(overview?.consumers ?? 0) },
      { key: "published_total", value: String(overview?.published_total ?? 0) },
      { key: "delivered_total", value: String(overview?.delivered_total ?? 0) },
      { key: "acked_total", value: String(overview?.acked_total ?? 0) },
      { key: "nacked_total", value: String(overview?.nacked_total ?? 0) },
      { key: "dlx_total", value: String(overview?.dlx_total ?? 0) },
      { key: "storage_bytes", value: formatBytes(service.metrics.storage_bytes) },
    ];
    for (const [k, v] of Object.entries(service.options ?? {})) {
      rows.push({
        key: `option.${k}`,
        value: k === "password" && v ? "••••••" : String(v),
      });
    }
    return rows;
  }, [amqpUrl, onCopy, overview, service, t, vhost]);

  return (
    <div className="flex-1 overflow-y-auto min-h-0">
      <div className="w-full max-w-[980px] mx-auto flex flex-col gap-4 pb-4">
        {/* Broker Metrics KPI Strip */}
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.exchangesBindings")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {overview?.exchanges ?? exchanges.length}{" "}
              <span className="text-[12px] font-normal text-muted">
                / {overview?.bindings ?? bindings.length}
              </span>
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.queues")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {overview?.queues ?? queues.length}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.readyUnacked")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {(overview?.ready ?? 0).toLocaleString()}{" "}
              <span className="text-[12px] font-normal text-muted">
                / {(overview?.unacked ?? 0).toLocaleString()}
              </span>
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">
              {wt("metric.connectionsConsumers")}
            </div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {overview?.connections ?? service.metrics.connections}{" "}
              <span className="text-[12px] font-normal text-muted">
                / {overview?.consumers ?? 0}
              </span>
            </div>
          </div>
        </div>

        {/* One-click Seed Demo Card */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
          <div>
            <div className="text-[13.5px] font-semibold text-ink">{wt("maint.title")}</div>
            <div className="text-[12px] text-muted mt-0.5">{wt("maint.desc")}</div>
          </div>
          <Button
            size="sm"
            variant="primary"
            disabled={!running || seeding}
            onClick={onSeedDemo}
          >
            <Sparkles className="w-3.5 h-3.5" />
            <span>{seeding ? wt("btn.seeding") : t("common.seedDemo")}</span>
          </Button>
        </div>

        {/* Copyable Client Snippets */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <div>
              <div className="text-[13.5px] font-semibold text-ink">
                {wt("quickstart.title")}
              </div>
              <div className="text-[12px] text-muted mt-0.5">
                {wt("quickstart.descPrefix")}
                <span className="font-mono text-ink">{brokerAddr}</span>
                {wt("quickstart.descSuffix")}
              </div>
            </div>
            <SegmentedTabs
              items={[
                { id: "go", label: "amqp091-go" },
                { id: "python", label: "Python (pika)" },
                { id: "node", label: "Node (amqplib)" },
                { id: "spring", label: "Spring AMQP" },
              ]}
              value={snippetLang}
              onChange={(id) => onSnippetLangChange(id as SnippetLang)}
            />
          </div>
          <JsonCodeBlock
            label={snippets[snippetLang].label}
            value={snippets[snippetLang].code}
            onCopy={onCopy}
          />
        </div>

        {/* Active Connections */}
        <div className="flex flex-col gap-2">
          <div className="text-[12.5px] font-semibold text-ink">
            {wt("conns.title", { count: connections.length })}
          </div>
          <StructuredTable
            columns={[
              { key: "id", header: wt("col.id"), width: "60px", render: (c) => `#${c.id}` },
              { key: "addr", header: wt("col.remote"), render: (c) => c.remote_addr },
              {
                key: "user",
                header: wt("col.user"),
                render: (c) => c.username || wt("display.anon"),
              },
              {
                key: "product",
                header: wt("col.client"),
                render: (c) => c.client_product || "-",
              },
              {
                key: "ch",
                header: wt("col.channels"),
                width: "90px",
                align: "right",
                render: (c) => c.channels,
              },
              {
                key: "cons",
                header: wt("col.consumers"),
                width: "96px",
                align: "right",
                render: (c) => c.consumers,
              },
            ]}
            rows={connections}
            rowKey={(c) => String(c.id)}
            emptyText={wt("conns.empty")}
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
