import { useMemo, useState } from "react";
import { PlugZap, Send, Sparkles } from "lucide-react";
import { formatBytes } from "@/api/client";
import type { ServiceSnapshot } from "@/api/types";
import { Button, SegmentedTabs } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mqttMessages } from "@/i18n/workbenches/mqtt";
import type { SnippetLang } from "./types";
import { buildMqttSnippet, formatDuration } from "./utils";

interface MqttRuntimeTabProps {
  service: ServiceSnapshot;
  running: boolean;
  seeding: boolean;
  onSeedDemo: () => void;
  onOpenPublish: () => void;
  onCopy: (text: string) => void;
}

export function MqttRuntimeTab({
  service,
  running,
  seeding,
  onSeedDemo,
  onOpenPublish,
  onCopy,
}: MqttRuntimeTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(mqttMessages);
  const [snippetLang, setSnippetLang] = useState<SnippetLang>("mosquitto");

  const configuredUser = String(service.options?.username ?? "");

  const snippetCode = useMemo(
    () =>
      buildMqttSnippet(
        snippetLang,
        service.host || "127.0.0.1",
        service.port || 1883,
        configuredUser,
      ),
    [service.host, service.port, configuredUser, snippetLang],
  );

  const runtimeRows = useMemo(() => {
    const rows: Array<{ key: string; value: string }> = [
      { key: "protocol", value: service.meta.protocol },
      { key: "engine", value: service.meta.engine },
      { key: "tcp_endpoint", value: `mqtt://${service.host}:${service.port}` },
      { key: "ws_endpoint", value: `ws://${service.host}:${service.port}/mqtt` },
      { key: "data_dir", value: service.data_dir || "-" },
      { key: "uptime", value: formatDuration(service.metrics.uptime_seconds || 0) },
      { key: "error_count", value: String(service.metrics.error_count ?? 0) },
    ];
    for (const [k, v] of Object.entries(service.options ?? {})) {
      rows.push({
        key: `option.${k}`,
        value: k === "password" && v ? "••••••••" : String(v),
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
            <div className="text-[11.5px] text-muted">{wt("metric.retainedMessages")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {service.metrics.item_count.toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.retainedStorage")}</div>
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
          <div className="flex items-center gap-2">
            <Button
              size="sm"
              variant="primary"
              disabled={!running || seeding}
              onClick={onSeedDemo}
            >
              <Sparkles className="w-3.5 h-3.5" />
              <span>{seeding ? wt("btn.seeding") : wt("btn.seedTelemetry")}</span>
            </Button>
            <Button size="sm" disabled={!running} onClick={onOpenPublish}>
              <Send className="w-3.5 h-3.5" />
              <span>{wt("btn.publishMessage")}</span>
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
                { id: "mosquitto", label: "mosquitto CLI" },
                { id: "mqttjs", label: "mqtt.js (TCP / WS)" },
                { id: "go", label: "Go (Paho)" },
                { id: "python", label: "Python (Paho)" },
              ]}
              value={snippetLang}
              onChange={(id) => setSnippetLang(id as SnippetLang)}
            />
          </div>
          <JsonCodeBlock
            label={
              snippetLang === "mosquitto"
                ? "SHELL"
                : snippetLang === "mqttjs"
                  ? "TYPESCRIPT / NODE / BROWSER"
                  : snippetLang === "go"
                    ? "GO"
                    : "PYTHON"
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
