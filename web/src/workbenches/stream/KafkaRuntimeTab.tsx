import { useMemo, useState } from "react";
import { Sparkles } from "lucide-react";
import { formatBytes } from "@/api/client";
import type { ServiceSnapshot } from "@/api/types";
import { Button, SegmentedTabs } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { kafkaMessages } from "@/i18n/workbenches/kafka";
import type { SnippetLang } from "./types";
import { buildKafkaRuntimeRows, buildKafkaSnippets } from "./utils";

interface KafkaRuntimeTabProps {
  service: ServiceSnapshot;
  brokerAddr: string;
  running: boolean;
  topicCount: number;
  totalMessages: number;
  selectedTopic: string | null;
  seeding: boolean;
  onSeedDemo: () => void;
  onCopy: (text: string) => void;
}

export function KafkaRuntimeTab({
  service,
  brokerAddr,
  running,
  topicCount,
  totalMessages,
  selectedTopic,
  seeding,
  onSeedDemo,
  onCopy,
}: KafkaRuntimeTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(kafkaMessages);
  const [snippetLang, setSnippetLang] = useState<SnippetLang>("kcat");

  const snippets = useMemo(
    () => buildKafkaSnippets(brokerAddr, selectedTopic || "orders.events"),
    [brokerAddr, selectedTopic],
  );

  const runtimeRows = useMemo(
    () => buildKafkaRuntimeRows(service, brokerAddr),
    [brokerAddr, service],
  );

  return (
    <div className="flex-1 overflow-y-auto min-h-0">
      <div className="w-full max-w-[980px] mx-auto flex flex-col gap-4 pb-4">
        {/* Broker Metrics KPI Strip */}
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.topics")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {topicCount.toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.messages")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {Math.max(totalMessages, service.metrics.item_count).toLocaleString()}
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
            <div className="text-[11.5px] text-muted">{wt("metric.logStorage")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {formatBytes(service.metrics.storage_bytes)}
            </div>
          </div>
        </div>

        {/* One-click Seed Demo Topic Card */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
          <div>
            <div className="text-[13.5px] font-semibold text-ink">{wt("maint.title")}</div>
            <div className="text-[12px] text-muted mt-0.5">{wt("maint.desc")}</div>
          </div>
          <Button size="sm" variant="primary" disabled={!running || seeding} onClick={onSeedDemo}>
            <Sparkles className="w-3.5 h-3.5" />
            <span>{seeding ? wt("btn.seeding") : wt("btn.seedDemoTopic")}</span>
          </Button>
        </div>

        {/* Copyable Client Connection Snippets */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <div>
              <div className="text-[13.5px] font-semibold text-ink">{wt("quickstart.title")}</div>
              <div className="text-[12px] text-muted mt-0.5">
                {wt("quickstart.descPrefix")}
                <span className="font-mono text-ink">{brokerAddr}</span>
                {wt("quickstart.descSuffix")}
              </div>
            </div>
            <SegmentedTabs
              items={[
                { id: "kcat", label: "kcat" },
                { id: "go", label: "Go (kafka-go)" },
                { id: "node", label: "Node (kafkajs)" },
                { id: "python", label: "Python (kafka-python)" },
              ]}
              value={snippetLang}
              onChange={(id) => setSnippetLang(id as SnippetLang)}
            />
          </div>
          <JsonCodeBlock
            label={snippets[snippetLang].label}
            value={snippets[snippetLang].code}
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
