import { useMemo, useState } from "react";
import { Pin, RefreshCw, Sparkles, Trash2 } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, IconButton } from "@/components/ui";
import { ResourceTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mqttMessages } from "@/i18n/workbenches/mqtt";
import type { MqttRetainedItem } from "./types";
import { compactPreview, formatClock } from "./utils";

interface MqttRetainedTabProps {
  retained: MqttRetainedItem[];
  selectedRetainedTopic: string | null;
  seeding: boolean;
  onSelectRetained: (row: MqttRetainedItem) => void;
  onDeleteRetained: (topic: string) => void;
  onSeedDemo: () => void;
  onRefresh: () => void;
}

export function MqttRetainedTab({
  retained,
  selectedRetainedTopic,
  seeding,
  onSelectRetained,
  onDeleteRetained,
  onSeedDemo,
  onRefresh,
}: MqttRetainedTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(mqttMessages);
  const [retainedFilter, setRetainedFilter] = useState("");

  const filteredRetained = useMemo(() => {
    const q = retainedFilter.trim().toLowerCase();
    if (!q) return retained;
    return retained.filter(
      (r) =>
        r.topic.toLowerCase().includes(q) ||
        r.payload.toLowerCase().includes(q) ||
        r.client_id.toLowerCase().includes(q),
    );
  }, [retained, retainedFilter]);

  return (
    <ResourceTable
      title={wt("retained.title")}
      filter={retainedFilter}
      filterPlaceholder={wt("retained.filterPlaceholder")}
      onFilterChange={setRetainedFilter}
      summary={wt("retained.summary", {
        shown: filteredRetained.length,
        total: retained.length,
      })}
      actions={
        <>
          <Button size="sm" onClick={onSeedDemo} disabled={seeding}>
            <Sparkles className="w-3 h-3" />
            <span>{t("common.seedDemo")}</span>
          </Button>
          <IconButton
            subtle
            onClick={onRefresh}
            title={wt("retained.refresh")}
            aria-label={wt("retained.refresh")}
          >
            <RefreshCw className="w-3.5 h-3.5" />
          </IconButton>
        </>
      }
      columns={[
        {
          key: "topic",
          header: wt("col.topic"),
          render: (row) => (
            <span className="text-ink font-medium inline-flex items-center gap-1.5">
              <Pin className="w-3 h-3 text-muted shrink-0" />
              <span className="break-all">{row.topic}</span>
            </span>
          ),
        },
        {
          key: "qos",
          header: wt("col.qos"),
          width: "70px",
          render: (row) => (
            <span className="text-[11px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
              Q{row.qos}
            </span>
          ),
        },
        {
          key: "size",
          header: wt("col.size"),
          width: "84px",
          align: "right",
          render: (row) => <span className="text-muted">{formatBytes(row.size)}</span>,
        },
        {
          key: "client_id",
          header: wt("col.publisher"),
          width: "140px",
          render: (row) => <span className="text-muted truncate">{row.client_id || "-"}</span>,
        },
        {
          key: "preview",
          header: wt("col.payloadPreview"),
          render: (row) => (
            <span className="text-muted block max-w-[360px] truncate">
              {compactPreview(
                row.payload,
                row.is_binary,
                row.size,
                (size) => wt("preview.binary", { size }),
                wt("preview.empty"),
              )}
            </span>
          ),
        },
        {
          key: "updated",
          header: wt("col.updated"),
          width: "92px",
          align: "right",
          render: (row) => <span className="text-faint">{formatClock(row.updated_at)}</span>,
        },
        {
          key: "actions",
          header: "",
          width: "84px",
          align: "right",
          render: (row) => (
            <Button
              size="xs"
              variant="danger"
              onClick={(e) => {
                e.stopPropagation();
                onDeleteRetained(row.topic);
              }}
            >
              <Trash2 className="w-3 h-3" />
              <span>{t("common.clear")}</span>
            </Button>
          ),
        },
      ]}
      rows={filteredRetained}
      rowKey={(row) => row.topic}
      selectedKey={selectedRetainedTopic}
      onRowClick={onSelectRetained}
      emptyText={wt("retained.empty")}
    />
  );
}
