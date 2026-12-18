import { useMemo } from "react";
import { Link2, Plus, RefreshCw, Sparkles } from "lucide-react";
import { Button, EmptyState, IconButton, StatusPill } from "@/components/ui";
import { ResourceTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { rabbitmqMessages } from "@/i18n/workbenches/rabbitmq";
import type { QueueInfo, RabbitOverview } from "./types";

interface QueuesTabProps {
  queues: QueueInfo[];
  overview: RabbitOverview | null;
  queueFilter: string;
  onQueueFilterChange: (value: string) => void;
  selectedQueueName: string | null;
  seeding: boolean;
  onSeedDemo: () => void;
  onOpenNewQueue: () => void;
  onOpenNewBinding: () => void;
  onRefresh: () => void;
  onSelectQueue: (queue: QueueInfo) => void;
}

export function QueuesTab({
  queues,
  overview,
  queueFilter,
  onQueueFilterChange,
  selectedQueueName,
  seeding,
  onSeedDemo,
  onOpenNewQueue,
  onOpenNewBinding,
  onRefresh,
  onSelectQueue,
}: QueuesTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(rabbitmqMessages);

  const filteredQueues = useMemo(() => {
    const q = queueFilter.trim().toLowerCase();
    if (!q) return queues;
    return queues.filter(
      (item) =>
        item.name.toLowerCase().includes(q) ||
        (item.dlx && item.dlx.toLowerCase().includes(q)),
    );
  }, [queueFilter, queues]);

  if (queues.length === 0) {
    return (
      <div className="flex-1 bg-surface border border-line rounded-[10px] shadow-xs grid place-items-center">
        <EmptyState
          title={wt("empty.noQueuesTitle")}
          description={wt("empty.noQueuesDesc")}
          action={
            <>
              <Button disabled={seeding} onClick={onSeedDemo}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{seeding ? wt("btn.seeding") : t("common.seedDemo")}</span>
              </Button>
              <Button variant="primary" onClick={onOpenNewQueue}>
                <Plus className="w-3.5 h-3.5" />
                <span>{wt("btn.newQueue")}</span>
              </Button>
            </>
          }
        />
      </div>
    );
  }

  return (
    <ResourceTable
      title={wt("queues.title")}
      filter={queueFilter}
      filterPlaceholder={wt("queues.filterPlaceholder")}
      onFilterChange={onQueueFilterChange}
      summary={wt("queues.summary", {
        queues: filteredQueues.length,
        ready: overview?.ready ?? 0,
        unacked: overview?.unacked ?? 0,
      })}
      actions={
        <>
          <Button size="sm" onClick={onOpenNewBinding}>
            <Link2 className="w-3.5 h-3.5" />
            <span>{wt("btn.addBinding")}</span>
          </Button>
          <IconButton
            subtle
            onClick={onRefresh}
            title={wt("action.refreshQueues")}
            aria-label={wt("action.refreshQueues")}
          >
            <RefreshCw className="w-3.5 h-3.5" />
          </IconButton>
        </>
      }
      columns={[
        {
          key: "name",
          header: wt("col.queueName"),
          render: (q) => <span className="font-semibold text-ink">{q.name}</span>,
        },
        {
          key: "features",
          header: wt("col.features"),
          render: (q) => (
            <div className="flex items-center gap-1 flex-wrap">
              {q.durable && (
                <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-ink">
                  D
                </span>
              )}
              {q.exclusive && (
                <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
                  EXCL
                </span>
              )}
              {q.auto_delete && (
                <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
                  AD
                </span>
              )}
              {q.dlx && (
                <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
                  DLX:{q.dlx}
                </span>
              )}
              {q.message_ttl_ms ? (
                <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
                  TTL:{q.message_ttl_ms}ms
                </span>
              ) : null}
              {!q.durable && !q.exclusive && !q.auto_delete && !q.dlx && !q.message_ttl_ms && (
                <span className="text-faint">-</span>
              )}
            </div>
          ),
        },
        {
          key: "ready",
          header: wt("col.ready"),
          width: "90px",
          align: "right",
          render: (q) => (
            <span className={q.ready > 0 ? "font-semibold text-ink" : "text-muted"}>
              {q.ready.toLocaleString()}
            </span>
          ),
        },
        {
          key: "unacked",
          header: wt("col.unacked"),
          width: "96px",
          align: "right",
          render: (q) => (
            <span className={q.unacked > 0 ? "text-warn font-semibold" : "text-muted"}>
              {q.unacked.toLocaleString()}
            </span>
          ),
        },
        {
          key: "consumers",
          header: wt("col.consumers"),
          width: "105px",
          align: "right",
          render: (q) =>
            q.consumers > 0 ? (
              <StatusPill state="running" label={String(q.consumers)} />
            ) : (
              <span className="text-faint">0</span>
            ),
        },
        {
          key: "total",
          header: wt("col.total"),
          width: "90px",
          align: "right",
          render: (q) => q.total.toLocaleString(),
        },
      ]}
      rows={filteredQueues}
      rowKey={(q) => q.name}
      selectedKey={selectedQueueName}
      onRowClick={onSelectQueue}
      emptyText={wt("queues.emptyFilter")}
    />
  );
}
