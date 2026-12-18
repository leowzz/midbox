import { useMemo } from "react";
import { Layers, RefreshCw, Send } from "lucide-react";
import { Button, IconButton, SlideDrawer } from "@/components/ui";
import { KeyValueTable, ResourceTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { natsMessages } from "@/i18n/workbenches/nats";
import type { NatsSubscriptionView } from "./types";

interface SubscriptionsTabProps {
  subscriptions: NatsSubscriptionView[];
  filter: string;
  onFilterChange: (value: string) => void;
  selectedSub: NatsSubscriptionView | null;
  onSelectSub: (sub: NatsSubscriptionView) => void;
  onRefresh: () => void;
  serviceAddr: string;
}

export function SubscriptionsTab({
  subscriptions,
  filter,
  onFilterChange,
  selectedSub,
  onSelectSub,
  onRefresh,
  serviceAddr,
}: SubscriptionsTabProps) {
  const wt = useScopedT(natsMessages);

  const filteredSubs = useMemo(() => {
    const q = filter.trim().toLowerCase();
    if (!q) return subscriptions;
    return subscriptions.filter(
      (s) =>
        s.subject.toLowerCase().includes(q) ||
        s.queue_group.toLowerCase().includes(q) ||
        s.client_name.toLowerCase().includes(q) ||
        String(s.client_id).includes(q),
    );
  }, [subscriptions, filter]);

  return (
    <ResourceTable
      title={wt("subs.title")}
      filter={filter}
      filterPlaceholder={wt("subs.filterPlaceholder")}
      onFilterChange={onFilterChange}
      summary={wt("subs.summary", {
        shown: filteredSubs.length,
        total: subscriptions.length,
      })}
      actions={
        <IconButton
          subtle
          onClick={onRefresh}
          title={wt("subs.refresh")}
          aria-label={wt("subs.refresh")}
        >
          <RefreshCw className="w-3.5 h-3.5" />
        </IconButton>
      }
      columns={[
        {
          key: "subject",
          header: wt("col.subject"),
          render: (row) => (
            <span className="text-ink font-medium inline-flex items-center gap-1.5">
              <Layers className="w-3 h-3 text-muted shrink-0" />
              <span className="break-all">{row.subject}</span>
            </span>
          ),
        },
        {
          key: "queue_group",
          header: wt("col.queueGroup"),
          width: "150px",
          render: (row) =>
            row.queue_group ? (
              <span className="text-[11px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-ink">
                {row.queue_group}
              </span>
            ) : (
              <span className="text-faint">-</span>
            ),
        },
        {
          key: "client",
          header: wt("col.client"),
          width: "180px",
          render: (row) => (
            <span className="text-muted">
              {row.client_name} <span className="text-faint">#{row.client_id}</span>
            </span>
          ),
        },
        {
          key: "sid",
          header: wt("col.sid"),
          width: "80px",
          render: (row) => <span className="text-faint">{row.sid}</span>,
        },
        {
          key: "delivered",
          header: wt("col.delivered"),
          width: "100px",
          align: "right",
          render: (row) => (
            <span className="text-ink font-medium">{row.delivered_count.toLocaleString()}</span>
          ),
        },
        {
          key: "max_msgs",
          header: wt("col.autoUnsub"),
          width: "100px",
          align: "right",
          render: (row) => (
            <span className="text-faint">
              {row.max_msgs && row.max_msgs > 0
                ? wt("subs.maxMsgs", { count: row.max_msgs })
                : "∞"}
            </span>
          ),
        },
      ]}
      rows={filteredSubs}
      rowKey={(row) => `${row.client_id}:${row.sid}`}
      selectedKey={selectedSub ? `${selectedSub.client_id}:${selectedSub.sid}` : null}
      onRowClick={(row) => onSelectSub(row)}
      emptyText={wt("subs.empty", { addr: serviceAddr })}
    />
  );
}

interface SubscriptionInspectorDrawerProps {
  subscription: NatsSubscriptionView | null;
  onClose: () => void;
  onFilterInStream: (subject: string) => void;
  onPublishToSubject: (subject: string) => void;
}

export function SubscriptionInspectorDrawer({
  subscription,
  onClose,
  onFilterInStream,
  onPublishToSubject,
}: SubscriptionInspectorDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(natsMessages);

  return (
    <SlideDrawer
      open={subscription !== null}
      title={subscription ? subscription.subject : wt("drawer.subTitle")}
      subtitle={
        subscription
          ? `SID ${subscription.sid} · ${subscription.client_name} (#${subscription.client_id})`
          : undefined
      }
      size="md"
      onClose={onClose}
      footer={
        subscription && (
          <>
            <Button
              onClick={() => {
                const subj = subscription.subject;
                onClose();
                onFilterInStream(subj);
              }}
            >
              {wt("btn.filterInStream")}
            </Button>
            {!subscription.subject.includes("*") && !subscription.subject.includes(">") && (
              <Button
                variant="primary"
                onClick={() => {
                  const subj = subscription.subject;
                  onClose();
                  onPublishToSubject(subj);
                }}
              >
                <Send className="w-3.5 h-3.5" />
                <span>{wt("btn.publishToSubject")}</span>
              </Button>
            )}
          </>
        )
      }
    >
      {subscription && (
        <KeyValueTable
          keyHeader={wt("drawer.subField")}
          valueHeader={t("common.value")}
          rows={[
            { key: "subject", value: subscription.subject },
            { key: "queue_group", value: subscription.queue_group || wt("subs.noQueueGroup") },
            { key: "sid", value: subscription.sid },
            { key: "client_id", value: `#${subscription.client_id}` },
            { key: "client_name", value: subscription.client_name },
            { key: "delivered_count", value: subscription.delivered_count.toLocaleString() },
            {
              key: "max_msgs",
              value:
                subscription.max_msgs && subscription.max_msgs > 0
                  ? String(subscription.max_msgs)
                  : wt("subs.unlimited"),
            },
          ]}
        />
      )}
    </SlideDrawer>
  );
}
