import { useMemo, useState } from "react";
import { RefreshCw } from "lucide-react";
import { IconButton, StatusPill } from "@/components/ui";
import { ResourceTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mqttMessages } from "@/i18n/workbenches/mqtt";
import type { MqttClientInfo } from "./types";
import { formatDuration } from "./utils";

interface MqttClientsTabProps {
  clients: MqttClientInfo[];
  connectedCount: number;
  selectedClientId: string | null;
  brokerAddr: string;
  onSelectClient: (client: MqttClientInfo) => void;
  onRefresh: () => void;
}

export function MqttClientsTab({
  clients,
  connectedCount,
  selectedClientId,
  brokerAddr,
  onSelectClient,
  onRefresh,
}: MqttClientsTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(mqttMessages);
  const [clientFilter, setClientFilter] = useState("");

  const filteredClients = useMemo(() => {
    const q = clientFilter.trim().toLowerCase();
    if (!q) return clients;
    return clients.filter(
      (c) =>
        c.client_id.toLowerCase().includes(q) ||
        c.remote_addr.toLowerCase().includes(q) ||
        c.subscriptions.some((s) => s.filter.toLowerCase().includes(q)),
    );
  }, [clients, clientFilter]);

  return (
    <ResourceTable
      title={wt("clients.title")}
      filter={clientFilter}
      filterPlaceholder={wt("clients.filterPlaceholder")}
      onFilterChange={setClientFilter}
      summary={wt("clients.summary", { online: connectedCount, total: clients.length })}
      actions={
        <IconButton
          subtle
          onClick={onRefresh}
          title={wt("clients.refresh")}
          aria-label={wt("clients.refresh")}
        >
          <RefreshCw className="w-3.5 h-3.5" />
        </IconButton>
      }
      columns={[
        {
          key: "client_id",
          header: wt("col.clientId"),
          render: (row) => <span className="text-ink font-medium">{row.client_id}</span>,
        },
        {
          key: "status",
          header: wt("col.status"),
          width: "118px",
          render: (row) => (
            <StatusPill
              state={row.connected ? "running" : "neutral"}
              label={row.connected ? wt("clients.statusOnline") : wt("clients.statusPersistent")}
            />
          ),
        },
        {
          key: "proto",
          header: wt("col.protocol"),
          width: "110px",
          render: (row) => (
            <span className="text-[11px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
              {row.protocol_version} · {row.transport.toUpperCase()}
            </span>
          ),
        },
        {
          key: "remote",
          header: wt("col.remoteAddr"),
          width: "160px",
          render: (row) => <span className="text-muted">{row.remote_addr || "-"}</span>,
        },
        {
          key: "keepalive",
          header: wt("col.keepAlive"),
          width: "92px",
          align: "right",
          render: (row) => (
            <span className="text-muted">
              {row.keep_alive ? `${row.keep_alive}s` : t("common.off")}
            </span>
          ),
        },
        {
          key: "subs",
          header: wt("col.subs"),
          width: "76px",
          align: "right",
          render: (row) => <span className="text-ink font-medium">{row.subscription_count}</span>,
        },
        {
          key: "duration",
          header: wt("col.connected"),
          width: "100px",
          align: "right",
          render: (row) => (
            <span className="text-faint">
              {row.connected
                ? formatDuration(row.connected_seconds)
                : wt("clients.offlineQueued", { count: row.offline_queue_len })}
            </span>
          ),
        },
      ]}
      rows={filteredClients}
      rowKey={(row) => row.client_id}
      selectedKey={selectedClientId}
      onRowClick={onSelectClient}
      emptyText={wt("clients.empty", { addr: brokerAddr })}
    />
  );
}
