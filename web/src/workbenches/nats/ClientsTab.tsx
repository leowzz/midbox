import { useMemo } from "react";
import { RefreshCw, UserX } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, IconButton, SlideDrawer } from "@/components/ui";
import { KeyValueTable, ResourceTable, StructuredTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { natsMessages } from "@/i18n/workbenches/nats";
import type { NatsClientView } from "./types";
import { formatDuration, formatLocalTimestamp } from "./utils";

interface ClientsTabProps {
  clients: NatsClientView[];
  connectedCount: number;
  filter: string;
  onFilterChange: (value: string) => void;
  selectedClient: NatsClientView | null;
  onSelectClient: (client: NatsClientView) => void;
  onRefresh: () => void;
  onKickClient: (clientId: number, clientName: string) => void;
  serviceAddr: string;
}

export function ClientsTab({
  clients,
  connectedCount,
  filter,
  onFilterChange,
  selectedClient,
  onSelectClient,
  onRefresh,
  onKickClient,
  serviceAddr,
}: ClientsTabProps) {
  const wt = useScopedT(natsMessages);

  const filteredClients = useMemo(() => {
    const q = filter.trim().toLowerCase();
    if (!q) return clients;
    return clients.filter(
      (c) =>
        c.name.toLowerCase().includes(q) ||
        String(c.id).includes(q) ||
        c.lang.toLowerCase().includes(q) ||
        c.remote_addr.toLowerCase().includes(q) ||
        c.subscriptions.some((s) => s.subject.toLowerCase().includes(q)),
    );
  }, [clients, filter]);

  return (
    <ResourceTable
      title={wt("clients.title")}
      filter={filter}
      filterPlaceholder={wt("clients.filterPlaceholder")}
      onFilterChange={onFilterChange}
      summary={wt("clients.summary", { count: connectedCount })}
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
          key: "id",
          header: wt("col.id"),
          width: "70px",
          render: (row) => <span className="text-faint">#{row.id}</span>,
        },
        {
          key: "name",
          header: wt("col.name"),
          render: (row) => <span className="text-ink font-medium">{row.name}</span>,
        },
        {
          key: "lang",
          header: wt("col.clientSdk"),
          width: "140px",
          render: (row) => (
            <span className="text-[11px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
              {row.lang || "raw"}
              {row.version ? ` ${row.version}` : ""}
            </span>
          ),
        },
        {
          key: "remote",
          header: wt("col.remoteAddr"),
          width: "155px",
          render: (row) => <span className="text-muted">{row.remote_addr || "-"}</span>,
        },
        {
          key: "subs",
          header: wt("col.subs"),
          width: "68px",
          align: "right",
          render: (row) => <span className="text-ink font-medium">{row.subs}</span>,
        },
        {
          key: "in_msgs",
          header: wt("col.inMsgs"),
          width: "88px",
          align: "right",
          render: (row) => <span className="text-muted">{row.in_msgs.toLocaleString()}</span>,
        },
        {
          key: "out_msgs",
          header: wt("col.outMsgs"),
          width: "88px",
          align: "right",
          render: (row) => <span className="text-muted">{row.out_msgs.toLocaleString()}</span>,
        },
        {
          key: "uptime",
          header: wt("col.connected"),
          width: "88px",
          align: "right",
          render: (row) => (
            <span className="text-faint">{formatDuration(row.connected_seconds)}</span>
          ),
        },
        {
          key: "actions",
          header: "",
          width: "76px",
          align: "right",
          render: (row) => (
            <Button
              size="xs"
              variant="danger"
              onClick={(e) => {
                e.stopPropagation();
                onKickClient(row.id, row.name);
              }}
            >
              <UserX className="w-3 h-3" />
              <span>{wt("btn.kick")}</span>
            </Button>
          ),
        },
      ]}
      rows={filteredClients}
      rowKey={(row) => String(row.id)}
      selectedKey={selectedClient ? String(selectedClient.id) : null}
      onRowClick={(row) => onSelectClient(row)}
      emptyText={wt("clients.empty", { addr: serviceAddr })}
    />
  );
}

interface ClientInspectorDrawerProps {
  client: NatsClientView | null;
  onClose: () => void;
  onKickClient: (clientId: number, clientName: string) => void;
}

export function ClientInspectorDrawer({
  client,
  onClose,
  onKickClient,
}: ClientInspectorDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(natsMessages);

  return (
    <SlideDrawer
      open={client !== null}
      title={client ? client.name : wt("drawer.clientTitle")}
      subtitle={
        client
          ? wt("drawer.clientSubtitle", {
              id: client.id,
              sdk: `${client.lang || "raw"}${client.version ? ` ${client.version}` : ""}`,
            })
          : undefined
      }
      size="md"
      onClose={onClose}
      footer={
        client && (
          <>
            <Button onClick={onClose}>{t("common.close")}</Button>
            <Button
              variant="danger"
              onClick={() => onKickClient(client.id, client.name)}
            >
              <UserX className="w-3.5 h-3.5" />
              <span>{wt("btn.kickClient")}</span>
            </Button>
          </>
        )
      }
    >
      {client && (
        <div className="flex flex-col gap-4">
          <KeyValueTable
            keyHeader={wt("drawer.clientProperty")}
            valueHeader={t("common.value")}
            rows={[
              { key: "id", value: `#${client.id}` },
              { key: "name", value: client.name },
              {
                key: "sdk",
                value: `${client.lang || "-"} ${client.version || ""}`.trim(),
              },
              { key: "remote_addr", value: client.remote_addr || "-" },
              {
                key: "capabilities",
                value: [
                  client.headers ? "headers" : "no-headers",
                  client.no_responders ? "no_responders" : "",
                  client.echo ? "echo" : "no-echo",
                  client.pedantic ? "pedantic" : "",
                ]
                  .filter(Boolean)
                  .join(" · "),
              },
              {
                key: "in_msgs / bytes",
                value: `${client.in_msgs.toLocaleString()} (${formatBytes(client.in_bytes)})`,
              },
              {
                key: "out_msgs / bytes",
                value: `${client.out_msgs.toLocaleString()} (${formatBytes(client.out_bytes)})`,
              },
              { key: "connected_at", value: formatLocalTimestamp(client.connected_at) },
            ]}
          />

          <div className="flex flex-col gap-2">
            <span className="text-[12px] font-semibold text-ink">
              {wt("drawer.activeSubsCount", { count: client.subscriptions.length })}
            </span>
            <StructuredTable
              columns={[
                {
                  key: "subject",
                  header: wt("col.subject"),
                  render: (s) => <span className="text-ink break-all">{s.subject}</span>,
                },
                {
                  key: "queue",
                  header: wt("col.queue"),
                  width: "110px",
                  render: (s) => <span className="text-muted">{s.queue_group || "-"}</span>,
                },
                {
                  key: "delivered",
                  header: wt("col.delivered"),
                  width: "84px",
                  align: "right",
                  render: (s) => <span className="text-muted">{s.delivered_count}</span>,
                },
              ]}
              rows={client.subscriptions}
              rowKey={(s) => s.sid}
              emptyText={wt("clients.noSubsOnConn")}
            />
          </div>
        </div>
      )}
    </SlideDrawer>
  );
}
