import { Copy, Repeat2, Trash2, UserX } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, IconButton, SegmentedTabs, SlideDrawer } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable, StructuredTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mqttMessages } from "@/i18n/workbenches/mqtt";
import type {
  MqttClientInfo,
  MqttRetainedItem,
  MqttStreamMessage,
  PublishPreset,
} from "./types";
import { formatHexDump } from "./utils";

interface MqttMessageDrawerProps {
  message: MqttStreamMessage | null;
  viewMode: "formatted" | "hex";
  onViewModeChange: (mode: "formatted" | "hex") => void;
  onClose: () => void;
  onCopy: (text: string) => void;
  onEditRepublish: (preset: PublishPreset) => void;
  onRepublish: (msg: MqttStreamMessage) => void;
}

export function MqttMessageDrawer({
  message,
  viewMode,
  onViewModeChange,
  onClose,
  onCopy,
  onEditRepublish,
  onRepublish,
}: MqttMessageDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(mqttMessages);

  return (
    <SlideDrawer
      open={message !== null}
      title={message ? message.topic : wt("drawer.messageTitle")}
      subtitle={
        message
          ? `seq #${message.seq} · QoS ${message.qos}${message.retain ? ` · ${wt("drawer.retainedTag")}` : ""} · ${formatBytes(message.size)}`
          : undefined
      }
      size="lg"
      onClose={onClose}
      headerActions={
        message && (
          <IconButton
            subtle
            onClick={() => onCopy(message.topic)}
            title={wt("drawer.copyTopic")}
            aria-label={wt("drawer.copyTopic")}
          >
            <Copy className="w-3.5 h-3.5" />
          </IconButton>
        )
      }
      footer={
        message && (
          <>
            {!message.is_binary && (
              <Button
                onClick={() => {
                  onClose();
                  onEditRepublish({
                    topic: message.topic,
                    payload: message.payload,
                    qos: message.qos,
                    retain: message.retain,
                  });
                }}
              >
                {wt("btn.editRepublish")}
              </Button>
            )}
            <Button variant="primary" onClick={() => onRepublish(message)}>
              <Repeat2 className="w-3.5 h-3.5" />
              <span>
                {message.is_binary ? wt("btn.republishBinary") : wt("btn.republish")}
              </span>
            </Button>
          </>
        )
      }
    >
      {message && (
        <div className="flex flex-col gap-4">
          <KeyValueTable
            keyHeader={wt("drawer.envelope")}
            valueHeader={t("common.value")}
            rows={[
              { key: "topic", value: message.topic },
              { key: "qos", value: `QoS ${message.qos}` },
              { key: "retain", value: message.retain ? "true" : "false" },
              { key: "client_id", value: message.client_id || "-" },
              { key: "size", value: formatBytes(message.size) },
              { key: "timestamp", value: message.ts },
              ...(message.content_type
                ? [{ key: "content_type", value: message.content_type }]
                : []),
            ]}
          />

          <div className="flex items-center justify-between gap-2">
            <span className="text-[12px] font-semibold text-ink">{wt("drawer.payload")}</span>
            <SegmentedTabs
              items={[
                { id: "formatted", label: "JSON / UTF-8" },
                { id: "hex", label: "Hex" },
              ]}
              value={viewMode}
              onChange={(id) => onViewModeChange(id as "formatted" | "hex")}
            />
          </div>

          {viewMode === "formatted" ? (
            <JsonCodeBlock
              value={message.payload}
              onCopy={onCopy}
              maxHeight="max-h-[340px]"
            />
          ) : (
            <JsonCodeBlock
              label={`HEX · ${formatBytes(message.size)}`}
              value={formatHexDump(
                message.payload_b64,
                message.payload,
                wt("payload.emptyHex"),
              )}
              onCopy={onCopy}
              maxHeight="max-h-[340px]"
            />
          )}
        </div>
      )}
    </SlideDrawer>
  );
}

interface MqttRetainedDrawerProps {
  retained: MqttRetainedItem | null;
  viewMode: "formatted" | "hex";
  onViewModeChange: (mode: "formatted" | "hex") => void;
  onClose: () => void;
  onCopy: (text: string) => void;
  onDelete: (topic: string) => void;
  onRepublishBinary: (item: MqttRetainedItem) => void;
  onUpdateRepublish: (preset: PublishPreset) => void;
}

export function MqttRetainedDrawer({
  retained,
  viewMode,
  onViewModeChange,
  onClose,
  onCopy,
  onDelete,
  onRepublishBinary,
  onUpdateRepublish,
}: MqttRetainedDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(mqttMessages);

  return (
    <SlideDrawer
      open={retained !== null}
      title={retained ? retained.topic : wt("drawer.retainedTitle")}
      subtitle={
        retained
          ? `${wt("drawer.retainedTag")} · QoS ${retained.qos} · ${formatBytes(retained.size)}`
          : undefined
      }
      size="lg"
      onClose={onClose}
      footer={
        retained && (
          <>
            <Button variant="danger" onClick={() => onDelete(retained.topic)}>
              <Trash2 className="w-3.5 h-3.5" />
              <span>{wt("btn.deleteRetained")}</span>
            </Button>
            {retained.is_binary ? (
              <Button variant="primary" onClick={() => onRepublishBinary(retained)}>
                <Repeat2 className="w-3.5 h-3.5" />
                <span>{wt("btn.republishBinary")}</span>
              </Button>
            ) : (
              <Button
                variant="primary"
                onClick={() => {
                  onClose();
                  onUpdateRepublish({
                    topic: retained.topic,
                    payload: retained.payload,
                    qos: retained.qos,
                    retain: true,
                  });
                }}
              >
                <Repeat2 className="w-3.5 h-3.5" />
                <span>{wt("btn.updateRepublish")}</span>
              </Button>
            )}
          </>
        )
      }
    >
      {retained && (
        <div className="flex flex-col gap-4">
          <KeyValueTable
            keyHeader={wt("drawer.metadata")}
            valueHeader={t("common.value")}
            rows={[
              { key: "topic", value: retained.topic },
              { key: "qos", value: `QoS ${retained.qos}` },
              { key: "client_id", value: retained.client_id || "-" },
              { key: "size", value: formatBytes(retained.size) },
              { key: "updated_at", value: retained.updated_at },
              ...(retained.content_type
                ? [{ key: "content_type", value: retained.content_type }]
                : []),
            ]}
          />
          <div className="flex items-center justify-between gap-2">
            <span className="text-[12px] font-semibold text-ink">{wt("drawer.payload")}</span>
            <SegmentedTabs
              items={[
                { id: "formatted", label: "JSON / UTF-8" },
                { id: "hex", label: "Hex" },
              ]}
              value={viewMode}
              onChange={(id) => onViewModeChange(id as "formatted" | "hex")}
            />
          </div>
          {viewMode === "formatted" ? (
            <JsonCodeBlock
              value={retained.payload}
              onCopy={onCopy}
              maxHeight="max-h-[340px]"
            />
          ) : (
            <JsonCodeBlock
              label={`HEX · ${formatBytes(retained.size)}`}
              value={formatHexDump(
                retained.payload_b64,
                retained.payload,
                wt("payload.emptyHex"),
              )}
              onCopy={onCopy}
              maxHeight="max-h-[340px]"
            />
          )}
        </div>
      )}
    </SlideDrawer>
  );
}

interface MqttClientDrawerProps {
  client: MqttClientInfo | null;
  onClose: () => void;
  onDisconnect: (clientId: string) => void;
}

export function MqttClientDrawer({
  client,
  onClose,
  onDisconnect,
}: MqttClientDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(mqttMessages);

  return (
    <SlideDrawer
      open={client !== null}
      title={client ? client.client_id : wt("drawer.clientTitle")}
      subtitle={
        client
          ? `${client.protocol_version} · ${client.transport.toUpperCase()} · ${client.connected ? wt("clients.statusOnline") : wt("clients.statusPersistentOffline")}`
          : undefined
      }
      size="md"
      onClose={onClose}
      footer={
        client && (
          <>
            <Button onClick={onClose}>{t("common.close")}</Button>
            <Button variant="danger" onClick={() => onDisconnect(client.client_id)}>
              <UserX className="w-3.5 h-3.5" />
              <span>
                {client.connected ? wt("btn.disconnectClient") : wt("btn.purgeSession")}
              </span>
            </Button>
          </>
        )
      }
    >
      {client && (
        <div className="flex flex-col gap-4">
          <KeyValueTable
            keyHeader={wt("drawer.sessionProperty")}
            valueHeader={t("common.value")}
            rows={[
              { key: "client_id", value: client.client_id },
              {
                key: "status",
                value: client.connected
                  ? wt("clients.statusConnected")
                  : wt("clients.statusOfflinePersistent"),
              },
              { key: "protocol", value: client.protocol_version },
              { key: "transport", value: client.transport.toUpperCase() },
              { key: "remote_addr", value: client.remote_addr || "-" },
              { key: "keep_alive", value: `${client.keep_alive}s` },
              { key: "clean_start", value: client.clean_start ? "true" : "false" },
              { key: "offline_queue", value: String(client.offline_queue_len) },
              { key: "last_active", value: client.last_active },
              ...(client.username ? [{ key: "username", value: client.username }] : []),
            ]}
          />

          <div className="flex flex-col gap-2">
            <span className="text-[12px] font-semibold text-ink">
              {wt("drawer.subsCount", { count: client.subscriptions.length })}
            </span>
            <StructuredTable
              columns={[
                {
                  key: "filter",
                  header: wt("col.topicFilter"),
                  render: (s) => <span className="text-ink break-all">{s.filter}</span>,
                },
                {
                  key: "qos",
                  header: wt("col.maxQos"),
                  width: "84px",
                  align: "right",
                  render: (s) => <span className="text-muted">QoS {s.qos}</span>,
                },
              ]}
              rows={client.subscriptions}
              rowKey={(s) => s.filter}
              emptyText={wt("clients.noSubs")}
            />
          </div>
        </div>
      )}
    </SlideDrawer>
  );
}
