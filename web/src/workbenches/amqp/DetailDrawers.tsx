import { useEffect, useMemo, useState } from "react";
import { Copy, Eraser, Link2, RefreshCw, Trash2, Unlink } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, IconButton, SlideDrawer } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable, StructuredTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { rabbitmqMessages } from "@/i18n/workbenches/rabbitmq";
import type {
  ActivityEvent,
  BindingInfo,
  ExchangeInfo,
  PeekMessage,
  QueueInfo,
} from "./types";
import { formatClock } from "./utils";

interface QueueDetailDrawerProps {
  selectedQueue: QueueInfo | null;
  bindings: BindingInfo[];
  nonDefaultExchanges: ExchangeInfo[];
  peekMessages: PeekMessage[];
  peekLoading: boolean;
  displayExchangeName: (name: string) => string;
  onClose: () => void;
  onRefreshPeek: (queueName: string) => void;
  onPurgeQueue: (queueName: string) => void;
  onRequestDeleteQueue: (queueName: string) => void;
  onBindQueue: (exchange: string, queue: string, routingKey: string) => void;
  onUnbindQueue: (binding: BindingInfo) => void;
  onCopy: (text: string) => void;
}

export function QueueDetailDrawer({
  selectedQueue,
  bindings,
  nonDefaultExchanges,
  peekMessages,
  peekLoading,
  displayExchangeName,
  onClose,
  onRefreshPeek,
  onPurgeQueue,
  onRequestDeleteQueue,
  onBindQueue,
  onUnbindQueue,
  onCopy,
}: QueueDetailDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(rabbitmqMessages);

  const [selectedPeekId, setSelectedPeekId] = useState<number | null>(null);
  const [qBindExchange, setQBindExchange] = useState("amq.topic");
  const [qBindRK, setQBindRK] = useState("");

  useEffect(() => {
    setSelectedPeekId(null);
    if (selectedQueue) {
      setQBindRK(selectedQueue.name);
    }
  }, [selectedQueue?.name]);

  const selectedQueueBindings = useMemo(
    () => (selectedQueue ? bindings.filter((b) => b.queue === selectedQueue.name) : []),
    [bindings, selectedQueue],
  );

  return (
    <SlideDrawer
      open={selectedQueue !== null}
      size="lg"
      title={selectedQueue ? selectedQueue.name : wt("drawer.queueTitle")}
      subtitle={
        selectedQueue
          ? wt("drawer.queueSubtitle", {
              ready: selectedQueue.ready,
              unacked: selectedQueue.unacked,
              consumers: selectedQueue.consumers,
            })
          : undefined
      }
      headerActions={
        selectedQueue && (
          <>
            <Button
              size="xs"
              onClick={() => onRefreshPeek(selectedQueue.name)}
              disabled={peekLoading}
            >
              <RefreshCw className="w-3 h-3" />
              <span>{wt("btn.peek")}</span>
            </Button>
            <Button
              size="xs"
              onClick={() => onPurgeQueue(selectedQueue.name)}
              disabled={selectedQueue.ready === 0}
            >
              <Eraser className="w-3 h-3" />
              <span>{wt("btn.purge")}</span>
            </Button>
            <Button
              size="xs"
              variant="danger"
              onClick={() => onRequestDeleteQueue(selectedQueue.name)}
            >
              <Trash2 className="w-3 h-3" />
              <span>{t("common.delete")}</span>
            </Button>
          </>
        )
      }
      onClose={onClose}
    >
      {selectedQueue && (
        <div className="flex flex-col gap-5">
          <KeyValueTable
            keyHeader={wt("drawer.queueProperty")}
            valueHeader={t("common.value")}
            rows={[
              { key: "durable", value: String(selectedQueue.durable) },
              { key: "exclusive", value: String(selectedQueue.exclusive) },
              { key: "auto_delete", value: String(selectedQueue.auto_delete) },
              { key: "ready", value: String(selectedQueue.ready) },
              { key: "unacked", value: String(selectedQueue.unacked) },
              { key: "consumers", value: String(selectedQueue.consumers) },
              ...(selectedQueue.dlx
                ? [
                    { key: "x-dead-letter-exchange", value: selectedQueue.dlx },
                    ...(selectedQueue.dlx_routing_key
                      ? [
                          {
                            key: "x-dead-letter-routing-key",
                            value: selectedQueue.dlx_routing_key,
                          },
                        ]
                      : []),
                  ]
                : []),
              ...(selectedQueue.message_ttl_ms
                ? [{ key: "x-message-ttl", value: `${selectedQueue.message_ttl_ms} ms` }]
                : []),
            ]}
          />

          {/* Bindings on this queue */}
          <div className="flex flex-col gap-2">
            <div className="text-[12px] font-semibold text-ink">
              {wt("drawer.bindingsCount", { count: selectedQueueBindings.length })}
            </div>
            <StructuredTable
              columns={[
                {
                  key: "ex",
                  header: wt("col.exchange"),
                  render: (b) => displayExchangeName(b.exchange),
                },
                {
                  key: "rk",
                  header: wt("col.routingKey"),
                  render: (b) => b.routing_key || wt("display.empty"),
                },
                {
                  key: "act",
                  header: "",
                  width: "44px",
                  align: "right",
                  render: (b) => (
                    <IconButton
                      subtle
                      onClick={() => onUnbindQueue(b)}
                      title={wt("action.unbind")}
                      aria-label={wt("action.unbind")}
                    >
                      <Unlink className="w-3.5 h-3.5 text-err" />
                    </IconButton>
                  ),
                },
              ]}
              rows={selectedQueueBindings}
              rowKey={(b, i) => `${b.exchange}:${b.routing_key}:${i}`}
              emptyText={wt("drawer.noQueueBindings")}
            />
            <form
              onSubmit={(e) => {
                e.preventDefault();
                onBindQueue(qBindExchange, selectedQueue.name, qBindRK);
              }}
              className="grid grid-cols-[1fr_1fr_auto] gap-1.5 items-center mt-1"
            >
              <select
                value={qBindExchange}
                onChange={(e) => setQBindExchange(e.target.value)}
                className="field-input font-mono text-[12px] h-7 !py-0"
              >
                {nonDefaultExchanges.map((ex) => (
                  <option key={ex.name} value={ex.name}>
                    {ex.name} ({ex.type})
                  </option>
                ))}
              </select>
              <input
                type="text"
                value={qBindRK}
                onChange={(e) => setQBindRK(e.target.value)}
                placeholder={wt("dock.routingKeyPlaceholder")}
                className="field-input font-mono text-[12px] h-7 !py-0"
              />
              <Button type="submit" size="sm">
                <Link2 className="w-3 h-3" />
                <span>{wt("btn.bind")}</span>
              </Button>
            </form>
          </div>

          {/* Non-destructive Peek */}
          <div className="flex flex-col gap-2">
            <div className="flex items-center justify-between">
              <span className="text-[12px] font-semibold text-ink">
                {wt("drawer.peekTitle", { count: peekMessages.length })}
              </span>
              {peekLoading && (
                <span className="text-[11px] text-faint">{wt("drawer.loading")}</span>
              )}
            </div>
            {peekMessages.length === 0 ? (
              <div className="border border-line rounded-[8px] px-4 py-6 text-center text-[12.5px] text-faint bg-surface">
                {wt("drawer.noReadyMessages")}
              </div>
            ) : (
              <div className="flex flex-col gap-2">
                {peekMessages.map((msg) => {
                  const expanded = selectedPeekId === msg.id || peekMessages.length === 1;
                  return (
                    <div
                      key={msg.id}
                      className="border border-line rounded-[8px] bg-surface overflow-hidden"
                    >
                      <button
                        type="button"
                        onClick={() =>
                          setSelectedPeekId((prev) => (prev === msg.id ? null : msg.id))
                        }
                        className="w-full px-3 py-2 bg-subtle border-b border-line/70 flex items-center justify-between gap-2 text-left cursor-pointer hover:bg-hover transition-colors font-mono text-[11.5px] tnum"
                      >
                        <div className="flex items-center gap-2 min-w-0">
                          <span className="text-faint">#{msg.id}</span>
                          <span className="text-ink truncate">
                            {displayExchangeName(msg.exchange)} / {msg.routing_key || "*"}
                          </span>
                          {msg.redelivered && (
                            <span className="text-[10px] px-1.5 py-0.5 rounded bg-err-soft text-err">
                              {wt("badge.redelivered")}
                            </span>
                          )}
                        </div>
                        <span className="text-faint shrink-0">
                          {formatBytes(msg.size)} · {formatClock(msg.enqueued_at)}
                        </span>
                      </button>
                      {expanded && (
                        <div className="p-3 flex flex-col gap-2.5">
                          <JsonCodeBlock
                            label={msg.properties.content_type || "PAYLOAD"}
                            value={msg.payload}
                            onCopy={onCopy}
                            maxHeight="max-h-[220px]"
                          />
                          {msg.properties.headers &&
                            Object.keys(msg.properties.headers).length > 0 && (
                              <KeyValueTable
                                keyHeader={wt("drawer.headerCol")}
                                valueHeader={t("common.value")}
                                rows={Object.entries(msg.properties.headers).map(([k, v]) => ({
                                  key: k,
                                  value: typeof v === "object" ? JSON.stringify(v) : String(v),
                                }))}
                              />
                            )}
                        </div>
                      )}
                    </div>
                  );
                })}
              </div>
            )}
          </div>
        </div>
      )}
    </SlideDrawer>
  );
}

interface ExchangeDetailDrawerProps {
  selectedExchange: ExchangeInfo | null;
  queues: QueueInfo[];
  bindings: BindingInfo[];
  displayExchangeName: (name: string) => string;
  onClose: () => void;
  onRequestDeleteExchange: (exName: string) => void;
  onBindQueue: (exchange: string, queue: string, routingKey: string) => void;
  onUnbindQueue: (binding: BindingInfo) => void;
}

export function ExchangeDetailDrawer({
  selectedExchange,
  queues,
  bindings,
  displayExchangeName,
  onClose,
  onRequestDeleteExchange,
  onBindQueue,
  onUnbindQueue,
}: ExchangeDetailDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(rabbitmqMessages);

  const [exBindQueue, setExBindQueue] = useState("");
  const [exBindRK, setExBindRK] = useState("");

  useEffect(() => {
    setExBindQueue((prev) =>
      prev && queues.some((q) => q.name === prev) ? prev : queues[0]?.name || "",
    );
  }, [queues]);

  useEffect(() => {
    setExBindRK("");
  }, [selectedExchange?.name]);

  const selectedExchangeBindings = useMemo(
    () => (selectedExchange ? bindings.filter((b) => b.exchange === selectedExchange.name) : []),
    [bindings, selectedExchange],
  );

  return (
    <SlideDrawer
      open={selectedExchange !== null}
      size="lg"
      title={
        selectedExchange
          ? displayExchangeName(selectedExchange.name)
          : wt("drawer.exchangeTitle")
      }
      subtitle={
        selectedExchange
          ? wt("drawer.exchangeSubtitle", {
              type: selectedExchange.type,
              count: selectedExchangeBindings.length,
            })
          : undefined
      }
      headerActions={
        selectedExchange &&
        !selectedExchange.built_in && (
          <Button
            size="xs"
            variant="danger"
            onClick={() => onRequestDeleteExchange(selectedExchange.name)}
          >
            <Trash2 className="w-3 h-3" />
            <span>{t("common.delete")}</span>
          </Button>
        )
      }
      onClose={onClose}
    >
      {selectedExchange && (
        <div className="flex flex-col gap-5">
          <KeyValueTable
            keyHeader={wt("drawer.exchangeProperty")}
            valueHeader={t("common.value")}
            rows={[
              { key: "name", value: displayExchangeName(selectedExchange.name) },
              { key: "type", value: selectedExchange.type },
              { key: "durable", value: String(selectedExchange.durable) },
              { key: "auto_delete", value: String(selectedExchange.auto_delete) },
              { key: "built_in", value: String(selectedExchange.built_in) },
            ]}
          />

          <div className="flex flex-col gap-2">
            <div className="text-[12px] font-semibold text-ink">
              {wt("drawer.bindingsCount", { count: selectedExchangeBindings.length })}
            </div>
            <StructuredTable
              columns={[
                { key: "q", header: wt("col.queue"), render: (b) => b.queue },
                {
                  key: "rk",
                  header: wt("col.routingKey"),
                  render: (b) => b.routing_key || wt("display.empty"),
                },
                {
                  key: "args",
                  header: wt("col.arguments"),
                  render: (b) =>
                    b.arguments && Object.keys(b.arguments).length > 0
                      ? JSON.stringify(b.arguments)
                      : "-",
                },
                {
                  key: "act",
                  header: "",
                  width: "44px",
                  align: "right",
                  render: (b) => (
                    <IconButton
                      subtle
                      onClick={() => onUnbindQueue(b)}
                      title={wt("action.unbind")}
                      aria-label={wt("action.unbind")}
                    >
                      <Unlink className="w-3.5 h-3.5 text-err" />
                    </IconButton>
                  ),
                },
              ]}
              rows={selectedExchangeBindings}
              rowKey={(b, i) => `${b.queue}:${b.routing_key}:${i}`}
              emptyText={
                selectedExchange.name === ""
                  ? wt("drawer.defaultExchangeEmpty")
                  : wt("drawer.noExchangeBindings")
              }
            />

            {selectedExchange.name !== "" && queues.length > 0 && (
              <form
                onSubmit={(e) => {
                  e.preventDefault();
                  onBindQueue(selectedExchange.name, exBindQueue, exBindRK);
                  setExBindRK("");
                }}
                className="grid grid-cols-[1fr_1fr_auto] gap-1.5 items-center mt-1"
              >
                <select
                  value={exBindQueue}
                  onChange={(e) => setExBindQueue(e.target.value)}
                  className="field-input font-mono text-[12px] h-7 !py-0"
                >
                  {queues.map((q) => (
                    <option key={q.name} value={q.name}>
                      {q.name}
                    </option>
                  ))}
                </select>
                <input
                  type="text"
                  value={exBindRK}
                  onChange={(e) => setExBindRK(e.target.value)}
                  placeholder={wt("dock.routingKeyPlaceholder")}
                  className="field-input font-mono text-[12px] h-7 !py-0"
                />
                <Button type="submit" size="sm">
                  <Link2 className="w-3 h-3" />
                  <span>{wt("btn.bind")}</span>
                </Button>
              </form>
            )}
          </div>
        </div>
      )}
    </SlideDrawer>
  );
}

interface ActivityDetailDrawerProps {
  selectedActivity: ActivityEvent | null;
  displayExchangeName: (name: string) => string;
  onClose: () => void;
  onCopy: (text: string) => void;
}

export function ActivityDetailDrawer({
  selectedActivity,
  displayExchangeName,
  onClose,
  onCopy,
}: ActivityDetailDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(rabbitmqMessages);

  return (
    <SlideDrawer
      open={selectedActivity !== null}
      size="lg"
      title={
        selectedActivity
          ? `${selectedActivity.event.toUpperCase()} · ${displayExchangeName(selectedActivity.exchange)}`
          : wt("drawer.eventTitle")
      }
      subtitle={
        selectedActivity ? new Date(selectedActivity.timestamp).toISOString() : undefined
      }
      headerActions={
        selectedActivity && (
          <Button size="xs" onClick={() => onCopy(selectedActivity.payload)}>
            <Copy className="w-3 h-3" />
            <span>{wt("btn.copyPayload")}</span>
          </Button>
        )
      }
      onClose={onClose}
    >
      {selectedActivity && (
        <div className="flex flex-col gap-4">
          <KeyValueTable
            keyHeader={wt("drawer.eventField")}
            valueHeader={t("common.value")}
            rows={[
              { key: "event", value: selectedActivity.event },
              { key: "exchange", value: displayExchangeName(selectedActivity.exchange) },
              {
                key: "routing_key",
                value: selectedActivity.routing_key || wt("display.empty"),
              },
              {
                key: "routed_queue",
                value: selectedActivity.queue || wt("display.unrouted"),
              },
              { key: "delivery_mode", value: String(selectedActivity.delivery_mode || 1) },
              { key: "content_type", value: selectedActivity.content_type || "-" },
              { key: "size", value: formatBytes(selectedActivity.size) },
              { key: "client", value: selectedActivity.client || "-" },
            ]}
          />
          {selectedActivity.headers && Object.keys(selectedActivity.headers).length > 0 && (
            <KeyValueTable
              keyHeader={wt("drawer.headerCol")}
              valueHeader={t("common.value")}
              rows={Object.entries(selectedActivity.headers).map(([k, v]) => ({
                key: k,
                value: typeof v === "object" ? JSON.stringify(v) : String(v),
              }))}
            />
          )}
          <JsonCodeBlock
            label={wt("drawer.payloadLabel")}
            value={selectedActivity.payload}
            onCopy={onCopy}
          />
        </div>
      )}
    </SlideDrawer>
  );
}
