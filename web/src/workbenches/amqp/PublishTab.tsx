import { useMemo } from "react";
import { Plus, RefreshCw, Send, Trash2 } from "lucide-react";
import { Button, IconButton } from "@/components/ui";
import { LiveStreamDeck, type BrowserItem, type StreamEventRow } from "@/components/workbench";
import { useScopedT } from "@/i18n";
import { rabbitmqMessages } from "@/i18n/workbenches/rabbitmq";
import type { ActivityEvent, ExchangeInfo, HeaderDraft } from "./types";
import { formatClock } from "./utils";

interface PublishTabProps {
  exchanges: ExchangeInfo[];
  activity: ActivityEvent[];
  displayExchangeName: (name: string) => string;
  suggestRoutingKey: (exchangeName: string) => string;
  pubExchange: string;
  onPubExchangeChange: (value: string) => void;
  pubRoutingKey: string;
  onPubRoutingKeyChange: (value: string) => void;
  pubDeliveryMode: 1 | 2;
  onPubDeliveryModeChange: (value: 1 | 2) => void;
  pubContentType: string;
  onPubContentTypeChange: (value: string) => void;
  pubExpiration: string;
  onPubExpirationChange: (value: string) => void;
  pubPayload: string;
  onPubPayloadChange: (value: string) => void;
  pubHeaders: HeaderDraft[];
  onPubHeadersChange: React.Dispatch<React.SetStateAction<HeaderDraft[]>>;
  publishing: boolean;
  onPublishSubmit: (e: React.FormEvent) => void;
  activityChannel: string | null;
  onActivityChannelChange: (id: string | null) => void;
  activityStreaming: boolean;
  onToggleActivityStreaming: () => void;
  activityFilter: string;
  onActivityFilterChange: (value: string) => void;
  clearedActivitySeq: number;
  onClearActivity: (maxSeq: number) => void;
  selectedActivity: ActivityEvent | null;
  onSelectActivity: (ev: ActivityEvent | null) => void;
  onRefresh: () => void;
}

export function PublishTab({
  exchanges,
  activity,
  displayExchangeName,
  suggestRoutingKey,
  pubExchange,
  onPubExchangeChange,
  pubRoutingKey,
  onPubRoutingKeyChange,
  pubDeliveryMode,
  onPubDeliveryModeChange,
  pubContentType,
  onPubContentTypeChange,
  pubExpiration,
  onPubExpirationChange,
  pubPayload,
  onPubPayloadChange,
  pubHeaders,
  onPubHeadersChange,
  publishing,
  onPublishSubmit,
  activityChannel,
  onActivityChannelChange,
  activityStreaming,
  onToggleActivityStreaming,
  activityFilter,
  onActivityFilterChange,
  clearedActivitySeq,
  onClearActivity,
  selectedActivity,
  onSelectActivity,
  onRefresh,
}: PublishTabProps) {
  const wt = useScopedT(rabbitmqMessages);

  const activityChannels: BrowserItem[] = useMemo(() => {
    const counts = new Map<string, number>();
    for (const ev of activity) {
      if (ev.seq <= clearedActivitySeq) continue;
      counts.set(ev.exchange, (counts.get(ev.exchange) ?? 0) + 1);
    }
    const items: BrowserItem[] = [
      {
        id: "__all__",
        label: wt("activity.all"),
        badge: String(activity.filter((e) => e.seq > clearedActivitySeq).length),
      },
    ];
    for (const ex of exchanges) {
      const label = displayExchangeName(ex.name);
      const cnt = counts.get(ex.name) ?? 0;
      if (cnt > 0 || !ex.built_in) {
        items.push({
          id: ex.name,
          label,
          badge: cnt > 0 ? String(cnt) : ex.type,
        });
      }
    }
    return items;
  }, [activity, clearedActivitySeq, displayExchangeName, exchanges, wt]);

  const filteredActivity = useMemo(() => {
    const q = activityFilter.trim().toLowerCase();
    const list = activity
      .filter((ev) => ev.seq > clearedActivitySeq)
      .filter(
        (ev) =>
          activityChannel === "__all__" ||
          activityChannel === null ||
          ev.exchange === activityChannel,
      )
      .reverse();
    if (!q) return list;
    return list.filter(
      (ev) =>
        ev.routing_key.toLowerCase().includes(q) ||
        ev.exchange.toLowerCase().includes(q) ||
        (ev.queue && ev.queue.toLowerCase().includes(q)) ||
        ev.payload.toLowerCase().includes(q) ||
        ev.event.toLowerCase().includes(q),
    );
  }, [activity, activityChannel, activityFilter, clearedActivitySeq]);

  const activityById = useMemo(() => {
    const map = new Map<string, ActivityEvent>();
    for (const ev of filteredActivity) {
      map.set(String(ev.seq), ev);
    }
    return map;
  }, [filteredActivity]);

  const streamEvents: StreamEventRow[] = useMemo(
    () =>
      filteredActivity.map((ev) => ({
        id: String(ev.seq),
        timestamp: formatClock(ev.timestamp),
        meta: `${ev.event.toUpperCase()}${ev.queue ? ` -> ${ev.queue}` : ""}`,
        source: `${displayExchangeName(ev.exchange)} / ${ev.routing_key || "*"}`,
        preview: ev.payload.replace(/\s+/g, " ").trim(),
      })),
    [displayExchangeName, filteredActivity],
  );

  return (
    <div className="flex-1 flex flex-col gap-3 min-w-0 min-h-0 overflow-hidden">
      {/* Interactive Publish Form */}
      <form
        onSubmit={onPublishSubmit}
        className="bg-surface border border-line rounded-[10px] p-3.5 shadow-xs flex flex-col gap-3 shrink-0"
      >
        <div className="grid grid-cols-1 md:grid-cols-4 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[11.5px] text-muted">{wt("field.exchange")}</span>
            <select
              value={pubExchange}
              onChange={(e) => {
                const next = e.target.value;
                onPubExchangeChange(next);
                onPubRoutingKeyChange(suggestRoutingKey(next));
              }}
              className="field-input font-mono text-[12px]"
            >
              {exchanges.map((ex) => (
                <option key={ex.name || "__default__"} value={ex.name}>
                  {displayExchangeName(ex.name)} ({ex.type})
                </option>
              ))}
            </select>
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[11.5px] text-muted">{wt("field.routingKey")}</span>
            <input
              type="text"
              value={pubRoutingKey}
              onChange={(e) => onPubRoutingKeyChange(e.target.value)}
              placeholder={wt("placeholder.pubRoutingKey")}
              className="field-input font-mono text-[12px]"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[11.5px] text-muted">{wt("field.deliveryMode")}</span>
            <select
              value={pubDeliveryMode}
              onChange={(e) => onPubDeliveryModeChange(Number(e.target.value) as 1 | 2)}
              className="field-input font-mono text-[12px]"
            >
              <option value={2}>{wt("deliveryMode.persistent")}</option>
              <option value={1}>{wt("deliveryMode.transient")}</option>
            </select>
          </label>
          <div className="grid grid-cols-2 gap-2">
            <label className="flex flex-col gap-1">
              <span className="text-[11.5px] text-muted">{wt("field.contentType")}</span>
              <input
                type="text"
                value={pubContentType}
                onChange={(e) => onPubContentTypeChange(e.target.value)}
                className="field-input font-mono text-[12px]"
              />
            </label>
            <label className="flex flex-col gap-1">
              <span className="text-[11.5px] text-muted">{wt("field.ttlMs")}</span>
              <input
                type="text"
                value={pubExpiration}
                onChange={(e) => onPubExpirationChange(e.target.value)}
                placeholder={wt("placeholder.optional")}
                className="field-input font-mono text-[12px]"
              />
            </label>
          </div>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-[1fr_290px] gap-3">
          <label className="flex flex-col gap-1">
            <span className="text-[11.5px] text-muted">{wt("field.payload")}</span>
            <textarea
              rows={3}
              value={pubPayload}
              onChange={(e) => onPubPayloadChange(e.target.value)}
              placeholder='{"event":"order.created"}'
              className="field-input font-mono text-[12px] leading-relaxed"
            />
          </label>

          <div className="flex flex-col gap-1.5">
            <div className="flex items-center justify-between">
              <span className="text-[11.5px] text-muted">{wt("field.headers")}</span>
              <Button
                size="xs"
                variant="subtle"
                onClick={() =>
                  onPubHeadersChange((prev) => [...prev, { id: Date.now(), key: "", value: "" }])
                }
              >
                <Plus className="w-3 h-3" />
                <span>{wt("btn.addHeaderShort")}</span>
              </Button>
            </div>
            <div className="flex flex-col gap-1.5 max-h-[76px] overflow-y-auto">
              {pubHeaders.map((h) => (
                <div key={h.id} className="grid grid-cols-[1fr_1fr_auto] gap-1 items-center">
                  <input
                    type="text"
                    placeholder={wt("placeholder.key")}
                    value={h.key}
                    onChange={(e) =>
                      onPubHeadersChange((prev) =>
                        prev.map((x) => (x.id === h.id ? { ...x, key: e.target.value } : x)),
                      )
                    }
                    className="field-input font-mono text-[11.5px] h-7 !py-0"
                  />
                  <input
                    type="text"
                    placeholder={wt("placeholder.value")}
                    value={h.value}
                    onChange={(e) =>
                      onPubHeadersChange((prev) =>
                        prev.map((x) => (x.id === h.id ? { ...x, value: e.target.value } : x)),
                      )
                    }
                    className="field-input font-mono text-[11.5px] h-7 !py-0"
                  />
                  <IconButton
                    subtle
                    onClick={() =>
                      onPubHeadersChange((prev) => prev.filter((x) => x.id !== h.id))
                    }
                    aria-label={wt("aria.removeHeader")}
                  >
                    <Trash2 className="w-3 h-3" />
                  </IconButton>
                </div>
              ))}
            </div>
          </div>
        </div>

        <div className="flex items-center justify-between gap-2">
          <span className="text-[11.5px] text-faint font-mono">
            {wt("publish.statusLine", {
              exchange: displayExchangeName(pubExchange),
              rk: pubRoutingKey || wt("display.empty"),
            })}
          </span>
          <Button type="submit" size="sm" variant="primary" disabled={publishing}>
            <Send className="w-3.5 h-3.5" />
            <span>{publishing ? wt("btn.publishing") : wt("btn.publishMessage")}</span>
          </Button>
        </div>
      </form>

      {/* Recent Broker Activity */}
      <LiveStreamDeck
        channelTitle={wt("activity.channelTitle")}
        channels={activityChannels}
        selectedChannel={activityChannel}
        onSelectChannel={onActivityChannelChange}
        streaming={activityStreaming}
        onToggleStreaming={onToggleActivityStreaming}
        filter={activityFilter}
        onFilterChange={onActivityFilterChange}
        onClear={() => {
          const maxSeq = activity.reduce((acc, ev) => Math.max(acc, ev.seq), clearedActivitySeq);
          onClearActivity(maxSeq);
        }}
        events={streamEvents}
        selectedEventId={selectedActivity ? String(selectedActivity.seq) : null}
        onSelectEvent={(ev) => onSelectActivity(activityById.get(ev.id) ?? null)}
        emptyText={wt("activity.empty")}
        streamActions={
          <IconButton
            subtle
            onClick={onRefresh}
            title={wt("action.refreshActivity")}
            aria-label={wt("action.refreshActivity")}
          >
            <RefreshCw className="w-3.5 h-3.5" />
          </IconButton>
        }
      />
    </div>
  );
}
