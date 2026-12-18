import { useMemo } from "react";
import { RefreshCw, Sparkles } from "lucide-react";
import { Button, IconButton } from "@/components/ui";
import {
  LiveStreamDeck,
  type BrowserItem,
  type StreamEventRow,
} from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mqttMessages } from "@/i18n/workbenches/mqtt";
import type { MqttStreamMessage, MqttTopicSummary } from "./types";
import { compactPreview, formatClock } from "./utils";

interface MqttStreamTabProps {
  topics: MqttTopicSummary[];
  topicFilter: string;
  onSelectTopicFilter: (next: string) => void;
  streaming: boolean;
  onToggleStreaming: () => void;
  payloadFilter: string;
  onPayloadFilterChange: (next: string) => void;
  messages: MqttStreamMessage[];
  onClearMessages: () => void;
  selectedMessage: MqttStreamMessage | null;
  onSelectMessage: (msg: MqttStreamMessage) => void;
  onSeedDemo: () => void;
  onReloadRing: () => void;
}

export function MqttStreamTab({
  topics,
  topicFilter,
  onSelectTopicFilter,
  streaming,
  onToggleStreaming,
  payloadFilter,
  onPayloadFilterChange,
  messages,
  onClearMessages,
  selectedMessage,
  onSelectMessage,
  onSeedDemo,
  onReloadRing,
}: MqttStreamTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(mqttMessages);

  // Build interactive topic tree + wildcard prefix channels for LiveStreamDeck left rail
  const channelItems = useMemo<BrowserItem[]>(() => {
    const totalMsgs = topics.reduce((acc, item) => acc + item.msg_count, 0);
    const items: BrowserItem[] = [
      {
        id: "#",
        label: wt("stream.allTopics"),
        badge: totalMsgs > 0 ? String(totalMsgs) : undefined,
      },
    ];

    const prefixCounts = new Map<string, number>();
    for (const item of topics) {
      const slash = item.topic.indexOf("/");
      if (slash > 0) {
        const prefix = `${item.topic.slice(0, slash)}/#`;
        prefixCounts.set(prefix, (prefixCounts.get(prefix) || 0) + Math.max(1, item.msg_count));
      }
    }

    const sortedPrefixes = Array.from(prefixCounts.entries()).sort(([a], [b]) =>
      a.localeCompare(b),
    );
    for (const [prefix, count] of sortedPrefixes) {
      items.push({
        id: prefix,
        label: prefix,
        badge: `${count}`,
      });
    }

    for (const item of topics) {
      items.push({
        id: item.topic,
        label: item.topic,
        badge: item.retained ? `RET · ${item.msg_count}` : String(item.msg_count),
      });
    }

    // If user typed a custom wildcard filter not already listed, pin it near top
    if (topicFilter && !items.some((it) => it.id === topicFilter)) {
      items.splice(1, 0, {
        id: topicFilter,
        label: topicFilter,
        badge: wt("stream.filterBadge"),
      });
    }

    return items;
  }, [topics, topicFilter, wt]);

  const filteredStreamEvents = useMemo<StreamEventRow[]>(() => {
    const q = payloadFilter.trim().toLowerCase();
    return messages
      .filter((m) => {
        if (!q) return true;
        return (
          m.topic.toLowerCase().includes(q) ||
          m.payload.toLowerCase().includes(q) ||
          m.client_id.toLowerCase().includes(q)
        );
      })
      .map((m) => ({
        id: String(m.seq),
        timestamp: formatClock(m.ts),
        source: m.topic,
        meta: `Q${m.qos}${m.retain ? " · RET" : ""}`,
        preview: compactPreview(
          m.payload,
          m.is_binary,
          m.size,
          (size) => wt("preview.binary", { size }),
          wt("preview.empty"),
        ),
      }));
  }, [messages, payloadFilter, wt]);

  const messageById = useMemo(() => {
    const map = new Map<string, MqttStreamMessage>();
    for (const m of messages) map.set(String(m.seq), m);
    return map;
  }, [messages]);

  return (
    <LiveStreamDeck
      channelTitle={wt("stream.channelTitle")}
      channels={channelItems}
      selectedChannel={topicFilter}
      onSelectChannel={onSelectTopicFilter}
      streaming={streaming}
      onToggleStreaming={onToggleStreaming}
      filter={payloadFilter}
      onFilterChange={onPayloadFilterChange}
      onClear={onClearMessages}
      events={filteredStreamEvents}
      selectedEventId={selectedMessage ? String(selectedMessage.seq) : null}
      onSelectEvent={(ev) => {
        const found = messageById.get(ev.id);
        if (found) onSelectMessage(found);
      }}
      streamActions={
        <>
          <Button size="sm" variant="subtle" onClick={onSeedDemo}>
            <Sparkles className="w-3 h-3" />
            <span>{t("common.seedDemo")}</span>
          </Button>
          <IconButton
            subtle
            onClick={onReloadRing}
            title={wt("stream.reloadRing")}
            aria-label={wt("stream.reloadRing")}
          >
            <RefreshCw className="w-3.5 h-3.5" />
          </IconButton>
        </>
      }
      emptyText={
        messages.length === 0 ? wt("stream.emptyNoMessages") : wt("stream.emptyNoMatch")
      }
    />
  );
}
