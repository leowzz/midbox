import { useMemo } from "react";
import { RefreshCw, Sparkles, Trash2 } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, IconButton, Modal } from "@/components/ui";
import {
  LiveStreamDeck,
  type BrowserItem,
  type StreamEventRow,
} from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { natsMessages } from "@/i18n/workbenches/nats";
import type { NatsHistoryMessage, NatsSubjectSummary } from "./types";
import { compactPreview, formatClock } from "./utils";

interface StreamTabProps {
  subjects: NatsSubjectSummary[];
  subjectFilter: string;
  onSelectSubjectFilter: (next: string) => void;
  streaming: boolean;
  onToggleStreaming: () => void;
  searchQuery: string;
  onSearchQueryChange: (value: string) => void;
  messages: NatsHistoryMessage[];
  totalInRing: number;
  selectedMessage: NatsHistoryMessage | null;
  onSelectMessage: (msg: NatsHistoryMessage) => void;
  seeding: boolean;
  onSeedDemo: () => void;
  onReloadRing: () => void;
  onRequestClear: () => void;
}

export function StreamTab({
  subjects,
  subjectFilter,
  onSelectSubjectFilter,
  streaming,
  onToggleStreaming,
  searchQuery,
  onSearchQueryChange,
  messages,
  totalInRing,
  selectedMessage,
  onSelectMessage,
  seeding,
  onSeedDemo,
  onReloadRing,
  onRequestClear,
}: StreamTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(natsMessages);

  // Build subject & wildcard prefix channel tree for LiveStreamDeck left rail
  const channelItems = useMemo<BrowserItem[]>(() => {
    const totalMsgs = subjects.reduce((acc, s) => acc + s.msg_count, 0);
    const items: BrowserItem[] = [
      {
        id: ">",
        label: wt("stream.allSubjects"),
        badge: totalMsgs > 0 ? String(totalMsgs) : undefined,
      },
    ];

    const prefixCounts = new Map<string, number>();
    for (const s of subjects) {
      const dot = s.subject.indexOf(".");
      if (dot > 0) {
        const prefix = `${s.subject.slice(0, dot)}.>`;
        prefixCounts.set(prefix, (prefixCounts.get(prefix) || 0) + Math.max(1, s.msg_count));
      }
    }

    const sortedPrefixes = Array.from(prefixCounts.entries()).sort(([a], [b]) =>
      a.localeCompare(b),
    );
    for (const [prefix, count] of sortedPrefixes) {
      items.push({
        id: prefix,
        label: prefix,
        badge: String(count),
      });
    }

    for (const s of subjects) {
      items.push({
        id: s.subject,
        label: s.subject,
        badge:
          s.subscribers > 0
            ? wt("stream.subjectBadge", { subs: s.subscribers, count: s.msg_count })
            : String(s.msg_count),
      });
    }

    if (subjectFilter && !items.some((it) => it.id === subjectFilter)) {
      items.splice(1, 0, {
        id: subjectFilter,
        label: subjectFilter,
        badge: wt("stream.filterBadge"),
      });
    }

    return items;
  }, [subjects, subjectFilter, wt]);

  const streamEvents = useMemo<StreamEventRow[]>(() => {
    return messages.map((m) => {
      const hdrCount = m.headers ? Object.keys(m.headers).length : 0;
      const metaParts: string[] = [];
      if (hdrCount > 0) metaParts.push(`H:${hdrCount}`);
      if (m.reply_to) metaParts.push("REQ");
      if (m.status) metaParts.push(m.status);
      metaParts.push(formatBytes(m.size));
      return {
        id: String(m.seq),
        timestamp: formatClock(m.ts),
        source: m.subject,
        meta: metaParts.join(" · "),
        preview: compactPreview(
          m.payload,
          m.is_binary,
          m.size,
          (size) => wt("preview.binary", { size }),
          wt("preview.empty"),
        ),
      };
    });
  }, [messages, wt]);

  const messageById = useMemo(() => {
    const map = new Map<string, NatsHistoryMessage>();
    for (const m of messages) map.set(String(m.seq), m);
    return map;
  }, [messages]);

  return (
    <LiveStreamDeck
      channelTitle={wt("stream.channelTitle")}
      channels={channelItems}
      selectedChannel={subjectFilter}
      onSelectChannel={(id) => onSelectSubjectFilter(id)}
      streaming={streaming}
      onToggleStreaming={onToggleStreaming}
      filter={searchQuery}
      onFilterChange={onSearchQueryChange}
      onClear={onRequestClear}
      events={streamEvents}
      summary={
        subjectFilter !== ">" || searchQuery.trim() !== ""
          ? wt("stream.summaryFiltered", { shown: messages.length, total: totalInRing })
          : wt("stream.summaryRing", { total: totalInRing })
      }
      selectedEventId={selectedMessage ? String(selectedMessage.seq) : null}
      onSelectEvent={(ev) => {
        const found = messageById.get(ev.id);
        if (found) {
          onSelectMessage(found);
        }
      }}
      streamActions={
        <>
          <Button size="sm" variant="subtle" disabled={seeding} onClick={onSeedDemo}>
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

interface ClearHistoryModalProps {
  open: boolean;
  totalInRing: number;
  clearing: boolean;
  onClose: () => void;
  onConfirm: () => void;
}

export function ClearHistoryModal({
  open,
  totalInRing,
  clearing,
  onClose,
  onConfirm,
}: ClearHistoryModalProps) {
  const { t } = useI18n();
  const wt = useScopedT(natsMessages);

  return (
    <Modal open={open} title={wt("modal.clearTitle")} onClose={onClose}>
      <div className="px-[18px] py-4 flex flex-col gap-4">
        <p className="m-0 text-[13px] text-muted leading-relaxed">
          {wt("modal.clearPromptPrefix")}
          <strong className="text-ink font-mono">{totalInRing.toLocaleString()}</strong>
          {wt(totalInRing === 1 ? "modal.clearPromptSuffixOne" : "modal.clearPromptSuffixMany")}
        </p>
        <div className="flex items-center justify-end gap-2">
          <Button onClick={onClose} disabled={clearing}>
            {t("common.cancel")}
          </Button>
          <Button variant="danger" disabled={clearing} onClick={onConfirm}>
            <Trash2 className="w-3.5 h-3.5" />
            <span>{clearing ? wt("btn.clearing") : wt("btn.clearAll")}</span>
          </Button>
        </div>
      </div>
    </Modal>
  );
}
