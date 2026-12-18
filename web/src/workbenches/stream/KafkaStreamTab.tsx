import type { FormEvent, RefObject } from "react";
import { Plus, RefreshCw, Send, Sparkles, Trash2, Waves } from "lucide-react";
import { Button, EmptyState, IconButton } from "@/components/ui";
import {
  LiveStreamDeck,
  type BrowserItem,
  type StreamEventRow,
} from "@/components/workbench";
import { useScopedT } from "@/i18n";
import { kafkaMessages } from "@/i18n/workbenches/kafka";
import type {
  KafkaMessage,
  KafkaTopicInfo,
  QuickProduceLogEntry,
  SeekMode,
} from "./types";
import { msgRowId } from "./utils";

interface KafkaStreamTabProps {
  topics: KafkaTopicInfo[];
  topicChannels: BrowserItem[];
  selectedTopic: string | null;
  onSelectTopic: (name: string) => void;
  streaming: boolean;
  onToggleStreaming: () => void;
  streamFilter: string;
  onStreamFilterChange: (value: string) => void;
  onClearStream: () => void;
  streamEvents: StreamEventRow[];
  selectedMsg: KafkaMessage | null;
  onSelectEvent: (ev: StreamEventRow) => void;
  seekMode: SeekMode;
  onSeekModeChange: (mode: SeekMode) => void;
  seekOffset: string;
  onSeekOffsetChange: (value: string) => void;
  onRefreshStream: () => void;
  onRequestDeleteTopic: (topic: string) => void;
  seeding: boolean;
  onSeedDemo: () => void;
  onOpenNewTopic: () => void;
}

export function KafkaStreamTab({
  topics,
  topicChannels,
  selectedTopic,
  onSelectTopic,
  streaming,
  onToggleStreaming,
  streamFilter,
  onStreamFilterChange,
  onClearStream,
  streamEvents,
  selectedMsg,
  onSelectEvent,
  seekMode,
  onSeekModeChange,
  seekOffset,
  onSeekOffsetChange,
  onRefreshStream,
  onRequestDeleteTopic,
  seeding,
  onSeedDemo,
  onOpenNewTopic,
}: KafkaStreamTabProps) {
  const wt = useScopedT(kafkaMessages);

  if (topics.length === 0) {
    return (
      <div className="flex-1 bg-surface border border-line rounded-[10px] shadow-xs grid place-items-center">
        <EmptyState
          icon={<Waves className="w-4 h-4" />}
          title={wt("empty.noTopicsTitle")}
          description={wt("empty.noTopicsDesc")}
          action={
            <>
              <Button disabled={seeding} onClick={onSeedDemo}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{seeding ? wt("btn.seeding") : wt("btn.seedDemoTopics")}</span>
              </Button>
              <Button variant="primary" onClick={onOpenNewTopic}>
                <Plus className="w-3.5 h-3.5" />
                <span>{wt("btn.newTopic")}</span>
              </Button>
            </>
          }
        />
      </div>
    );
  }

  return (
    <LiveStreamDeck
      channelTitle={wt("stream.channelTitle")}
      channels={topicChannels}
      selectedChannel={selectedTopic}
      onSelectChannel={onSelectTopic}
      streaming={streaming}
      onToggleStreaming={onToggleStreaming}
      filter={streamFilter}
      onFilterChange={onStreamFilterChange}
      onClear={onClearStream}
      events={streamEvents}
      selectedEventId={selectedMsg ? msgRowId(selectedMsg) : null}
      onSelectEvent={onSelectEvent}
      emptyText={
        selectedTopic
          ? wt("stream.emptyInTopic", { topic: selectedTopic })
          : wt("stream.selectTopicHint")
      }
      streamActions={
        <>
          <select
            aria-label={wt("aria.seekMode")}
            value={seekMode}
            onChange={(e) => onSeekModeChange(e.target.value as SeekMode)}
            className="field-input font-mono h-7 !py-0 !px-2 text-[11.5px]"
          >
            <option value="latest">{wt("seek.latest")}</option>
            <option value="earliest">{wt("seek.earliest")}</option>
            <option value="offset">{wt("seek.offset")}</option>
          </select>
          {seekMode === "offset" && (
            <input
              type="number"
              min={0}
              value={seekOffset}
              onChange={(e) => onSeekOffsetChange(e.target.value)}
              aria-label={wt("aria.startOffset")}
              className="field-input font-mono h-7 !py-0 !px-2 text-[11.5px] w-[76px]"
            />
          )}
          <IconButton
            subtle
            onClick={onRefreshStream}
            title={wt("action.refreshStream")}
            aria-label={wt("action.refreshStream")}
          >
            <RefreshCw className="w-3.5 h-3.5" />
          </IconButton>
          {selectedTopic && (
            <IconButton
              subtle
              onClick={() => onRequestDeleteTopic(selectedTopic)}
              title={wt("action.deleteTopicTitle", { topic: selectedTopic })}
              aria-label={wt("action.deleteTopicTitle", { topic: selectedTopic })}
            >
              <Trash2 className="w-3.5 h-3.5 text-err" />
            </IconButton>
          )}
        </>
      }
    />
  );
}

interface QuickProduceFormProps {
  compact: boolean;
  topics: KafkaTopicInfo[];
  topic: string;
  onTopicChange: (value: string) => void;
  msgKey: string;
  onMsgKeyChange: (value: string) => void;
  msgValue: string;
  onMsgValueChange: (value: string) => void;
  onSubmit: (e: FormEvent) => void;
}

export function KafkaQuickProduceForm({
  compact,
  topics,
  topic,
  onTopicChange,
  msgKey,
  onMsgKeyChange,
  msgValue,
  onMsgValueChange,
  onSubmit,
}: QuickProduceFormProps) {
  const wt = useScopedT(kafkaMessages);

  return (
    <form
      onSubmit={onSubmit}
      className={`flex items-center gap-2 ${
        compact ? "w-full" : "px-3.5 py-2 border-t border-line bg-surface shrink-0"
      }`}
    >
      <select
        aria-label={wt("aria.quickProduceTopic")}
        value={topic}
        onChange={(e) => onTopicChange(e.target.value)}
        className="field-input font-mono h-6 !py-0 !px-2 text-[11.5px] max-w-[165px] shrink-0"
      >
        {topics.length === 0 ? (
          <option value="">{wt("dock.noTopics")}</option>
        ) : (
          topics.map((t) => (
            <option key={t.name} value={t.name}>
              {t.name}
            </option>
          ))
        )}
      </select>
      <input
        type="text"
        value={msgKey}
        onChange={(e) => onMsgKeyChange(e.target.value)}
        placeholder={wt("dock.keyPlaceholder")}
        className="w-[110px] sm:w-[130px] shrink-0 border-0 bg-transparent outline-none font-mono text-[12px] text-muted placeholder:text-faint"
      />
      <span className="text-line-strong select-none">|</span>
      <input
        type="text"
        value={msgValue}
        onChange={(e) => onMsgValueChange(e.target.value)}
        autoComplete="off"
        placeholder={wt("dock.valuePlaceholder")}
        className="flex-1 min-w-0 border-0 bg-transparent outline-none font-mono text-[12px] text-ink placeholder:text-faint"
      />
      <Button
        type="submit"
        variant={compact ? "default" : "primary"}
        size="xs"
        disabled={!topic || !msgValue.trim()}
      >
        <Send className="w-3 h-3" />
        <span>{wt("btn.send")}</span>
      </Button>
    </form>
  );
}

interface KafkaQuickProduceLogProps {
  logRef: RefObject<HTMLDivElement | null>;
  entries: QuickProduceLogEntry[];
}

export function KafkaQuickProduceLog({ logRef, entries }: KafkaQuickProduceLogProps) {
  const wt = useScopedT(kafkaMessages);

  return (
    <div
      ref={logRef}
      className="flex-1 overflow-y-auto px-3.5 py-2.5 font-mono text-[12px] flex flex-col gap-1.5 min-h-0"
    >
      {entries.length === 0 ? (
        <div className="text-faint text-[12px]">{wt("dock.emptyHint")}</div>
      ) : (
        entries.map((entry) => (
          <div key={entry.id} className="flex items-center gap-2.5 min-w-0 tnum">
            <span className="text-faint text-[11px] shrink-0">{entry.time}</span>
            <span className="text-ok shrink-0">
              {entry.topic}[P{entry.partition}] #{entry.offset}
            </span>
            {entry.key && <span className="text-muted shrink-0">key={entry.key}</span>}
            <span className="text-ink truncate">{entry.value}</span>
          </div>
        ))
      )}
    </div>
  );
}
