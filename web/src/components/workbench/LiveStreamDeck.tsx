import type { ReactNode } from "react";
import { Pause, Play, Search, Trash2 } from "lucide-react";
import { Button, StatusPill } from "@/components/ui";
import type { BrowserItem } from "./SplitBrowser";

export interface StreamEventRow {
  id: string;
  timestamp: string;
  source: string;
  meta?: string;
  preview: string;
}

interface LiveStreamDeckProps {
  channelTitle: string;
  channels: BrowserItem[];
  selectedChannel: string | null;
  onSelectChannel: (id: string) => void;
  streaming: boolean;
  onToggleStreaming: () => void;
  filter: string;
  onFilterChange: (val: string) => void;
  onClear: () => void;
  events: StreamEventRow[];
  selectedEventId?: string | null;
  onSelectEvent: (ev: StreamEventRow) => void;
  summary?: string;
  streamActions?: ReactNode;
  emptyText?: string;
}

export function LiveStreamDeck({
  channelTitle,
  channels,
  selectedChannel,
  onSelectChannel,
  streaming,
  onToggleStreaming,
  filter,
  onFilterChange,
  onClear,
  events,
  selectedEventId,
  onSelectEvent,
  summary,
  streamActions,
  emptyText = "Waiting for incoming messages...",
}: LiveStreamDeckProps) {
  return (
    <div className="grid grid-cols-1 md:grid-cols-[248px_1fr] gap-3 flex-1 min-w-0 min-h-0">
      {/* Left topics / channels */}
      <div className="bg-surface border border-line rounded-[10px] shadow-xs flex flex-col overflow-hidden min-h-[180px] md:min-h-0">
        <div className="px-3 py-2 border-b border-line bg-subtle text-[12px] font-semibold text-ink flex items-center justify-between">
          <span>{channelTitle}</span>
          <span className="text-[11px] font-mono text-faint tnum">{channels.length}</span>
        </div>
        <div className="flex-1 overflow-y-auto min-h-0">
          {channels.length === 0 ? (
            <div className="px-3.5 py-5 text-[12.5px] text-faint">No channels yet.</div>
          ) : (
            channels.map((ch) => {
              const active = ch.id === selectedChannel;
              return (
                <button
                  key={ch.id}
                  type="button"
                  onClick={() => onSelectChannel(ch.id)}
                  className={`w-full flex items-center justify-between gap-2 px-3 py-2 border-b border-line/70 text-left cursor-pointer transition-colors ${
                    active
                      ? "bg-subtle shadow-[inset_3px_0_0_var(--accent)] text-ink"
                      : "bg-transparent text-ink hover:bg-hover"
                  }`}
                >
                  <span className="font-mono text-[12px] truncate">{ch.label}</span>
                  {ch.badge && (
                    <span className="text-[10px] font-mono px-1.5 py-0.5 rounded-[5px] bg-subtle text-muted shrink-0">
                      {ch.badge}
                    </span>
                  )}
                </button>
              );
            })
          )}
        </div>
      </div>

      {/* Right live stream feed */}
      <div className="bg-surface border border-line rounded-[10px] shadow-xs flex flex-col overflow-hidden min-w-0 min-h-[260px] md:min-h-0">
        <div className="flex items-center justify-between gap-2 px-3 py-2 border-b border-line bg-subtle flex-wrap">
          <div className="flex items-center gap-2 min-w-0">
            <StatusPill
              state={streaming ? "running" : "neutral"}
              label={streaming ? "live" : "paused"}
            />
            <div className="relative flex items-center w-[200px] sm:w-[240px]">
              <Search className="w-[13px] h-[13px] absolute left-2.5 text-faint pointer-events-none" />
              <input
                type="text"
                value={filter}
                onChange={(e) => onFilterChange(e.target.value)}
                placeholder="Filter payload or key..."
                className="field-input font-mono w-full h-7 !py-0 !pl-7 !pr-2 text-[12px]"
              />
            </div>
            {summary && (
              <span className="text-[11.5px] font-mono text-faint tnum whitespace-nowrap">
                {summary}
              </span>
            )}
          </div>
          <div className="flex items-center gap-1.5">
            <Button size="sm" onClick={onToggleStreaming}>
              {streaming ? <Pause className="w-3 h-3" /> : <Play className="w-3 h-3" />}
              <span>{streaming ? "Pause" : "Resume"}</span>
            </Button>
            <Button size="sm" variant="subtle" onClick={onClear}>
              <Trash2 className="w-3 h-3" />
              <span>Clear</span>
            </Button>
            {streamActions}
          </div>
        </div>

        <div className="flex-1 overflow-y-auto min-h-0 divide-y divide-line/70 font-mono text-[12px] tnum">
          {events.length === 0 ? (
            <div className="px-4 py-10 text-center text-faint font-sans text-[12.5px]">
              {emptyText}
            </div>
          ) : (
            events.map((ev) => {
              const selected = ev.id === selectedEventId;
              return (
                <button
                  key={ev.id}
                  type="button"
                  onClick={() => onSelectEvent(ev)}
                  className={`w-full text-left px-3.5 py-2 flex items-center gap-3 cursor-pointer transition-colors ${
                    selected
                      ? "bg-hover shadow-[inset_3px_0_0_var(--accent)]"
                      : "bg-transparent hover:bg-hover/65"
                  }`}
                >
                  <span className="text-faint text-[11px] shrink-0">{ev.timestamp}</span>
                  {ev.meta && (
                    <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted shrink-0">
                      {ev.meta}
                    </span>
                  )}
                  <span className="text-ink font-medium shrink-0 max-w-[180px] truncate">
                    {ev.source}
                  </span>
                  <span className="text-muted truncate flex-1">{ev.preview}</span>
                </button>
              );
            })
          )}
        </div>
      </div>
    </div>
  );
}
