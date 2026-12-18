import { useEffect, useRef } from "react";
import { Send } from "lucide-react";
import { Button } from "@/components/ui";
import { useScopedT } from "@/i18n";
import { rabbitmqMessages } from "@/i18n/workbenches/rabbitmq";
import type { ExchangeInfo, QuickPublishLog } from "./types";

interface QuickPublishFormProps {
  compact: boolean;
  exchanges: ExchangeInfo[];
  displayExchangeName: (name: string) => string;
  suggestRoutingKey: (exchangeName: string) => string;
  qpExchange: string;
  onQpExchangeChange: (value: string) => void;
  qpRoutingKey: string;
  onQpRoutingKeyChange: (value: string) => void;
  qpPayload: string;
  onQpPayloadChange: (value: string) => void;
  onSubmit: (e: React.FormEvent) => void;
}

export function QuickPublishForm({
  compact,
  exchanges,
  displayExchangeName,
  suggestRoutingKey,
  qpExchange,
  onQpExchangeChange,
  qpRoutingKey,
  onQpRoutingKeyChange,
  qpPayload,
  onQpPayloadChange,
  onSubmit,
}: QuickPublishFormProps) {
  const wt = useScopedT(rabbitmqMessages);

  return (
    <form
      onSubmit={onSubmit}
      className={`flex items-center gap-2 ${
        compact ? "w-full" : "px-3.5 py-2 border-t border-line bg-surface shrink-0"
      }`}
    >
      <select
        aria-label={wt("aria.quickPublishExchange")}
        value={qpExchange}
        onChange={(e) => {
          const next = e.target.value;
          onQpExchangeChange(next);
          onQpRoutingKeyChange(suggestRoutingKey(next));
        }}
        className="field-input font-mono h-6 !py-0 !px-2 text-[11.5px] max-w-[165px] shrink-0"
      >
        {exchanges.map((ex) => (
          <option key={ex.name || "__default__"} value={ex.name}>
            {displayExchangeName(ex.name)}
          </option>
        ))}
      </select>
      <input
        type="text"
        value={qpRoutingKey}
        onChange={(e) => onQpRoutingKeyChange(e.target.value)}
        placeholder={wt("dock.routingKeyPlaceholder")}
        className="w-[120px] sm:w-[150px] shrink-0 border-0 bg-transparent outline-none font-mono text-[12px] text-muted placeholder:text-faint"
      />
      <span className="text-line-strong select-none">|</span>
      <input
        type="text"
        data-dock-focus={!compact ? "" : undefined}
        value={qpPayload}
        onChange={(e) => onQpPayloadChange(e.target.value)}
        autoComplete="off"
        placeholder={wt("dock.payloadPlaceholder")}
        className="flex-1 min-w-0 border-0 bg-transparent outline-none font-mono text-[12px] text-ink placeholder:text-faint"
      />
      <Button
        type="submit"
        variant={compact ? "default" : "primary"}
        size="xs"
        disabled={!qpPayload.trim()}
      >
        <Send className="w-3 h-3" />
        <span>{wt("btn.publish")}</span>
      </Button>
    </form>
  );
}

interface QuickPublishLogViewProps {
  logs: QuickPublishLog[];
  dockOpen: boolean;
  displayExchangeName: (name: string) => string;
}

export function QuickPublishLogView({
  logs,
  dockOpen,
  displayExchangeName,
}: QuickPublishLogViewProps) {
  const wt = useScopedT(rabbitmqMessages);
  const logRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (logRef.current) {
      logRef.current.scrollTop = logRef.current.scrollHeight;
    }
  }, [logs, dockOpen]);

  return (
    <div
      ref={logRef}
      className="flex-1 overflow-y-auto px-3.5 py-2.5 font-mono text-[12px] flex flex-col gap-1.5 min-h-0"
    >
      {logs.length === 0 ? (
        <div className="text-faint text-[12px]">{wt("dock.emptyHint")}</div>
      ) : (
        logs.map((entry) => (
          <div key={entry.id} className="flex items-center gap-2.5 min-w-0 tnum">
            <span className="text-faint text-[11px] shrink-0">{entry.time}</span>
            <span className="text-ok shrink-0">
              {displayExchangeName(entry.exchange)} / {entry.routingKey || "*"} ({entry.routed}q)
            </span>
            <span className="text-ink truncate">{entry.payload}</span>
          </div>
        ))
      )}
    </div>
  );
}
