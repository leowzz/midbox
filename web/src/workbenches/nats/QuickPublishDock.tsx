import { useEffect, useRef, type FormEvent } from "react";
import { Send } from "lucide-react";
import { Button } from "@/components/ui";
import { useScopedT } from "@/i18n";
import { natsMessages } from "@/i18n/workbenches/nats";
import type { PublishHistoryEntry } from "./types";

interface QuickPublishBarProps {
  compact: boolean;
  subject: string;
  payload: string;
  onSubjectChange: (value: string) => void;
  onPayloadChange: (value: string) => void;
  onSubmit: (e: FormEvent) => void;
}

export function QuickPublishBar({
  compact,
  subject,
  payload,
  onSubjectChange,
  onPayloadChange,
  onSubmit,
}: QuickPublishBarProps) {
  const wt = useScopedT(natsMessages);

  return (
    <form
      onSubmit={onSubmit}
      className={`flex items-center gap-2 ${
        compact ? "w-full" : "px-3.5 py-2 border-t border-line bg-surface shrink-0"
      }`}
    >
      <span className="font-mono text-ok font-bold text-[11.5px] shrink-0">PUB</span>
      <input
        type="text"
        value={subject}
        onChange={(e) => onSubjectChange(e.target.value)}
        placeholder="orders.created"
        aria-label={wt("dock.subjectAria")}
        className="field-input font-mono w-[170px] sm:w-[215px] h-6 !py-0 !px-2 text-[11.5px] shrink-0"
      />
      <input
        type="text"
        data-dock-focus={!compact ? "" : undefined}
        value={payload}
        onChange={(e) => onPayloadChange(e.target.value)}
        placeholder={wt("dock.payloadPlaceholder")}
        aria-label={wt("dock.payloadAria")}
        className="flex-1 min-w-0 border-0 bg-transparent outline-none font-mono text-[12px] text-ink placeholder:text-faint"
      />
      <Button type="submit" variant={compact ? "default" : "primary"} size="xs">
        <Send className="w-3 h-3" />
        <span>{wt("btn.send")}</span>
      </Button>
    </form>
  );
}

interface QuickPublishDockBodyProps {
  dockOpen: boolean;
  publishHistory: PublishHistoryEntry[];
  subject: string;
  payload: string;
  onSubjectChange: (value: string) => void;
  onPayloadChange: (value: string) => void;
  onSubmit: (e: FormEvent) => void;
}

export function QuickPublishDockBody({
  dockOpen,
  publishHistory,
  subject,
  payload,
  onSubjectChange,
  onPayloadChange,
  onSubmit,
}: QuickPublishDockBodyProps) {
  const wt = useScopedT(natsMessages);
  const dockLogRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (dockLogRef.current) {
      dockLogRef.current.scrollTop = dockLogRef.current.scrollHeight;
    }
  }, [publishHistory, dockOpen]);

  return (
    <>
      <div
        ref={dockLogRef}
        className="flex-1 overflow-y-auto px-3.5 py-2.5 font-mono text-[12px] flex flex-col gap-1.5 min-h-0 tnum"
      >
        {publishHistory.length === 0 ? (
          <div className="text-faint text-[12px]">{wt("dock.emptyHint")}</div>
        ) : (
          publishHistory.map((entry) => (
            <div key={entry.id} className="flex items-center gap-2 text-[11.5px]">
              <span className="text-faint shrink-0">{entry.ts}</span>
              {entry.headersCount > 0 && (
                <span className="px-1.5 py-0.5 rounded-[4px] bg-subtle border border-line text-muted text-[10px] shrink-0">
                  H:{entry.headersCount}
                </span>
              )}
              <span className="text-ink font-medium shrink-0">{entry.subject}</span>
              <span className="text-muted truncate flex-1">{entry.payload}</span>
              <span className="text-faint text-[10.5px] shrink-0">
                {wt(entry.matched === 1 ? "dock.subCountOne" : "dock.subCountMany", {
                  count: entry.matched,
                })}
              </span>
            </div>
          ))
        )}
      </div>
      <QuickPublishBar
        compact={false}
        subject={subject}
        payload={payload}
        onSubjectChange={onSubjectChange}
        onPayloadChange={onPayloadChange}
        onSubmit={onSubmit}
      />
    </>
  );
}
