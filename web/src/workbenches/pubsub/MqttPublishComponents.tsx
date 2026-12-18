import { useEffect, useRef } from "react";
import { Send } from "lucide-react";
import { Button, SegmentedTabs, SlideDrawer } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { mqttMessages } from "@/i18n/workbenches/mqtt";
import type { PublishHistoryEntry } from "./types";

interface MqttQuickPublishBarProps {
  compact: boolean;
  topic: string;
  payload: string;
  qos: number;
  retain: boolean;
  onTopicChange: (next: string) => void;
  onPayloadChange: (next: string) => void;
  onQosChange: (next: number) => void;
  onRetainChange: (next: boolean) => void;
  onSubmit: (e: React.FormEvent) => void;
}

export function MqttQuickPublishBar({
  compact,
  topic,
  payload,
  qos,
  retain,
  onTopicChange,
  onPayloadChange,
  onQosChange,
  onRetainChange,
  onSubmit,
}: MqttQuickPublishBarProps) {
  const wt = useScopedT(mqttMessages);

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
        value={topic}
        onChange={(e) => onTopicChange(e.target.value)}
        placeholder={wt("dock.topicPlaceholder")}
        aria-label={wt("dock.topicAria")}
        className="field-input font-mono w-[170px] sm:w-[210px] h-6 !py-0 !px-2 text-[11.5px] shrink-0"
      />
      <input
        type="text"
        value={payload}
        onChange={(e) => onPayloadChange(e.target.value)}
        placeholder={wt("dock.payloadPlaceholder")}
        aria-label={wt("dock.payloadAria")}
        className="flex-1 min-w-0 border-0 bg-transparent outline-none font-mono text-[12px] text-ink placeholder:text-faint"
      />
      <select
        aria-label={wt("dock.qosAria")}
        value={qos}
        onChange={(e) => onQosChange(Number(e.target.value))}
        className="field-input font-mono h-6 !py-0 !px-1.5 text-[11px] shrink-0"
      >
        <option value={0}>QoS 0</option>
        <option value={1}>QoS 1</option>
        <option value={2}>QoS 2</option>
      </select>
      <label className="inline-flex items-center gap-1 text-[11px] font-mono text-muted cursor-pointer shrink-0 select-none">
        <input
          type="checkbox"
          checked={retain}
          onChange={(e) => onRetainChange(e.target.checked)}
          className="accent-[var(--accent)]"
        />
        <span>{wt("field.retainShort")}</span>
      </label>
      <Button type="submit" variant={compact ? "default" : "primary"} size="xs">
        <Send className="w-3 h-3" />
        <span>{wt("btn.send")}</span>
      </Button>
    </form>
  );
}

interface MqttQuickPublishHistoryProps {
  publishHistory: PublishHistoryEntry[];
  dockOpen: boolean;
}

export function MqttQuickPublishHistory({
  publishHistory,
  dockOpen,
}: MqttQuickPublishHistoryProps) {
  const wt = useScopedT(mqttMessages);
  const dockLogRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (dockLogRef.current) {
      dockLogRef.current.scrollTop = dockLogRef.current.scrollHeight;
    }
  }, [publishHistory, dockOpen]);

  return (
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
            <span className="px-1.5 py-0.5 rounded-[4px] bg-subtle border border-line text-muted text-[10px] shrink-0">
              Q{entry.qos}
              {entry.retain ? " · RET" : ""}
            </span>
            <span className="text-ink font-medium shrink-0">{entry.topic}</span>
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
  );
}

interface MqttPublishDrawerProps {
  open: boolean;
  brokerSubtitle: string;
  topic: string;
  payload: string;
  qos: number;
  retain: boolean;
  publishing: boolean;
  onTopicChange: (next: string) => void;
  onPayloadChange: (next: string) => void;
  onQosChange: (next: number) => void;
  onRetainChange: (next: boolean) => void;
  onClose: () => void;
  onSubmit: (e: React.FormEvent) => void;
}

export function MqttPublishDrawer({
  open,
  brokerSubtitle,
  topic,
  payload,
  qos,
  retain,
  publishing,
  onTopicChange,
  onPayloadChange,
  onQosChange,
  onRetainChange,
  onClose,
  onSubmit,
}: MqttPublishDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(mqttMessages);

  return (
    <SlideDrawer
      open={open}
      title={wt("drawer.publishTitle")}
      subtitle={brokerSubtitle}
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button
            type="submit"
            form="mqtt-publish-form"
            variant="primary"
            disabled={publishing}
          >
            <Send className="w-3.5 h-3.5" />
            <span>{publishing ? wt("btn.publishing") : wt("btn.publish")}</span>
          </Button>
        </>
      }
    >
      <form
        id="mqtt-publish-form"
        onSubmit={onSubmit}
        className="flex flex-col gap-4"
      >
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.topic")}</span>
          <input
            autoFocus
            type="text"
            required
            placeholder="factory/line-a/temp"
            value={topic}
            onChange={(e) => onTopicChange(e.target.value)}
            className="field-input font-mono"
          />
        </label>

        <div className="flex items-center justify-between gap-3 flex-wrap">
          <div className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("field.qosLevel")}</span>
            <SegmentedTabs
              items={[
                { id: "0", label: "QoS 0" },
                { id: "1", label: "QoS 1" },
                { id: "2", label: "QoS 2" },
              ]}
              value={String(qos)}
              onChange={(id) => onQosChange(Number(id))}
            />
          </div>

          <label className="inline-flex items-center gap-2 text-[12.5px] font-medium text-ink cursor-pointer mt-4 select-none">
            <input
              type="checkbox"
              checked={retain}
              onChange={(e) => onRetainChange(e.target.checked)}
              className="accent-[var(--accent)] w-3.5 h-3.5"
            />
            <span>{wt("field.retainMessage")}</span>
          </label>
        </div>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.payloadLabel")}</span>
          <textarea
            rows={9}
            placeholder='{"sensor":"T-104","celsius":68.4}'
            value={payload}
            onChange={(e) => onPayloadChange(e.target.value)}
            className="field-input font-mono leading-relaxed"
          />
        </label>
      </form>
    </SlideDrawer>
  );
}
