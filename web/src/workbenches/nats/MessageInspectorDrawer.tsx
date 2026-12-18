import { useState } from "react";
import { Copy, Repeat2 } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, IconButton, SegmentedTabs, SlideDrawer } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { natsMessages } from "@/i18n/workbenches/nats";
import type { NatsHistoryMessage, PublishPreset } from "./types";
import { formatHexDump, formatLocalTimestamp } from "./utils";

interface MessageInspectorDrawerProps {
  message: NatsHistoryMessage | null;
  onClose: () => void;
  onCopy: (text: string) => void;
  onEditRepublish: (preset: PublishPreset) => void;
  onRepublish: (msg: NatsHistoryMessage) => void;
}

export function MessageInspectorDrawer({
  message,
  onClose,
  onCopy,
  onEditRepublish,
  onRepublish,
}: MessageInspectorDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(natsMessages);
  const [payloadViewMode, setPayloadViewMode] = useState<"formatted" | "hex">("formatted");
  const [prevMessage, setPrevMessage] = useState<NatsHistoryMessage | null>(null);

  if (message !== prevMessage) {
    setPrevMessage(message);
    if (message) {
      setPayloadViewMode(message.is_binary ? "hex" : "formatted");
    }
  }

  return (
    <SlideDrawer
      open={message !== null}
      title={message ? message.subject : wt("drawer.messageTitle")}
      subtitle={
        message
          ? `seq #${message.seq} · ${formatBytes(message.size)}${message.reply_to ? ` · reply-to ${message.reply_to}` : ""}`
          : undefined
      }
      size="lg"
      onClose={onClose}
      headerActions={
        message && (
          <IconButton
            subtle
            onClick={() => onCopy(message.subject)}
            title={wt("drawer.copySubject")}
            aria-label={wt("drawer.copySubject")}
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
                  const m = message;
                  onClose();
                  onEditRepublish({
                    subject: m.subject,
                    replyTo: m.reply_to,
                    headers: m.headers,
                    payload: m.payload,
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
              { key: "subject", value: message.subject },
              { key: "reply_to", value: message.reply_to || "-" },
              { key: "client_name", value: message.client_name || "-" },
              { key: "size", value: formatBytes(message.size) },
              { key: "timestamp", value: formatLocalTimestamp(message.ts) },
              ...(message.status ? [{ key: "status", value: message.status }] : []),
            ]}
          />

          {message.headers && Object.keys(message.headers).length > 0 && (
            <div className="flex flex-col gap-2">
              <span className="text-[12px] font-semibold text-ink">
                {wt("drawer.headersCount", {
                  count: Object.keys(message.headers).length,
                })}
              </span>
              <KeyValueTable
                keyHeader={wt("drawer.headerCol")}
                valueHeader={t("common.value")}
                rows={Object.entries(message.headers).map(([k, v]) => ({
                  key: k,
                  value: v,
                }))}
              />
            </div>
          )}

          <div className="flex items-center justify-between gap-2">
            <span className="text-[12px] font-semibold text-ink">{wt("drawer.payload")}</span>
            <SegmentedTabs
              items={[
                { id: "formatted", label: "JSON / UTF-8" },
                { id: "hex", label: "Hex" },
              ]}
              value={payloadViewMode}
              onChange={(id) => setPayloadViewMode(id as "formatted" | "hex")}
            />
          </div>

          {payloadViewMode === "formatted" ? (
            <JsonCodeBlock
              value={message.payload}
              onCopy={onCopy}
              maxHeight="max-h-[340px]"
            />
          ) : (
            <JsonCodeBlock
              label={`HEX · ${formatBytes(message.size)}`}
              value={formatHexDump(message.payload_b64, message.payload, wt("payload.emptyHex"))}
              onCopy={onCopy}
              maxHeight="max-h-[340px]"
            />
          )}
        </div>
      )}
    </SlideDrawer>
  );
}
