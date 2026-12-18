import { useState, type FormEvent } from "react";
import { Send } from "lucide-react";
import { Button, SlideDrawer } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { natsMessages } from "@/i18n/workbenches/nats";
import { HeaderPairsEditor } from "./HeaderPairsEditor";
import type { HeaderPair, PublishPresetEvent } from "./types";
import { headerMapToPairs, pairsToHeaderMap } from "./utils";

interface PublishDrawerProps {
  open: boolean;
  serviceAddr: string;
  presetEvent: PublishPresetEvent | null;
  onClose: () => void;
  onPublish: (
    subject: string,
    payload: string,
    replyTo?: string,
    headers?: Record<string, string>,
  ) => Promise<boolean>;
}

export function PublishDrawer({
  open,
  serviceAddr,
  presetEvent,
  onClose,
  onPublish,
}: PublishDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(natsMessages);

  const [pubSubject, setPubSubject] = useState("orders.created");
  const [pubReplyTo, setPubReplyTo] = useState("");
  const [pubHeaders, setPubHeaders] = useState<HeaderPair[]>([
    { id: 1, key: "Content-Type", value: "application/json" },
  ]);
  const [pubPayload, setPubPayload] = useState(
    '{\n  "order_id": "ORD-10999",\n  "amount_cents": 4900\n}',
  );
  const [publishing, setPublishing] = useState(false);
  const [appliedPresetSeq, setAppliedPresetSeq] = useState(0);

  if (presetEvent && presetEvent.seq !== appliedPresetSeq) {
    setAppliedPresetSeq(presetEvent.seq);
    setPubSubject(presetEvent.preset.subject);
    setPubReplyTo(presetEvent.preset.replyTo || "");
    setPubHeaders(headerMapToPairs(presetEvent.preset.headers));
    setPubPayload(presetEvent.preset.payload);
  }

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setPublishing(true);
    try {
      const ok = await onPublish(
        pubSubject,
        pubPayload,
        pubReplyTo,
        pairsToHeaderMap(pubHeaders),
      );
      if (ok) onClose();
    } finally {
      setPublishing(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={wt("drawer.publishTitle")}
      subtitle={`nats://${serviceAddr}`}
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button
            type="submit"
            form="nats-publish-form"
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
        id="nats-publish-form"
        noValidate
        onSubmit={(e) => void handleSubmit(e)}
        className="flex flex-col gap-4"
      >
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.subject")}</span>
          <input
            autoFocus
            type="text"
            required
            placeholder="orders.created"
            value={pubSubject}
            onChange={(e) => setPubSubject(e.target.value)}
            className="field-input font-mono"
          />
        </label>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">
            {wt("field.replyToOptional")}
          </span>
          <input
            type="text"
            placeholder="_INBOX.reply.1"
            value={pubReplyTo}
            onChange={(e) => setPubReplyTo(e.target.value)}
            className="field-input font-mono"
          />
        </label>

        <HeaderPairsEditor pairs={pubHeaders} setPairs={setPubHeaders} />

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.payloadLabel")}</span>
          <textarea
            rows={8}
            placeholder='{"order_id":"ORD-10482"}'
            value={pubPayload}
            onChange={(e) => setPubPayload(e.target.value)}
            className="field-input font-mono leading-relaxed"
          />
        </label>
      </form>
    </SlideDrawer>
  );
}
