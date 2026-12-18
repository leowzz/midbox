import { useEffect, useMemo, useRef, useState, type FormEvent } from "react";
import { Copy, Plus, Send, Trash2 } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, IconButton, Modal, SlideDrawer } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { kafkaMessages } from "@/i18n/workbenches/kafka";
import type { HeaderDraft, KafkaMessage, KafkaTopicInfo } from "./types";

interface KafkaMessageDrawerProps {
  message: KafkaMessage | null;
  onCopy: (text: string) => void;
  onClose: () => void;
}

export function KafkaMessageDrawer({ message, onCopy, onClose }: KafkaMessageDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(kafkaMessages);

  return (
    <SlideDrawer
      open={message !== null}
      size="lg"
      title={
        message
          ? `${message.topic} · P${message.partition} #${message.offset}`
          : wt("drawer.messageTitle")
      }
      subtitle={message ? new Date(message.timestamp).toISOString() : undefined}
      headerActions={
        message && (
          <Button size="xs" onClick={() => onCopy(message.value)}>
            <Copy className="w-3 h-3" />
            <span>{wt("btn.copyPayload")}</span>
          </Button>
        )
      }
      onClose={onClose}
    >
      {message && (
        <div className="flex flex-col gap-4">
          <KeyValueTable
            keyHeader={wt("drawer.metadataHeader")}
            valueHeader={t("common.value")}
            rows={[
              { key: "topic", value: message.topic },
              { key: "partition", value: String(message.partition) },
              { key: "offset", value: String(message.offset) },
              { key: "timestamp", value: new Date(message.timestamp).toISOString() },
              { key: "key", value: message.key || wt("drawer.nullValue") },
              { key: "size", value: formatBytes(message.size_bytes) },
            ]}
          />

          {message.headers && Object.keys(message.headers).length > 0 && (
            <KeyValueTable
              keyHeader={wt("drawer.headerCol")}
              valueHeader={t("common.value")}
              rows={Object.entries(message.headers).map(([k, v]) => ({
                key: k,
                value: v,
              }))}
            />
          )}

          <JsonCodeBlock
            label={wt("drawer.payloadLabel")}
            value={message.value}
            onCopy={onCopy}
          />
        </div>
      )}
    </SlideDrawer>
  );
}

interface KafkaNewTopicDrawerProps {
  open: boolean;
  brokerAddr: string;
  onCreate: (name: string, partitions: number) => Promise<boolean>;
  onClose: () => void;
}

export function KafkaNewTopicDrawer({
  open,
  brokerAddr,
  onCreate,
  onClose,
}: KafkaNewTopicDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(kafkaMessages);
  const [name, setName] = useState("");
  const [partitions, setPartitions] = useState(3);
  const [creating, setCreating] = useState(false);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    const trimmed = name.trim();
    if (!trimmed) return;
    setCreating(true);
    try {
      const ok = await onCreate(trimmed, Number(partitions) || 3);
      if (ok) {
        setName("");
        onClose();
      }
    } finally {
      setCreating(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      size="sm"
      title={wt("btn.newTopic")}
      subtitle={brokerAddr}
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button
            type="submit"
            form="kafka-new-topic-form"
            variant="primary"
            disabled={creating}
          >
            {creating ? wt("btn.creating") : wt("btn.createTopic")}
          </Button>
        </>
      }
    >
      <form
        id="kafka-new-topic-form"
        onSubmit={(e) => void handleSubmit(e)}
        className="flex flex-col gap-3.5"
      >
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.topicName")}</span>
          <input
            autoFocus
            type="text"
            required
            placeholder="orders.events"
            value={name}
            onChange={(e) => setName(e.target.value)}
            className="field-input font-mono"
          />
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.partitions")}</span>
          <input
            type="number"
            min={1}
            max={64}
            value={partitions}
            onChange={(e) => setPartitions(Number(e.target.value))}
            className="field-input font-mono"
          />
        </label>
      </form>
    </SlideDrawer>
  );
}

export interface ProduceMessagePayload {
  topic: string;
  partition: number;
  key: string;
  value: string;
  headers: Record<string, string>;
}

interface KafkaProduceDrawerProps {
  open: boolean;
  brokerAddr: string;
  topics: KafkaTopicInfo[];
  defaultTopic: string;
  onProduce: (payload: ProduceMessagePayload) => Promise<boolean>;
  onClose: () => void;
}

export function KafkaProduceDrawer({
  open,
  brokerAddr,
  topics,
  defaultTopic,
  onProduce,
  onClose,
}: KafkaProduceDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(kafkaMessages);
  const [topic, setTopic] = useState(defaultTopic);
  const [partition, setPartition] = useState<number>(-1);
  const [msgKey, setMsgKey] = useState("");
  const [msgValue, setMsgValue] = useState('{\n  "event": "ping",\n  "ok": true\n}');
  const [headers, setHeaders] = useState<HeaderDraft[]>([
    { id: 1, key: "source", value: "midbox-console" },
  ]);
  const [producing, setProducing] = useState(false);
  const wasOpenRef = useRef(false);

  useEffect(() => {
    if (open && !wasOpenRef.current) {
      setTopic(defaultTopic);
      setPartition(-1);
    }
    wasOpenRef.current = open;
  }, [defaultTopic, open]);

  const produceTopicObj = useMemo(
    () => topics.find((item) => item.name === topic) ?? null,
    [topic, topics],
  );

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    const target = topic.trim();
    if (!target) return;
    setProducing(true);
    try {
      const headerMap: Record<string, string> = {};
      for (const h of headers) {
        const k = h.key.trim();
        if (k) headerMap[k] = h.value;
      }
      const ok = await onProduce({
        topic: target,
        partition,
        key: msgKey,
        value: msgValue,
        headers: headerMap,
      });
      if (ok) {
        onClose();
      }
    } finally {
      setProducing(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      size="md"
      title={wt("drawer.produceTitle")}
      subtitle={brokerAddr}
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button
            type="submit"
            form="kafka-produce-form"
            variant="primary"
            disabled={producing}
          >
            <Send className="w-3.5 h-3.5" />
            <span>{producing ? wt("btn.sending") : wt("btn.produceMessage")}</span>
          </Button>
        </>
      }
    >
      <form
        id="kafka-produce-form"
        onSubmit={(e) => void handleSubmit(e)}
        className="flex flex-col gap-3.5"
      >
        <div className="grid grid-cols-[1fr_130px] gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("field.topic")}</span>
            {topics.length > 0 ? (
              <select
                value={topic}
                onChange={(e) => {
                  setTopic(e.target.value);
                  setPartition(-1);
                }}
                className="field-input font-mono"
              >
                {topics.map((item) => (
                  <option key={item.name} value={item.name}>
                    {item.name}
                  </option>
                ))}
              </select>
            ) : (
              <input
                type="text"
                required
                value={topic}
                onChange={(e) => setTopic(e.target.value)}
                placeholder="orders.events"
                className="field-input font-mono"
              />
            )}
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("field.partition")}</span>
            <select
              value={partition}
              onChange={(e) => setPartition(Number(e.target.value))}
              className="field-input font-mono"
            >
              <option value={-1}>{wt("field.autoPartition")}</option>
              {(produceTopicObj?.partitions ?? []).map((p) => (
                <option key={p.id} value={p.id}>
                  P{p.id}
                </option>
              ))}
            </select>
          </label>
        </div>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.keyOptional")}</span>
          <input
            type="text"
            placeholder="ord-9001"
            value={msgKey}
            onChange={(e) => setMsgKey(e.target.value)}
            className="field-input font-mono"
          />
        </label>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.payloadLabel")}</span>
          <textarea
            rows={8}
            value={msgValue}
            onChange={(e) => setMsgValue(e.target.value)}
            placeholder='{"event":"order.created"}'
            className="field-input font-mono leading-relaxed"
          />
        </label>

        <div className="flex flex-col gap-2">
          <div className="flex items-center justify-between">
            <span className="text-[12px] font-medium text-muted">{wt("field.headers")}</span>
            <Button
              size="xs"
              variant="subtle"
              onClick={() =>
                setHeaders((prev) => [...prev, { id: Date.now(), key: "", value: "" }])
              }
            >
              <Plus className="w-3 h-3" />
              <span>{wt("btn.addHeader")}</span>
            </Button>
          </div>
          {headers.map((h) => (
            <div key={h.id} className="grid grid-cols-[1fr_1fr_auto] gap-1.5 items-center">
              <input
                type="text"
                placeholder={wt("placeholder.headerKey")}
                value={h.key}
                onChange={(e) =>
                  setHeaders((prev) =>
                    prev.map((x) => (x.id === h.id ? { ...x, key: e.target.value } : x)),
                  )
                }
                className="field-input font-mono text-[12px]"
              />
              <input
                type="text"
                placeholder={wt("placeholder.headerValue")}
                value={h.value}
                onChange={(e) =>
                  setHeaders((prev) =>
                    prev.map((x) => (x.id === h.id ? { ...x, value: e.target.value } : x)),
                  )
                }
                className="field-input font-mono text-[12px]"
              />
              <IconButton
                subtle
                onClick={() => setHeaders((prev) => prev.filter((x) => x.id !== h.id))}
                aria-label={wt("aria.removeHeader")}
              >
                <Trash2 className="w-3.5 h-3.5" />
              </IconButton>
            </div>
          ))}
        </div>
      </form>
    </SlideDrawer>
  );
}

interface KafkaDeleteTopicModalProps {
  topicName: string | null;
  deleting: boolean;
  onConfirm: (name: string) => void;
  onClose: () => void;
}

export function KafkaDeleteTopicModal({
  topicName,
  deleting,
  onConfirm,
  onClose,
}: KafkaDeleteTopicModalProps) {
  const { t } = useI18n();
  const wt = useScopedT(kafkaMessages);

  return (
    <Modal
      open={topicName !== null}
      title={wt("modal.deleteTopicTitle")}
      onClose={() => !deleting && onClose()}
    >
      <div className="px-[18px] py-4 flex flex-col gap-4">
        <p className="m-0 text-[13px] text-muted leading-relaxed">
          {wt("modal.deleteTopicPrefix")}
          <strong className="font-mono text-ink">{topicName}</strong>
          {wt("modal.deleteTopicSuffix")}
        </p>
        <div className="flex items-center justify-end gap-2">
          <Button disabled={deleting} onClick={onClose}>
            {t("common.cancel")}
          </Button>
          <Button
            variant="danger"
            disabled={deleting}
            onClick={() => topicName && onConfirm(topicName)}
          >
            <Trash2 className="w-3.5 h-3.5" />
            <span>{deleting ? t("common.deleting") : wt("modal.deleteTopicTitle")}</span>
          </Button>
        </div>
      </div>
    </Modal>
  );
}
