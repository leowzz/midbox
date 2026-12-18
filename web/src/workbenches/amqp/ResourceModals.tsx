import { useEffect, useState } from "react";
import { Link2, Plus, Trash2 } from "lucide-react";
import { Button, IconButton, Modal, SlideDrawer } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { rabbitmqMessages } from "@/i18n/workbenches/rabbitmq";
import type { ExchangeInfo, ExchangeType, HeaderDraft, QueueInfo } from "./types";

export interface CreateQueuePayload {
  name: string;
  durable: boolean;
  auto_delete: boolean;
  dlx?: string;
  dlx_routing_key?: string;
  message_ttl_ms?: number;
}

interface CreateQueueDrawerProps {
  open: boolean;
  brokerAddr: string;
  onClose: () => void;
  onSubmit: (payload: CreateQueuePayload) => Promise<boolean>;
}

export function CreateQueueDrawer({
  open,
  brokerAddr,
  onClose,
  onSubmit,
}: CreateQueueDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(rabbitmqMessages);

  const [nqName, setNqName] = useState("");
  const [nqDurable, setNqDurable] = useState(true);
  const [nqAutoDelete, setNqAutoDelete] = useState(false);
  const [nqDlx, setNqDlx] = useState("");
  const [nqDlxRK, setNqDlxRK] = useState("");
  const [nqTtl, setNqTtl] = useState("");
  const [creatingQueue, setCreatingQueue] = useState(false);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setCreatingQueue(true);
    try {
      const payload: CreateQueuePayload = {
        name: nqName.trim(),
        durable: nqDurable,
        auto_delete: nqAutoDelete,
      };
      if (nqDlx.trim()) payload.dlx = nqDlx.trim();
      if (nqDlxRK.trim()) payload.dlx_routing_key = nqDlxRK.trim();
      if (nqTtl.trim() && Number(nqTtl) > 0) payload.message_ttl_ms = Number(nqTtl);

      const ok = await onSubmit(payload);
      if (ok) {
        setNqName("");
        setNqDlx("");
        setNqDlxRK("");
        setNqTtl("");
      }
    } finally {
      setCreatingQueue(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      size="sm"
      title={wt("btn.newQueue")}
      subtitle={brokerAddr}
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button
            type="submit"
            form="rabbitmq-new-queue-form"
            variant="primary"
            disabled={creatingQueue}
          >
            {creatingQueue ? wt("btn.declaring") : wt("btn.declareQueue")}
          </Button>
        </>
      }
    >
      <form
        id="rabbitmq-new-queue-form"
        onSubmit={(e) => void handleSubmit(e)}
        className="flex flex-col gap-3.5"
      >
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.queueNameAuto")}</span>
          <input
            autoFocus
            type="text"
            placeholder="orders.processing"
            value={nqName}
            onChange={(e) => setNqName(e.target.value)}
            className="field-input font-mono"
          />
        </label>

        <div className="flex items-center gap-4">
          <label className="inline-flex items-center gap-2 text-[12.5px] text-ink cursor-pointer">
            <input
              type="checkbox"
              checked={nqDurable}
              onChange={(e) => setNqDurable(e.target.checked)}
            />
            <span>{wt("field.durable")}</span>
          </label>
          <label className="inline-flex items-center gap-2 text-[12.5px] text-ink cursor-pointer">
            <input
              type="checkbox"
              checked={nqAutoDelete}
              onChange={(e) => setNqAutoDelete(e.target.checked)}
            />
            <span>{wt("field.autoDelete")}</span>
          </label>
        </div>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.dlxOptional")}</span>
          <input
            type="text"
            placeholder="dlx.dead-letters"
            value={nqDlx}
            onChange={(e) => setNqDlx(e.target.value)}
            className="field-input font-mono"
          />
        </label>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.dlxRkOptional")}</span>
          <input
            type="text"
            placeholder="orders.dead"
            value={nqDlxRK}
            onChange={(e) => setNqDlxRK(e.target.value)}
            className="field-input font-mono"
          />
        </label>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.ttlOptional")}</span>
          <input
            type="number"
            min={0}
            placeholder="60000"
            value={nqTtl}
            onChange={(e) => setNqTtl(e.target.value)}
            className="field-input font-mono"
          />
        </label>
      </form>
    </SlideDrawer>
  );
}

export interface CreateExchangePayload {
  name: string;
  type: ExchangeType;
  durable: boolean;
  auto_delete: boolean;
}

interface CreateExchangeDrawerProps {
  open: boolean;
  brokerAddr: string;
  onClose: () => void;
  onSubmit: (payload: CreateExchangePayload) => Promise<boolean>;
}

export function CreateExchangeDrawer({
  open,
  brokerAddr,
  onClose,
  onSubmit,
}: CreateExchangeDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(rabbitmqMessages);

  const [neName, setNeName] = useState("");
  const [neType, setNeType] = useState<ExchangeType>("topic");
  const [neDurable, setNeDurable] = useState(true);
  const [neAutoDelete, setNeAutoDelete] = useState(false);
  const [creatingExchange, setCreatingExchange] = useState(false);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const name = neName.trim();
    if (!name) return;
    setCreatingExchange(true);
    try {
      const ok = await onSubmit({
        name,
        type: neType,
        durable: neDurable,
        auto_delete: neAutoDelete,
      });
      if (ok) {
        setNeName("");
      }
    } finally {
      setCreatingExchange(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      size="sm"
      title={wt("btn.newExchange")}
      subtitle={brokerAddr}
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button
            type="submit"
            form="rabbitmq-new-exchange-form"
            variant="primary"
            disabled={creatingExchange}
          >
            {creatingExchange ? wt("btn.declaring") : wt("btn.declareExchange")}
          </Button>
        </>
      }
    >
      <form
        id="rabbitmq-new-exchange-form"
        onSubmit={(e) => void handleSubmit(e)}
        className="flex flex-col gap-3.5"
      >
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.exchangeName")}</span>
          <input
            autoFocus
            type="text"
            required
            placeholder="events.topic"
            value={neName}
            onChange={(e) => setNeName(e.target.value)}
            className="field-input font-mono"
          />
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.type")}</span>
          <select
            value={neType}
            onChange={(e) => setNeType(e.target.value as ExchangeType)}
            className="field-input font-mono"
          >
            <option value="direct">direct</option>
            <option value="fanout">fanout</option>
            <option value="topic">topic</option>
            <option value="headers">headers</option>
          </select>
        </label>
        <div className="flex items-center gap-4">
          <label className="inline-flex items-center gap-2 text-[12.5px] text-ink cursor-pointer">
            <input
              type="checkbox"
              checked={neDurable}
              onChange={(e) => setNeDurable(e.target.checked)}
            />
            <span>{wt("field.durable")}</span>
          </label>
          <label className="inline-flex items-center gap-2 text-[12.5px] text-ink cursor-pointer">
            <input
              type="checkbox"
              checked={neAutoDelete}
              onChange={(e) => setNeAutoDelete(e.target.checked)}
            />
            <span>{wt("field.autoDelete")}</span>
          </label>
        </div>
      </form>
    </SlideDrawer>
  );
}

interface CreateBindingDrawerProps {
  open: boolean;
  exchanges: ExchangeInfo[];
  nonDefaultExchanges: ExchangeInfo[];
  queues: QueueInfo[];
  onClose: () => void;
  onBindQueue: (
    exchange: string,
    queue: string,
    routingKey: string,
    args?: Record<string, unknown>,
  ) => Promise<void>;
}

export function CreateBindingDrawer({
  open,
  exchanges,
  nonDefaultExchanges,
  queues,
  onClose,
  onBindQueue,
}: CreateBindingDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(rabbitmqMessages);

  const [nbExchange, setNbExchange] = useState("amq.topic");
  const [nbQueue, setNbQueue] = useState("");
  const [nbRoutingKey, setNbRoutingKey] = useState("");
  const [nbMatchMode, setNbMatchMode] = useState<"all" | "any">("all");
  const [nbHeaders, setNbHeaders] = useState<HeaderDraft[]>([]);
  const [creatingBinding, setCreatingBinding] = useState(false);

  useEffect(() => {
    setNbQueue((prev) =>
      prev && queues.some((q) => q.name === prev) ? prev : queues[0]?.name || "",
    );
  }, [queues]);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setCreatingBinding(true);
    try {
      const targetEx = exchanges.find((x) => x.name === nbExchange);
      let args: Record<string, unknown> | undefined;
      if (targetEx?.type === "headers") {
        args = { "x-match": nbMatchMode };
        for (const h of nbHeaders) {
          const k = h.key.trim();
          if (k) args[k] = h.value;
        }
      }
      await onBindQueue(nbExchange, nbQueue, nbRoutingKey, args);
      onClose();
      setNbRoutingKey("");
      setNbHeaders([]);
    } finally {
      setCreatingBinding(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      size="md"
      title={wt("btn.addBinding")}
      subtitle={wt("drawer.addBindingSubtitle")}
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button
            type="submit"
            form="rabbitmq-new-binding-form"
            variant="primary"
            disabled={creatingBinding || !nbExchange || !nbQueue}
          >
            <Link2 className="w-3.5 h-3.5" />
            <span>{creatingBinding ? wt("btn.binding") : wt("btn.bindQueue")}</span>
          </Button>
        </>
      }
    >
      <form
        id="rabbitmq-new-binding-form"
        onSubmit={(e) => void handleSubmit(e)}
        className="flex flex-col gap-3.5"
      >
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.exchange")}</span>
          <select
            value={nbExchange}
            onChange={(e) => setNbExchange(e.target.value)}
            className="field-input font-mono"
          >
            {nonDefaultExchanges.map((ex) => (
              <option key={ex.name} value={ex.name}>
                {ex.name} ({ex.type})
              </option>
            ))}
          </select>
        </label>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("field.destQueue")}</span>
          <select
            value={nbQueue}
            onChange={(e) => setNbQueue(e.target.value)}
            className="field-input font-mono"
          >
            {queues.length === 0 ? (
              <option value="">{wt("field.noQueuesDeclared")}</option>
            ) : (
              queues.map((q) => (
                <option key={q.name} value={q.name}>
                  {q.name}
                </option>
              ))
            )}
          </select>
        </label>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">
            {wt("field.routingKeyPattern")}
          </span>
          <input
            type="text"
            placeholder={wt("placeholder.routingKeyPattern")}
            value={nbRoutingKey}
            onChange={(e) => setNbRoutingKey(e.target.value)}
            className="field-input font-mono"
          />
        </label>

        {exchanges.find((x) => x.name === nbExchange)?.type === "headers" && (
          <div className="flex flex-col gap-2 border border-line rounded-[8px] p-3 bg-subtle">
            <div className="flex items-center justify-between">
              <span className="text-[12px] font-medium text-ink">
                {wt("field.headersMatching")}
              </span>
              <select
                value={nbMatchMode}
                onChange={(e) => setNbMatchMode(e.target.value as "all" | "any")}
                className="field-input font-mono text-[11.5px] h-7 !py-0 w-[100px]"
              >
                <option value="all">x-match: all</option>
                <option value="any">x-match: any</option>
              </select>
            </div>
            {nbHeaders.map((h) => (
              <div key={h.id} className="grid grid-cols-[1fr_1fr_auto] gap-1.5 items-center">
                <input
                  type="text"
                  placeholder={wt("placeholder.headerKey")}
                  value={h.key}
                  onChange={(e) =>
                    setNbHeaders((prev) =>
                      prev.map((x) => (x.id === h.id ? { ...x, key: e.target.value } : x)),
                    )
                  }
                  className="field-input font-mono text-[12px]"
                />
                <input
                  type="text"
                  placeholder={wt("placeholder.value")}
                  value={h.value}
                  onChange={(e) =>
                    setNbHeaders((prev) =>
                      prev.map((x) => (x.id === h.id ? { ...x, value: e.target.value } : x)),
                    )
                  }
                  className="field-input font-mono text-[12px]"
                />
                <IconButton
                  subtle
                  onClick={() => setNbHeaders((prev) => prev.filter((x) => x.id !== h.id))}
                  aria-label={wt("aria.removeHeaderPredicate")}
                >
                  <Trash2 className="w-3.5 h-3.5" />
                </IconButton>
              </div>
            ))}
            <Button
              size="xs"
              onClick={() =>
                setNbHeaders((prev) => [...prev, { id: Date.now(), key: "", value: "" }])
              }
            >
              <Plus className="w-3 h-3" />
              <span>{wt("btn.addHeaderPredicate")}</span>
            </Button>
          </div>
        )}
      </form>
    </SlideDrawer>
  );
}

interface DeleteResourceModalsProps {
  confirmDeleteQueue: string | null;
  deletingQueue: boolean;
  onCancelDeleteQueue: () => void;
  onConfirmDeleteQueue: (queueName: string) => void;
  confirmDeleteExchange: string | null;
  deletingExchange: boolean;
  onCancelDeleteExchange: () => void;
  onConfirmDeleteExchange: (exName: string) => void;
}

export function DeleteResourceModals({
  confirmDeleteQueue,
  deletingQueue,
  onCancelDeleteQueue,
  onConfirmDeleteQueue,
  confirmDeleteExchange,
  deletingExchange,
  onCancelDeleteExchange,
  onConfirmDeleteExchange,
}: DeleteResourceModalsProps) {
  const { t } = useI18n();
  const wt = useScopedT(rabbitmqMessages);

  return (
    <>
      <Modal
        open={confirmDeleteQueue !== null}
        title={wt("modal.deleteQueueTitle")}
        onClose={() => !deletingQueue && onCancelDeleteQueue()}
      >
        <div className="px-[18px] py-4 flex flex-col gap-4">
          <p className="m-0 text-[13px] text-muted leading-relaxed">
            {wt("modal.deleteQueuePrefix")}
            <strong className="font-mono text-ink">{confirmDeleteQueue}</strong>
            {wt("modal.deleteQueueSuffix")}
          </p>
          <div className="flex items-center justify-end gap-2">
            <Button disabled={deletingQueue} onClick={onCancelDeleteQueue}>
              {t("common.cancel")}
            </Button>
            <Button
              variant="danger"
              disabled={deletingQueue}
              onClick={() => confirmDeleteQueue && onConfirmDeleteQueue(confirmDeleteQueue)}
            >
              <Trash2 className="w-3.5 h-3.5" />
              <span>{deletingQueue ? t("common.deleting") : wt("modal.deleteQueueTitle")}</span>
            </Button>
          </div>
        </div>
      </Modal>

      <Modal
        open={confirmDeleteExchange !== null}
        title={wt("modal.deleteExchangeTitle")}
        onClose={() => !deletingExchange && onCancelDeleteExchange()}
      >
        <div className="px-[18px] py-4 flex flex-col gap-4">
          <p className="m-0 text-[13px] text-muted leading-relaxed">
            {wt("modal.deleteExchangePrefix")}
            <strong className="font-mono text-ink">{confirmDeleteExchange}</strong>
            {wt("modal.deleteExchangeSuffix")}
          </p>
          <div className="flex items-center justify-end gap-2">
            <Button disabled={deletingExchange} onClick={onCancelDeleteExchange}>
              {t("common.cancel")}
            </Button>
            <Button
              variant="danger"
              disabled={deletingExchange}
              onClick={() =>
                confirmDeleteExchange && onConfirmDeleteExchange(confirmDeleteExchange)
              }
            >
              <Trash2 className="w-3.5 h-3.5" />
              <span>
                {deletingExchange ? t("common.deleting") : wt("modal.deleteExchangeTitle")}
              </span>
            </Button>
          </div>
        </div>
      </Modal>
    </>
  );
}
