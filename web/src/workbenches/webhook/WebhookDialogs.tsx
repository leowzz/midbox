import { useEffect, useState, type FormEvent } from "react";
import { RotateCcw, Send, Trash2 } from "lucide-react";
import { Button, Modal, SlideDrawer } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { webhookMessages } from "@/i18n/workbenches/webhook";
import type { WebhookRequestDetail, WebhookTarget } from "./types";
import { buildTargetUrlPreview, parseHeaderLines } from "./utils";

export interface SendTestWebhookPayload {
  method: string;
  path: string;
  content_type: string;
  headers: Record<string, string>;
  body: string;
}

interface SendTestDrawerProps {
  open: boolean;
  baseUrl: string;
  onSend: (payload: SendTestWebhookPayload) => Promise<void>;
  onClose: () => void;
}

export function SendTestWebhookDrawer({ open, baseUrl, onSend, onClose }: SendTestDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(webhookMessages);
  const [method, setMethod] = useState("POST");
  const [path, setPath] = useState("/hooks/test");
  const [contentType, setContentType] = useState("application/json");
  const [headersRaw, setHeadersRaw] = useState("X-Event-Type: order.created");
  const [body, setBody] = useState(`{\n  "event": "order.created",\n  "order_id": "ord_2026_001",\n  "amount": 4900\n}`);
  const [sending, setSending] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (open) setError(null);
  }, [open]);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setSending(true);
    setError(null);
    try {
      await onSend({
        method,
        path: path.trim() || "/hooks/test",
        content_type: contentType.trim() || "application/json",
        headers: parseHeaderLines(headersRaw),
        body,
      });
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setSending(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={wt("send.title")}
      subtitle={wt("send.subtitle", { url: baseUrl })}
      size="lg"
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button type="submit" form="webhook-send-test-form" variant="primary" disabled={sending}>
            <Send className="w-3.5 h-3.5" />
            <span>{sending ? wt("send.sending") : wt("send.submit")}</span>
          </Button>
        </>
      }
    >
      <form id="webhook-send-test-form" onSubmit={(e) => void handleSubmit(e)} className="flex flex-col gap-3">
        {error && (
          <div className="text-[12.5px] text-err bg-err-soft px-3 py-2 rounded-[7px]">{error}</div>
        )}
        <div className="grid grid-cols-3 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("send.method")}</span>
            <select
              value={method}
              onChange={(e) => setMethod(e.target.value)}
              className="field-input font-mono text-[12.5px]"
            >
              <option value="POST">POST</option>
              <option value="PUT">PUT</option>
              <option value="PATCH">PATCH</option>
              <option value="GET">GET</option>
              <option value="DELETE">DELETE</option>
            </select>
          </label>
          <label className="flex flex-col gap-1 col-span-2">
            <span className="text-[12px] font-medium text-muted">{wt("send.path")}</span>
            <input
              type="text"
              value={path}
              onChange={(e) => setPath(e.target.value)}
              placeholder="/hooks/orders"
              className="field-input font-mono text-[12.5px]"
            />
          </label>
        </div>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("send.contentType")}</span>
          <input
            type="text"
            value={contentType}
            onChange={(e) => setContentType(e.target.value)}
            className="field-input font-mono text-[12.5px]"
          />
        </label>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("send.headers")}</span>
          <textarea
            rows={2}
            value={headersRaw}
            onChange={(e) => setHeadersRaw(e.target.value)}
            className="field-input font-mono text-[12px]"
          />
        </label>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("send.body")}</span>
          <textarea
            rows={7}
            value={body}
            onChange={(e) => setBody(e.target.value)}
            className="field-input font-mono text-[12px]"
          />
        </label>
      </form>
    </SlideDrawer>
  );
}

export interface ReplayPayload {
  id: string;
  target_id?: string;
  target_url: string;
  method: string;
  headers: Record<string, string>;
  body: string;
  save_as_target?: boolean;
  save_target_name?: string;
}

interface ReplayDrawerProps {
  open: boolean;
  detail: WebhookRequestDetail | null;
  targets: WebhookTarget[];
  onReplay: (payload: ReplayPayload) => Promise<void>;
  onClose: () => void;
}

export function ReplayWebhookDrawer({ open, detail, targets, onReplay, onClose }: ReplayDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(webhookMessages);
  const [selectedTargetId, setSelectedTargetId] = useState("");
  const [targetUrl, setTargetUrl] = useState("http://127.0.0.1:8080");
  const [method, setMethod] = useState("POST");
  const [headersRaw, setHeadersRaw] = useState("");
  const [body, setBody] = useState("");
  const [saveAsTarget, setSaveAsTarget] = useState(false);
  const [saveTargetName, setSaveTargetName] = useState("");
  const [replaying, setReplaying] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (open && detail) {
      setMethod(detail.method || "POST");
      setBody(detail.body_text ?? "");
      setHeadersRaw("");
      setSaveAsTarget(false);
      setSaveTargetName("");
      setError(null);
      if (detail.resolved_target) {
        setSelectedTargetId(detail.resolved_target.target_id ?? "");
        setTargetUrl(detail.resolved_target.url);
      } else {
        setSelectedTargetId("");
        setTargetUrl(`http://127.0.0.1:8080${detail.path}${detail.raw_query ? `?${detail.raw_query}` : ""}`);
      }
    }
  }, [open, detail]);

  const handleSelectTarget = (id: string) => {
    setSelectedTargetId(id);
    if (!id || !detail) return;
    const found = targets.find((t) => t.id === id);
    if (found) {
      setTargetUrl(buildTargetUrlPreview(found, detail.path, detail.raw_query));
      setSaveAsTarget(false);
    }
  };

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    if (!detail) return;
    const trimmed = targetUrl.trim();
    if (!trimmed.startsWith("http://") && !trimmed.startsWith("https://")) {
      setError(wt("err.targetRequired"));
      return;
    }
    setReplaying(true);
    setError(null);
    try {
      await onReplay({
        id: detail.id,
        target_id: selectedTargetId || undefined,
        target_url: trimmed,
        method,
        headers: parseHeaderLines(headersRaw),
        body,
        save_as_target: !selectedTargetId && saveAsTarget,
        save_target_name: saveTargetName.trim() || undefined,
      });
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setReplaying(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={wt("replay.title")}
      subtitle={wt("replay.subtitle", { id: detail?.id ?? "" })}
      size="lg"
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button type="submit" form="webhook-replay-form" variant="primary" disabled={replaying}>
            <RotateCcw className="w-3.5 h-3.5" />
            <span>{replaying ? wt("replay.replaying") : wt("replay.submit")}</span>
          </Button>
        </>
      }
    >
      <form id="webhook-replay-form" onSubmit={(e) => void handleSubmit(e)} className="flex flex-col gap-3">
        {error && (
          <div className="text-[12.5px] text-err bg-err-soft px-3 py-2 rounded-[7px]">{error}</div>
        )}

        {targets.length > 0 && (
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("replay.selectTarget")}</span>
            <select
              value={selectedTargetId}
              onChange={(e) => handleSelectTarget(e.target.value)}
              className="field-input text-[12.5px]"
            >
              <option value="">{wt("replay.customTarget")}</option>
              {targets.map((tgt) => (
                <option key={tgt.id} value={tgt.id}>
                  {tgt.name} ({tgt.base_url})
                </option>
              ))}
            </select>
          </label>
        )}

        <div className="grid grid-cols-4 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("replay.method")}</span>
            <select
              value={method}
              onChange={(e) => setMethod(e.target.value)}
              className="field-input font-mono text-[12.5px]"
            >
              <option value="POST">POST</option>
              <option value="PUT">PUT</option>
              <option value="PATCH">PATCH</option>
              <option value="GET">GET</option>
              <option value="DELETE">DELETE</option>
            </select>
          </label>
          <label className="flex flex-col gap-1 col-span-3">
            <span className="text-[12px] font-medium text-muted">{wt("replay.targetUrl")}</span>
            <input
              type="text"
              value={targetUrl}
              onChange={(e) => {
                setTargetUrl(e.target.value);
                if (selectedTargetId) setSelectedTargetId("");
              }}
              placeholder="http://127.0.0.1:8080/api/callback"
              className="field-input font-mono text-[12.5px]"
            />
          </label>
        </div>

        {!selectedTargetId && (
          <div className="flex flex-col gap-2 rounded-[8px] border border-line bg-subtle px-3 py-2">
            <label className="flex items-center gap-2 cursor-pointer select-none">
              <input
                type="checkbox"
                checked={saveAsTarget}
                onChange={(e) => setSaveAsTarget(e.target.checked)}
              />
              <span className="text-[12px] text-ink">{wt("replay.saveAsTarget")}</span>
            </label>
            {saveAsTarget && (
              <input
                type="text"
                value={saveTargetName}
                onChange={(e) => setSaveTargetName(e.target.value)}
                placeholder={wt("replay.saveTargetName")}
                className="field-input text-[12.5px]"
              />
            )}
          </div>
        )}

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("replay.headers")}</span>
          <textarea
            rows={2}
            value={headersRaw}
            onChange={(e) => setHeadersRaw(e.target.value)}
            placeholder="X-Debug-Replay: 1"
            className="field-input font-mono text-[12px]"
          />
        </label>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("replay.body")}</span>
          <textarea
            rows={7}
            value={body}
            onChange={(e) => setBody(e.target.value)}
            className="field-input font-mono text-[12px]"
          />
        </label>
      </form>
    </SlideDrawer>
  );
}

interface ClearRequestsModalProps {
  open: boolean;
  totalCount: number;
  clearing: boolean;
  onConfirm: () => void;
  onClose: () => void;
}

export function ClearRequestsModal({
  open,
  totalCount,
  clearing,
  onConfirm,
  onClose,
}: ClearRequestsModalProps) {
  const { t } = useI18n();
  const wt = useScopedT(webhookMessages);
  return (
    <Modal open={open} title={wt("clear.title")} onClose={onClose}>
      <div className="px-[18px] py-4 flex flex-col gap-4">
        <p className="m-0 text-[13px] text-muted leading-relaxed">
          {wt("clear.desc", { count: totalCount })}
        </p>
        <div className="flex items-center justify-end gap-2">
          <Button onClick={onClose} disabled={clearing}>
            {t("common.cancel")}
          </Button>
          <Button variant="danger" disabled={clearing} onClick={onConfirm}>
            <Trash2 className="w-3.5 h-3.5" />
            <span>{clearing ? wt("clear.clearing") : wt("clear.confirm")}</span>
          </Button>
        </div>
      </div>
    </Modal>
  );
}
