import { useEffect, useState, type FormEvent } from "react";
import { Send, Trash2 } from "lucide-react";
import { Button, Modal, SlideDrawer } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { llmproxyMessages } from "@/i18n/workbenches/llmproxy";
import type { SendTestResult } from "./types";

interface SendTestDrawerProps {
  open: boolean;
  baseUrl: string;
  onSend: (payload: {
    method: string;
    path: string;
    headers: Record<string, string>;
    body: string;
  }) => Promise<SendTestResult>;
  onClose: () => void;
}

const DEFAULT_BODY = JSON.stringify(
  {
    model: "deepseek-flash",
    temperature: 0,
    messages: [
      { role: "system", content: "You are an eval judge. Reply JSON." },
      {
        role: "user",
        content: "Verify city updated to Harbor Bay and forgotten token absent.",
      },
    ],
  },
  null,
  2,
);

export function SendTestLlmDrawer({
  open,
  baseUrl,
  onSend,
  onClose,
}: SendTestDrawerProps) {
  const { t } = useI18n();
  const lt = useScopedT(llmproxyMessages);
  const [method, setMethod] = useState("POST");
  const [path, setPath] = useState("/v1/chat/completions");
  const [auth, setAuth] = useState("Bearer sk-offline-replay");
  const [body, setBody] = useState(DEFAULT_BODY);
  const [sending, setSending] = useState(false);
  const [result, setResult] = useState<SendTestResult | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (open) {
      setError(null);
      setResult(null);
    }
  }, [open]);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setSending(true);
    setError(null);
    try {
      const headers: Record<string, string> = { "Content-Type": "application/json" };
      if (auth.trim()) headers["Authorization"] = auth.trim();
      const res = await onSend({
        method,
        path: path.trim() || "/v1/chat/completions",
        headers,
        body,
      });
      setResult(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setSending(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={lt("send.title")}
      subtitle={lt("send.subtitle", { url: baseUrl })}
      size="lg"
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button type="submit" form="llmproxy-send-test" variant="primary" disabled={sending}>
            <Send className="w-3.5 h-3.5" />
            <span>{sending ? lt("send.sending") : lt("send.submit")}</span>
          </Button>
        </>
      }
    >
      <form
        id="llmproxy-send-test"
        onSubmit={(e) => void handleSubmit(e)}
        className="flex flex-col gap-3"
      >
        {error && (
          <div className="text-[12.5px] text-err bg-err-soft px-3 py-2 rounded-[7px]">{error}</div>
        )}
        <div className="grid grid-cols-4 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{lt("send.method")}</span>
            <select
              value={method}
              onChange={(e) => setMethod(e.target.value)}
              className="field-input font-mono text-[12.5px]"
            >
              <option value="POST">POST</option>
              <option value="GET">GET</option>
            </select>
          </label>
          <label className="flex flex-col gap-1 col-span-3">
            <span className="text-[12px] font-medium text-muted">{lt("send.path")}</span>
            <input
              value={path}
              onChange={(e) => setPath(e.target.value)}
              className="field-input font-mono text-[12.5px]"
            />
          </label>
        </div>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{lt("send.auth")}</span>
          <input
            value={auth}
            onChange={(e) => setAuth(e.target.value)}
            className="field-input font-mono text-[12.5px]"
          />
        </label>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{lt("send.body")}</span>
          <textarea
            rows={10}
            value={body}
            onChange={(e) => setBody(e.target.value)}
            className="field-input font-mono text-[12px] leading-relaxed"
          />
        </label>

        {result && (
          <div className="rounded-[8px] border border-line bg-surface-subtle p-3 flex flex-col gap-2">
            <div className="text-[12px] font-mono font-semibold text-ink">
              {lt("send.result", {
                status: result.status_code,
                state: result.proxy_state || "done",
                ms: result.duration_ms,
              })}
            </div>
            <pre className="text-[11.5px] font-mono text-muted whitespace-pre-wrap break-all max-h-[200px] overflow-y-auto">
              {result.response_body}
            </pre>
          </div>
        )}
      </form>
    </SlideDrawer>
  );
}

interface ConfirmModalProps {
  open: boolean;
  title: string;
  desc: string;
  confirmLabel: string;
  onConfirm: () => Promise<void>;
  onClose: () => void;
}

export function DangerConfirmModal({
  open,
  title,
  desc,
  confirmLabel,
  onConfirm,
  onClose,
}: ConfirmModalProps) {
  const { t } = useI18n();
  const [busy, setBusy] = useState(false);

  const run = async () => {
    setBusy(true);
    try {
      await onConfirm();
      onClose();
    } finally {
      setBusy(false);
    }
  };

  return (
    <Modal open={open} title={title} onClose={onClose}>
      <p className="text-[13px] text-muted leading-relaxed">{desc}</p>
      <div className="flex items-center justify-end gap-2 mt-4">
        <Button onClick={onClose} disabled={busy}>
          {t("common.cancel")}
        </Button>
        <Button variant="danger" disabled={busy} onClick={() => void run()}>
          <Trash2 className="w-3.5 h-3.5" />
          <span>{confirmLabel}</span>
        </Button>
      </div>
    </Modal>
  );
}
