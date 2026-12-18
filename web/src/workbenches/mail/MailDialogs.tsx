import { useEffect, useState, type FormEvent } from "react";
import { Send, Trash2 } from "lucide-react";
import { Button, Modal, SlideDrawer } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { mailMessages } from "@/i18n/workbenches/mail";

export interface SendTestEmailPayload {
  from: string;
  to: string;
  subject: string;
  text: string;
  html: string;
}

interface MailComposerDrawerProps {
  open: boolean;
  smtpHost: string;
  smtpPort: number;
  onSend: (payload: SendTestEmailPayload) => Promise<void>;
  onToast: (msg: string, isError?: boolean) => void;
  onClose: () => void;
}

export function MailComposerDrawer({
  open,
  smtpHost,
  smtpPort,
  onSend,
  onToast,
  onClose,
}: MailComposerDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(mailMessages);

  const [from, setFrom] = useState("MidBox Dev <noreply@midbox.local>");
  const [to, setTo] = useState("dev@midbox.local");
  const [subject, setSubject] = useState("Verification Code: 628491");
  const [text, setText] = useState(
    "Hello!\n\nYour one-time verification code is 628491.\nSent from the MidBox SMTP Mail Catcher.",
  );
  const [html, setHtml] = useState(
    `<div style="font-family:-apple-system,sans-serif;padding:20px;color:#161615;">\n  <h2 style="margin:0 0 8px;">Verify your request</h2>\n  <p style="margin:0 0 12px;color:#6c6c66;">Use the code below to continue:</p>\n  <div style="font-family:monospace;font-size:26px;font-weight:700;letter-spacing:6px;padding:12px 16px;background:#f7f7f4;border:1px solid #e5e5e0;border-radius:8px;display:inline-block;">628491</div>\n</div>`,
  );
  const [sending, setSending] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (open) {
      setError(null);
    }
  }, [open]);

  const handleClose = () => {
    setError(null);
    onClose();
  };

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    const targetTo = to.trim();
    if (!targetTo) {
      const msg = wt("err.recipientRequired");
      setError(msg);
      onToast(msg, true);
      return;
    }
    if (!text.trim() && !html.trim()) {
      const msg = wt("err.bodyRequired");
      setError(msg);
      onToast(msg, true);
      return;
    }
    setError(null);
    setSending(true);
    try {
      await onSend({
        from: from.trim() || "noreply@midbox.local",
        to: targetTo,
        subject: subject.trim() || wt("mail.noSubject"),
        text,
        html,
      });
      onClose();
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      setError(msg);
      onToast(msg, true);
    } finally {
      setSending(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={wt("composer.title")}
      subtitle={wt("composer.subtitle", { addr: `${smtpHost}:${smtpPort}` })}
      size="lg"
      onClose={handleClose}
      footer={
        <>
          <Button onClick={handleClose}>{t("common.cancel")}</Button>
          <Button
            type="submit"
            form="smtp-send-test-form"
            variant="primary"
            disabled={sending}
          >
            <Send className="w-3.5 h-3.5" />
            <span>{sending ? wt("composer.sending") : wt("composer.sendBtn")}</span>
          </Button>
        </>
      }
    >
      <form
        id="smtp-send-test-form"
        noValidate
        onSubmit={(e) => void handleSubmit(e)}
        className="flex flex-col gap-3.5"
      >
        {error && (
          <div
            role="alert"
            className="text-[12.5px] text-err bg-err-soft px-3 py-2 rounded-[7px]"
          >
            {error}
          </div>
        )}

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("composer.fromLabel")}</span>
          <input
            type="text"
            value={from}
            onChange={(e) => {
              setFrom(e.target.value);
              if (error) setError(null);
            }}
            placeholder="noreply@midbox.local"
            className="field-input font-mono text-[12.5px] w-full"
          />
        </label>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">
            {wt("composer.toLabel")}{" "}
            <span className="text-faint font-normal">{wt("composer.toHint")}</span>
          </span>
          <input
            type="text"
            value={to}
            onChange={(e) => {
              setTo(e.target.value);
              if (error) setError(null);
            }}
            placeholder="dev@midbox.local"
            className="field-input font-mono text-[12.5px] w-full"
          />
        </label>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("composer.subjectLabel")}</span>
          <input
            type="text"
            value={subject}
            onChange={(e) => setSubject(e.target.value)}
            placeholder={wt("composer.subjectPlaceholder")}
            className="field-input text-[12.5px] w-full"
          />
        </label>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">
            {wt("composer.textBodyLabel")}
          </span>
          <textarea
            rows={4}
            value={text}
            onChange={(e) => {
              setText(e.target.value);
              if (error) setError(null);
            }}
            placeholder={wt("composer.textBodyPlaceholder")}
            className="field-input font-mono text-[12px] w-full resize-y"
          />
        </label>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">
            {wt("composer.htmlBodyLabel")}{" "}
            <span className="text-faint font-normal">{wt("composer.optionalHint")}</span>
          </span>
          <textarea
            rows={6}
            value={html}
            onChange={(e) => {
              setHtml(e.target.value);
              if (error) setError(null);
            }}
            placeholder={wt("composer.htmlBodyPlaceholder")}
            className="field-input font-mono text-[12px] w-full resize-y"
          />
        </label>
      </form>
    </SlideDrawer>
  );
}

interface ClearEmailsModalProps {
  open: boolean;
  totalCount: number;
  clearing: boolean;
  onConfirm: () => void;
  onClose: () => void;
}

export function ClearEmailsModal({
  open,
  totalCount,
  clearing,
  onConfirm,
  onClose,
}: ClearEmailsModalProps) {
  const { t } = useI18n();
  const wt = useScopedT(mailMessages);

  return (
    <Modal open={open} title={wt("clearModal.title")} onClose={onClose}>
      <div className="px-[18px] py-4 flex flex-col gap-4">
        <p className="m-0 text-[13px] text-muted leading-relaxed">
          {wt("clearModal.promptPrefix")}
          <strong className="text-ink font-mono">{totalCount}</strong>
          {totalCount === 1
            ? wt("clearModal.promptSuffixOne")
            : wt("clearModal.promptSuffixMany")}
        </p>
        <div className="flex items-center justify-end gap-2">
          <Button onClick={onClose} disabled={clearing}>
            {t("common.cancel")}
          </Button>
          <Button variant="danger" disabled={clearing} onClick={onConfirm}>
            <Trash2 className="w-3.5 h-3.5" />
            <span>{clearing ? wt("clearModal.clearing") : wt("clearModal.confirmBtn")}</span>
          </Button>
        </div>
      </div>
    </Modal>
  );
}
