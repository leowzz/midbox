import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Check,
  Code2,
  Copy,
  Download,
  FileText,
  KeyRound,
  Mail,
  MailCheck,
  MailOpen,
  Paperclip,
  RefreshCw,
  Send,
  Sparkles,
  Trash2,
} from "lucide-react";
import { api, formatBytes } from "@/api/client";
import {
  Button,
  EmptyState,
  IconButton,
  Modal,
  SegmentedTabs,
  SlideDrawer,
} from "@/components/ui";
import {
  JsonCodeBlock,
  KeyValueTable,
  SplitBrowser,
  WorkbenchShell,
  type BrowserItem,
} from "@/components/workbench";
import type { WorkbenchProps } from "@/workbenches/registry";

interface MailAttachmentMeta {
  id: string;
  index: number;
  filename: string;
  content_type: string;
  size: number;
  inline: boolean;
  content_id?: string;
}

interface MailMessageSummary {
  id: string;
  envelope_from: string;
  envelope_to: string[];
  from: string;
  to: string[];
  cc?: string[];
  subject: string;
  snippet: string;
  date: string;
  received_at: string;
  message_id?: string;
  size: number;
  read: boolean;
  has_html: boolean;
  has_text: boolean;
  attachment_count: number;
  attachments: MailAttachmentMeta[];
  otp_codes: string[];
  otp_code?: string;
}

interface MailMessagesResult {
  messages: MailMessageSummary[];
  total: number;
  unread: number;
  matched: number;
  limit: number;
  offset: number;
}

interface MailMessageDetail {
  id: string;
  envelope_from: string;
  envelope_to: string[];
  from: string;
  to: string[];
  cc?: string[];
  subject: string;
  date: string;
  received_at: string;
  message_id?: string;
  size: number;
  read: boolean;
  remote_addr?: string;
  helo?: string;
  headers: Record<string, string[]>;
  text_body: string;
  html_body: string;
  attachments: MailAttachmentMeta[];
  otp_codes: string[];
  otp_code?: string;
  raw: string;
}

interface MailAttachmentDownload {
  message_id: string;
  id: string;
  index: number;
  filename: string;
  content_type: string;
  size: number;
  content_base64: string;
}

interface MailStats {
  total_messages: number;
  unread_messages: number;
  storage_bytes: number;
  connections: number;
  total_ops: number;
  ops_per_sec: number;
  error_count: number;
  messages_received: number;
  uptime_seconds: number;
  host: string;
  port: number;
  auth_enabled: boolean;
  username: string;
  max_messages: number;
  max_size_mb: number;
  persist: boolean;
}

type MailTab = "inbox" | "quickstart";
type DetailSubTab = "html" | "text" | "headers" | "raw" | "attachments";
type SnippetKind = "go" | "python" | "node" | "swaks";

function formatTimestamp(iso?: string): string {
  if (!iso) return "-";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString(undefined, {
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function formatShortTime(iso?: string): string {
  if (!iso) return "";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "";
  const now = new Date();
  const sameDay =
    d.getFullYear() === now.getFullYear() &&
    d.getMonth() === now.getMonth() &&
    d.getDate() === now.getDate();
  if (sameDay) {
    return d.toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  }
  return d.toLocaleDateString(undefined, { month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit" });
}

function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  const m = Math.floor(seconds / 60);
  if (m < 60) return `${m}m ${Math.floor(seconds % 60)}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

function triggerBlobDownload(bytes: Uint8Array<ArrayBuffer>, mimeType: string, filename: string) {
  const blob = new Blob([bytes], { type: mimeType || "application/octet-stream" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
  window.setTimeout(() => URL.revokeObjectURL(url), 1000);
}

function base64ToUint8Array(b64: string): Uint8Array<ArrayBuffer> {
  const bin = atob(b64);
  const buf = new ArrayBuffer(bin.length);
  const arr = new Uint8Array(buf);
  for (let i = 0; i < bin.length; i++) {
    arr[i] = bin.charCodeAt(i);
  }
  return arr;
}

export default function MailWorkbench({
  project,
  service,
  initialTab,
  onTabNavigate,
  onCopy,
  onToast,
  onRefresh,
  onConfigure,
  onServiceAction,
}: WorkbenchProps) {
  const resolveTab = (t?: string): MailTab => {
    if (t === "quickstart" || t === "runtime") return "quickstart";
    return "inbox";
  };

  const [activeTab, setActiveTab] = useState<MailTab>(() => resolveTab(initialTab));
  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);

  const running = service.state === "running";

  // Inbox state
  const [filterText, setFilterText] = useState("");
  const [appliedQuery, setAppliedQuery] = useState("");
  const [messages, setMessages] = useState<MailMessageSummary[]>([]);
  const [totalCount, setTotalCount] = useState(0);
  const [unreadCount, setUnreadCount] = useState(0);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [detail, setDetail] = useState<MailMessageDetail | null>(null);
  const [loadingDetail, setLoadingDetail] = useState(false);
  const [detailTab, setDetailTab] = useState<DetailSubTab>("html");
  const [copiedOtp, setCopiedOtp] = useState<string | null>(null);
  const [downloadingIdx, setDownloadingIdx] = useState<number | null>(null);
  const [confirmClearOpen, setConfirmClearOpen] = useState(false);
  const [clearingAll, setClearingAll] = useState(false);
  const selectSeqRef = useRef(0);
  const selectedIdRef = useRef<string | null>(null);
  selectedIdRef.current = selectedId;

  // Stats / Quick Start state
  const [stats, setStats] = useState<MailStats | null>(null);
  const [snippetKind, setSnippetKind] = useState<SnippetKind>("go");

  // Send Test Email SlideDrawer state
  const [composerOpen, setComposerOpen] = useState(false);
  const [compFrom, setCompFrom] = useState("MidBox Dev <noreply@midbox.local>");
  const [compTo, setCompTo] = useState("dev@midbox.local");
  const [compSubject, setCompSubject] = useState("Verification Code: 628491");
  const [compText, setCompText] = useState(
    "Hello!\n\nYour one-time verification code is 628491.\nSent from the MidBox SMTP Mail Catcher.",
  );
  const [compHtml, setCompHtml] = useState(
    `<div style="font-family:-apple-system,sans-serif;padding:20px;color:#161615;">\n  <h2 style="margin:0 0 8px;">Verify your request</h2>\n  <p style="margin:0 0 12px;color:#6c6c66;">Use the code below to continue:</p>\n  <div style="font-family:monospace;font-size:26px;font-weight:700;letter-spacing:6px;padding:12px 16px;background:#f7f7f4;border:1px solid #e5e5e0;border-radius:8px;display:inline-block;">628491</div>\n</div>`,
  );
  const [sendingTest, setSendingTest] = useState(false);
  const [compError, setCompError] = useState<string | null>(null);

  const inspect = useCallback(
    <T,>(action: string, params: Record<string, unknown> = {}) =>
      api.inspectService<T>(project, "smtp", action, params),
    [project],
  );

  const loadStats = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<MailStats>("stats");
      setStats(res);
    } catch {
      // Non-fatal; metrics fallback comes from service snapshot
    }
  }, [inspect, running]);

  const selectMessage = useCallback(
    async (id: string) => {
      const seq = ++selectSeqRef.current;
      setSelectedId(id);
      setLoadingDetail(true);
      try {
        const res = await inspect<MailMessageDetail>("get", { id });
        if (seq !== selectSeqRef.current) return;
        setDetail(res);
        setDetailTab(res.html_body ? "html" : "text");

        if (!res.read) {
          void inspect("mark_read", { id, read: true })
            .then(() => {
              if (seq !== selectSeqRef.current) return;
              setDetail((prev) => (prev && prev.id === id ? { ...prev, read: true } : prev));
              setMessages((prev) =>
                prev.map((m) => (m.id === id ? { ...m, read: true } : m)),
              );
              setUnreadCount((c) => Math.max(0, c - 1));
            })
            .catch(() => {});
        }
      } catch (err) {
        if (seq !== selectSeqRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
      } finally {
        if (seq === selectSeqRef.current) {
          setLoadingDetail(false);
        }
      }
    },
    [inspect, onToast],
  );

  const loadMessages = useCallback(
    async (queryOverride?: string) => {
      if (!running) return;
      const q = queryOverride !== undefined ? queryOverride : appliedQuery;
      try {
        const res = await inspect<MailMessagesResult>("messages", {
          q,
          limit: 200,
          offset: 0,
        });
        const list = res.messages || [];
        setMessages(list);
        setTotalCount(res.total ?? 0);
        setUnreadCount(res.unread ?? 0);
        if (list.length === 0) {
          if (selectedIdRef.current !== null) {
            setSelectedId(null);
            setDetail(null);
          }
        } else if (
          selectedIdRef.current === null ||
          !list.some((m) => m.id === selectedIdRef.current)
        ) {
          void selectMessage(list[0].id);
        }
      } catch (err) {
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [appliedQuery, inspect, onToast, running, selectMessage],
  );

  useEffect(() => {
    if (running) {
      void loadMessages(appliedQuery);
      void loadStats();
    } else {
      setMessages([]);
      setTotalCount(0);
      setUnreadCount(0);
      setSelectedId(null);
      setDetail(null);
      setStats(null);
    }
  }, [project, running]); // eslint-disable-line react-hooks/exhaustive-deps

  // Auto-filter inbox as user types (debounced)
  useEffect(() => {
    if (!running) return;
    if (filterText === appliedQuery) return;
    const timer = window.setTimeout(() => {
      setAppliedQuery(filterText);
      void loadMessages(filterText);
    }, 180);
    return () => window.clearTimeout(timer);
  }, [appliedQuery, filterText, loadMessages, running]);

  const handleSearchSubmit = (override?: string) => {
    const next = override !== undefined ? override : filterText;
    setAppliedQuery(next);
    void loadMessages(next);
  };

  const handleToggleRead = async () => {
    if (!detail) return;
    const nextRead = !detail.read;
    try {
      await inspect("mark_read", { id: detail.id, read: nextRead });
      setDetail((prev) => (prev ? { ...prev, read: nextRead } : prev));
      setMessages((prev) =>
        prev.map((m) => (m.id === detail.id ? { ...m, read: nextRead } : m)),
      );
      setUnreadCount((c) => Math.max(0, c + (nextRead ? -1 : 1)));
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleDeleteMessage = async () => {
    if (!detail) return;
    const targetId = detail.id;
    try {
      await inspect("delete", { id: targetId });
      onToast("Deleted email");
      setSelectedId(null);
      setDetail(null);
      await onRefresh();
      await loadMessages();
      await loadStats();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleClearAll = async () => {
    if (totalCount === 0) return;
    setClearingAll(true);
    try {
      const res = await inspect<{ deleted: number }>("clear");
      onToast(`Cleared ${res.deleted} emails`);
      setConfirmClearOpen(false);
      setSelectedId(null);
      setDetail(null);
      await onRefresh();
      await loadMessages("");
      await loadStats();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setClearingAll(false);
    }
  };

  const handleSeedDemo = async () => {
    try {
      const res = await inspect<{ count: number; ids?: string[] }>("seed_demo");
      onToast(`Seeded ${res.count} demo emails`);
      setFilterText("");
      setAppliedQuery("");
      await onRefresh();
      await loadMessages("");
      await loadStats();
      setActiveTab("inbox");
      const newestId = res.ids && res.ids.length > 0 ? res.ids[res.ids.length - 1] : null;
      if (newestId) {
        void selectMessage(newestId);
      }
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleSendTestSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const to = compTo.trim();
    if (!to) {
      const msg = "Recipient (To) is required.";
      setCompError(msg);
      onToast(msg, true);
      return;
    }
    if (!compText.trim() && !compHtml.trim()) {
      const msg = "Enter a Plain Text or HTML body before sending.";
      setCompError(msg);
      onToast(msg, true);
      return;
    }
    setCompError(null);
    setSendingTest(true);
    try {
      const res = await inspect<{ id: string }>("send_test", {
        from: compFrom.trim() || "noreply@midbox.local",
        to,
        subject: compSubject.trim() || "(No Subject)",
        text: compText,
        html: compHtml,
      });
      onToast("Test email delivered to Inbox");
      setComposerOpen(false);
      await onRefresh();
      await loadMessages(appliedQuery);
      await loadStats();
      setActiveTab("inbox");
      if (res.id) {
        void selectMessage(res.id);
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      setCompError(msg);
      onToast(msg, true);
    } finally {
      setSendingTest(false);
    }
  };

  const handleCopyOtp = (code: string) => {
    onCopy(code);
    setCopiedOtp(code);
    window.setTimeout(() => {
      setCopiedOtp((prev) => (prev === code ? null : prev));
    }, 1800);
  };

  const handleDownloadAttachment = async (msgId: string, att: MailAttachmentMeta) => {
    setDownloadingIdx(att.index);
    try {
      const res = await inspect<MailAttachmentDownload>("attachment", {
        id: msgId,
        index: att.index,
      });
      const bytes = base64ToUint8Array(res.content_base64);
      triggerBlobDownload(bytes, res.content_type, res.filename || att.filename);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setDownloadingIdx(null);
    }
  };

  const handleDownloadEml = (msg: MailMessageDetail) => {
    const encoded = new TextEncoder().encode(msg.raw);
    const buf = new ArrayBuffer(encoded.byteLength);
    new Uint8Array(buf).set(encoded);
    triggerBlobDownload(new Uint8Array(buf), "message/rfc822", `${msg.id}.eml`);
  };

  const browserItems = useMemo<BrowserItem[]>(() => {
    return messages.map((m) => {
      const subj = m.subject || "(No Subject)";
      const label = m.read ? subj : `● ${subj}`;
      const sublabel = `${m.from || m.envelope_from || "unknown"} · ${formatShortTime(m.received_at)}`;
      let badge: string | undefined;
      let badgeClass: string | undefined;
      if (m.otp_code) {
        badge = m.otp_code;
        badgeClass = "badge-zset";
      } else if (m.attachment_count > 0) {
        badge = `${m.attachment_count} ATT`;
        badgeClass = "badge-set";
      } else if (!m.read) {
        badge = "NEW";
        badgeClass = "badge-string";
      } else {
        badge = formatBytes(m.size);
        badgeClass = "bg-subtle text-muted";
      }
      return {
        id: m.id,
        label,
        sublabel,
        badge,
        badgeClass,
      };
    });
  }, [messages]);

  const smtpHost = stats?.host || service.host || "127.0.0.1";
  const smtpPort = stats?.port || service.port || 1025;
  const authUsername = stats?.username ?? String(service.options?.username ?? "");
  const authPassword = String(service.options?.password ?? "");
  const authEnabled = stats?.auth_enabled ?? Boolean(authUsername && authPassword);

  const snippets = useMemo<Record<SnippetKind, { label: string; code: string }>>(() => {
    const user = authUsername || "mailer";
    const pass = authPassword || "secret";
    return {
      go: {
        label: "Go (net/smtp)",
        code: authEnabled
          ? `package main

import (
	"log"
	"net/smtp"
)

func main() {
	auth := smtp.PlainAuth("", "${user}", "${pass}", "${smtpHost}")
	msg := []byte("From: app@midbox.local\\r\\n" +
		"To: dev@midbox.local\\r\\n" +
		"Subject: Verify your account\\r\\n\\r\\n" +
		"Your verification code is 482910.\\r\\n")
	if err := smtp.SendMail("${smtpHost}:${smtpPort}", auth, "app@midbox.local", []string{"dev@midbox.local"}, msg); err != nil {
		log.Fatal(err)
	}
}`
          : `package main

import (
	"log"
	"net/smtp"
)

func main() {
	msg := []byte("From: app@midbox.local\\r\\n" +
		"To: dev@midbox.local\\r\\n" +
		"Subject: Verify your account\\r\\n\\r\\n" +
		"Your verification code is 482910.\\r\\n")
	if err := smtp.SendMail("${smtpHost}:${smtpPort}", nil, "app@midbox.local", []string{"dev@midbox.local"}, msg); err != nil {
		log.Fatal(err)
	}
}`,
      },
      python: {
        label: "Python (smtplib)",
        code: `import smtplib
from email.message import EmailMessage

msg = EmailMessage()
msg["Subject"] = "Hello from Python"
msg["From"] = "app@midbox.local"
msg["To"] = "dev@midbox.local"
msg.set_content("Your one-time code is 482910.")
msg.add_alternative("<h2>Hello!</h2><p>Your code is <b>482910</b>.</p>", subtype="html")

with smtplib.SMTP("${smtpHost}", ${smtpPort}) as server:${
          authEnabled ? `\n    server.login("${user}", "${pass}")` : ""
        }
    server.send_message(msg)`,
      },
      node: {
        label: "Node (nodemailer)",
        code: `import nodemailer from "nodemailer";

const transporter = nodemailer.createTransport({
  host: "${smtpHost}",
  port: ${smtpPort},
  secure: false,${
    authEnabled
      ? `\n  auth: { user: "${user}", pass: "${pass}" },`
      : ""
  }
});

await transporter.sendMail({
  from: '"MidBox App" <app@midbox.local>',
  to: "dev@midbox.local",
  subject: "Your verification code is 482910",
  text: "Your verification code is 482910.",
  html: "<p>Your verification code is <strong>482910</strong>.</p>",
});`,
      },
      swaks: {
        label: "swaks CLI",
        code: authEnabled
          ? `swaks --server ${smtpHost}:${smtpPort} \\
  --auth PLAIN --auth-user "${user}" --auth-password "${pass}" \\
  --from app@midbox.local --to dev@midbox.local \\
  --header "Subject: Hello from swaks" \\
  --body "Your verification code is 482910."`
          : `swaks --server ${smtpHost}:${smtpPort} \\
  --from app@midbox.local --to dev@midbox.local \\
  --header "Subject: Hello from swaks" \\
  --body "Your verification code is 482910."`,
      },
    };
  }, [authEnabled, authPassword, authUsername, smtpHost, smtpPort]);

  const headerRows = useMemo(() => {
    if (!detail?.headers) return [];
    return Object.entries(detail.headers)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([k, vals]) => ({
        key: k,
        value: vals.join("\n"),
      }));
  }, [detail]);

  const renderDetailBody = () => {
    if (loadingDetail && !detail) {
      return (
        <div className="text-[12.5px] text-faint py-8 text-center font-mono">
          Loading email...
        </div>
      );
    }

    if (!detail) {
      return (
        <EmptyState
          icon={<Mail className="w-4 h-4" />}
          title={totalCount === 0 ? "Inbox is empty" : "Select an email to inspect"}
          description={
            totalCount === 0
              ? `Point your app's SMTP client to ${smtpHost}:${smtpPort}, send a test message, or seed realistic demo emails.`
              : "Choose any caught email from the inbox to preview sandboxed HTML, plain text, headers, raw .eml, or download attachments."
          }
          action={
            totalCount === 0 ? (
              <>
                <Button onClick={() => void handleSeedDemo()}>
                  <Sparkles className="w-3.5 h-3.5" />
                  <span>Seed Demo Emails</span>
                </Button>
                <Button variant="primary" onClick={() => setComposerOpen(true)}>
                  <Send className="w-3.5 h-3.5" />
                  <span>Send Test Email</span>
                </Button>
              </>
            ) : undefined
          }
        />
      );
    }

    const subTabs = [
      { id: "html", label: "HTML" },
      { id: "text", label: "Text" },
      { id: "headers", label: "Headers", badge: headerRows.length },
      { id: "raw", label: "Raw .eml" },
      {
        id: "attachments",
        label: "Attachments",
        badge: detail.attachments?.length ?? 0,
      },
    ];

    return (
      <div className="flex flex-col gap-3.5">
        {/* Envelope & Address Metadata */}
        <div className="bg-subtle border border-line rounded-[9px] px-3.5 py-2.5 flex flex-col gap-1.5 text-[12.5px]">
          <div className="flex items-baseline gap-2 min-w-0">
            <span className="text-faint font-mono text-[11px] uppercase w-14 shrink-0">From</span>
            <span className="font-mono text-ink break-all">
              {detail.from || detail.envelope_from || "-"}
            </span>
          </div>
          <div className="flex items-baseline gap-2 min-w-0">
            <span className="text-faint font-mono text-[11px] uppercase w-14 shrink-0">To</span>
            <span className="font-mono text-ink break-all">
              {(detail.to && detail.to.length > 0 ? detail.to : detail.envelope_to).join(", ") || "-"}
            </span>
          </div>
          {detail.cc && detail.cc.length > 0 && (
            <div className="flex items-baseline gap-2 min-w-0">
              <span className="text-faint font-mono text-[11px] uppercase w-14 shrink-0">Cc</span>
              <span className="font-mono text-muted break-all">{detail.cc.join(", ")}</span>
            </div>
          )}
          <div className="flex items-baseline justify-between gap-2 flex-wrap pt-0.5">
            <div className="flex items-baseline gap-2 min-w-0">
              <span className="text-faint font-mono text-[11px] uppercase w-14 shrink-0">Date</span>
              <span className="font-mono text-[12px] text-muted tnum">
                {formatTimestamp(detail.date || detail.received_at)}
              </span>
            </div>
            {detail.message_id && (
              <button
                type="button"
                onClick={() => onCopy(detail.message_id || "")}
                title="Copy Message-ID"
                className="inline-flex items-center gap-1 text-[11px] font-mono text-faint hover:text-ink bg-transparent border-0 cursor-pointer p-0 truncate max-w-[260px]"
              >
                <span className="truncate">{detail.message_id}</span>
                <Copy className="w-3 h-3 shrink-0" />
              </button>
            )}
          </div>
        </div>

        {/* One-Click OTP Code Copy Chips */}
        {detail.otp_codes && detail.otp_codes.length > 0 && (
          <div className="flex items-center gap-2 flex-wrap px-3.5 py-2.5 rounded-[9px] bg-ok-soft border border-line">
            <div className="inline-flex items-center gap-1.5 text-[12px] font-medium text-ok shrink-0">
              <KeyRound className="w-3.5 h-3.5" />
              <span>Detected Verification Code</span>
            </div>
            <div className="flex items-center gap-1.5 flex-wrap">
              {detail.otp_codes.map((code) => {
                const isCopied = copiedOtp === code;
                return (
                  <button
                    key={code}
                    type="button"
                    onClick={() => handleCopyOtp(code)}
                    title={`Copy OTP ${code}`}
                    className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-[6px] bg-surface border border-line-strong text-ink font-mono text-[13.5px] font-bold tracking-[0.12em] tnum cursor-pointer shadow-xs hover:bg-hover transition-colors"
                  >
                    <span>{code}</span>
                    {isCopied ? (
                      <Check className="w-3.5 h-3.5 text-ok" />
                    ) : (
                      <Copy className="w-3 h-3 text-muted" />
                    )}
                  </button>
                );
              })}
            </div>
          </div>
        )}

        {/* Content Sub-tabs */}
        <div className="flex items-center justify-between gap-2 flex-wrap">
          <SegmentedTabs
            items={subTabs}
            value={detailTab}
            onChange={(id) => setDetailTab(id as DetailSubTab)}
          />
          {detail.attachments && detail.attachments.length > 0 && detailTab !== "attachments" && (
            <button
              type="button"
              onClick={() => setDetailTab("attachments")}
              className="inline-flex items-center gap-1 text-[11.5px] font-mono text-muted hover:text-ink bg-subtle border border-line rounded-[6px] px-2 py-1 cursor-pointer transition-colors"
            >
              <Paperclip className="w-3 h-3" />
              <span>
                {detail.attachments.length}{" "}
                {detail.attachments.length === 1 ? "attachment" : "attachments"}
              </span>
            </button>
          )}
        </div>

        {/* Sub-tab Body */}
        {detailTab === "html" ? (
          detail.html_body ? (
            <div className="border border-line rounded-[9px] overflow-hidden bg-white shadow-xs">
              <iframe
                title={`Email HTML preview: ${detail.subject || detail.id}`}
                sandbox=""
                srcDoc={detail.html_body}
                className="w-full min-h-[380px] border-0 block bg-white"
              />
            </div>
          ) : (
            <EmptyState
              icon={<Code2 className="w-4 h-4" />}
              title="No HTML body"
              description="This email only contains a plain text body."
              action={
                detail.text_body ? (
                  <Button size="sm" onClick={() => setDetailTab("text")}>
                    View Plain Text
                  </Button>
                ) : undefined
              }
            />
          )
        ) : detailTab === "text" ? (
          detail.text_body ? (
            <JsonCodeBlock
              label="TEXT/PLAIN"
              value={detail.text_body}
              onCopy={onCopy}
              maxHeight="max-h-[460px]"
            />
          ) : (
            <EmptyState
              icon={<FileText className="w-4 h-4" />}
              title="No plain text part"
              description="This email does not include a text/plain MIME part."
            />
          )
        ) : detailTab === "headers" ? (
          <KeyValueTable keyHeader="Header" valueHeader="Value" rows={headerRows} />
        ) : detailTab === "raw" ? (
          <JsonCodeBlock
            label={`RAW .EML (${formatBytes(detail.size)})`}
            value={detail.raw}
            onCopy={onCopy}
            maxHeight="max-h-[480px]"
          />
        ) : (
          <div className="flex flex-col gap-2">
            {!detail.attachments || detail.attachments.length === 0 ? (
              <EmptyState
                icon={<Paperclip className="w-4 h-4" />}
                title="No attachments"
                description="This email does not contain any MIME attachments."
              />
            ) : (
              detail.attachments.map((att) => (
                <div
                  key={att.id}
                  className="flex items-center justify-between gap-3 px-3.5 py-2.5 bg-subtle border border-line rounded-[9px]"
                >
                  <div className="flex items-center gap-2.5 min-w-0">
                    <div className="w-8 h-8 rounded-[7px] bg-surface border border-line grid place-items-center text-muted shrink-0">
                      <Paperclip className="w-3.5 h-3.5" />
                    </div>
                    <div className="min-w-0">
                      <div className="flex items-center gap-1.5 min-w-0">
                        <span className="font-mono text-[12.5px] font-semibold text-ink truncate">
                          {att.filename}
                        </span>
                        {att.inline && (
                          <span className="text-[10px] font-mono uppercase px-1.5 py-0.5 rounded-[5px] bg-surface border border-line text-muted shrink-0">
                            inline
                          </span>
                        )}
                      </div>
                      <div className="text-[11.5px] font-mono text-faint tnum truncate">
                        {att.content_type} · {formatBytes(att.size)}
                        {att.content_id ? ` · cid:${att.content_id}` : ""}
                      </div>
                    </div>
                  </div>
                  <Button
                    size="sm"
                    disabled={downloadingIdx === att.index}
                    onClick={() => void handleDownloadAttachment(detail.id, att)}
                  >
                    <Download className="w-3.5 h-3.5" />
                    <span>{downloadingIdx === att.index ? "Downloading..." : "Download"}</span>
                  </Button>
                </div>
              ))
            )}
          </div>
        )}
      </div>
    );
  };

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          {
            id: "inbox",
            label: "Inbox",
            badge: running
              ? unreadCount > 0
                ? `${unreadCount}/${totalCount}`
                : totalCount
              : undefined,
          },
          { id: "quickstart", label: "Quick Start" },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          const next = id as MailTab;
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "quickstart"}
        actions={
          <>
            <Button
              size="sm"
              disabled={!running}
              onClick={() => void handleSeedDemo()}
              title="Seed realistic Chinese & English demo emails"
            >
              <Sparkles className="w-3.5 h-3.5" />
              <span>Seed Demo</span>
            </Button>
            <Button
              size="sm"
              variant="primary"
              disabled={!running}
              onClick={() => {
                setCompError(null);
                setComposerOpen(true);
              }}
            >
              <Send className="w-3.5 h-3.5" />
              <span>Send Test Email</span>
            </Button>
          </>
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
      >
        {activeTab === "inbox" ? (
          <SplitBrowser
            filter={filterText}
            filterPlaceholder="Search subject, from, body..."
            filterResetValue=""
            liveFilter
            onFilterChange={(v) => setFilterText(v)}
            onFilterSubmit={handleSearchSubmit}
            countLabel={
              appliedQuery
                ? `${messages.length} matched · ${totalCount} total (${unreadCount} unread)`
                : `${totalCount} emails · ${unreadCount} unread`
            }
            toolbarExtra={
              <>
                <IconButton
                  subtle
                  onClick={() => {
                    void loadMessages(appliedQuery);
                    void loadStats();
                  }}
                  title="Refresh inbox"
                  aria-label="Refresh inbox"
                >
                  <RefreshCw className="w-3.5 h-3.5" />
                </IconButton>
                {totalCount > 0 && (
                  <IconButton
                    subtle
                    onClick={() => setConfirmClearOpen(true)}
                    title="Clear all emails"
                    aria-label="Clear all emails"
                  >
                    <Trash2 className="w-3.5 h-3.5 text-err" />
                  </IconButton>
                )}
              </>
            }
            items={browserItems}
            selectedId={selectedId}
            emptyText={
              appliedQuery
                ? "No emails match your search."
                : "No emails caught yet. Send a test email or seed demo messages."
            }
            onSelect={(id) => void selectMessage(id)}
            defaultLeftWidth={340}
            detailHeader={
              <>
                <div className="flex items-center gap-2 min-w-0">
                  <strong
                    className="text-[13.5px] font-semibold truncate text-ink"
                    title={detail?.subject || "(No Subject)"}
                  >
                    {detail ? detail.subject || "(No Subject)" : "Message Inspector"}
                  </strong>
                  {detail && (
                    <span className="text-[11px] font-mono text-faint tnum shrink-0">
                      {formatBytes(detail.size)}
                    </span>
                  )}
                </div>
                {detail && (
                  <div className="flex items-center gap-1.5 shrink-0 flex-wrap">
                    <Button
                      size="sm"
                      onClick={() => void handleToggleRead()}
                      title={detail.read ? "Mark as unread" : "Mark as read"}
                    >
                      {detail.read ? (
                        <MailOpen className="w-3.5 h-3.5" />
                      ) : (
                        <MailCheck className="w-3.5 h-3.5" />
                      )}
                      <span>{detail.read ? "Mark Unread" : "Mark Read"}</span>
                    </Button>
                    <Button
                      size="sm"
                      onClick={() => handleDownloadEml(detail)}
                      title="Download raw .eml file"
                    >
                      <Download className="w-3.5 h-3.5" />
                      <span>.eml</span>
                    </Button>
                    <Button
                      size="sm"
                      variant="danger"
                      onClick={() => void handleDeleteMessage()}
                    >
                      <Trash2 className="w-3 h-3" />
                      <span>Delete</span>
                    </Button>
                  </div>
                )}
              </>
            }
            detailBody={renderDetailBody()}
          />
        ) : (
          <div className="flex-1 overflow-y-auto min-h-0">
            <div className="w-full max-w-[980px] mx-auto flex flex-col gap-4 pb-4">
              {/* Live Metrics */}
              <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Caught Emails</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {(stats?.total_messages ?? service.metrics.item_count).toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Unread</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {(stats?.unread_messages ?? unreadCount).toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Storage Used</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {formatBytes(stats?.storage_bytes ?? service.metrics.storage_bytes)}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Total SMTP Ops</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {(stats?.total_ops ?? service.metrics.total_ops).toLocaleString()}
                  </div>
                </div>
              </div>

              {/* Demo Seed Card */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
                <div>
                  <div className="text-[13.5px] font-semibold text-ink">Demo Inbox Emails</div>
                  <div className="text-[12px] text-muted mt-0.5">
                    Populates realistic Chinese &amp; English OTP verification codes, an HTML order
                    receipt with CSV/SVG attachments, and an ops alert email.
                  </div>
                </div>
                <div className="flex items-center gap-2">
                  <Button
                    size="sm"
                    disabled={!running}
                    onClick={() => setComposerOpen(true)}
                  >
                    <Send className="w-3.5 h-3.5" />
                    <span>Send Test Email</span>
                  </Button>
                  <Button
                    size="sm"
                    variant="primary"
                    disabled={!running}
                    onClick={() => void handleSeedDemo()}
                  >
                    <Sparkles className="w-3.5 h-3.5" />
                    <span>Seed Demo</span>
                  </Button>
                </div>
              </div>

              {/* Connection & Runtime Table */}
              <KeyValueTable
                keyHeader="SMTP Connection & Runtime"
                valueHeader="Value"
                rows={[
                  {
                    key: "SMTP Address",
                    value: (
                      <div className="flex items-center justify-between gap-2">
                        <span>
                          {smtpHost}:{smtpPort}
                        </span>
                        <Button
                          size="xs"
                          variant="subtle"
                          onClick={() => onCopy(`${smtpHost}:${smtpPort}`)}
                        >
                          <Copy className="w-3 h-3" />
                          <span>Copy</span>
                        </Button>
                      </div>
                    ),
                  },
                  {
                    key: "Authentication",
                    value: authEnabled
                      ? `Required (AUTH PLAIN / LOGIN · user: ${authUsername})`
                      : "Anonymous allowed (optional AUTH PLAIN / LOGIN)",
                  },
                  {
                    key: "Max Messages",
                    value: String(
                      stats?.max_messages ?? service.options?.max_messages ?? 500,
                    ),
                  },
                  {
                    key: "Max Message Size",
                    value: `${stats?.max_size_mb ?? service.options?.max_size_mb ?? 10} MB`,
                  },
                  {
                    key: "Persistence",
                    value:
                      (stats?.persist ?? Boolean(service.options?.persist ?? true))
                        ? "Enabled (.eml files + index.jsonl)"
                        : "In-memory only",
                  },
                  { key: "Engine", value: service.meta.engine },
                  { key: "Data Directory", value: service.data_dir || "-" },
                  {
                    key: "Uptime",
                    value: formatDuration(
                      stats?.uptime_seconds ?? service.metrics.uptime_seconds ?? 0,
                    ),
                  },
                ]}
              />

              {/* Quick Start Snippets */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
                <div className="flex items-center justify-between gap-2 flex-wrap">
                  <div className="text-[13.5px] font-semibold text-ink">
                    Quick Start Snippets
                  </div>
                  <div
                    role="tablist"
                    className="inline-flex items-center gap-1 p-0.5 rounded-[7px] bg-sidebar border border-line"
                  >
                    {(["go", "python", "node", "swaks"] as SnippetKind[]).map((kind) => (
                      <button
                        key={kind}
                        type="button"
                        role="tab"
                        aria-selected={snippetKind === kind}
                        onClick={() => setSnippetKind(kind)}
                        className={`px-2.5 h-6 rounded-[5px] text-[11.5px] cursor-pointer border-0 transition-colors ${
                          snippetKind === kind
                            ? "bg-surface text-ink font-semibold shadow-xs"
                            : "bg-transparent text-muted hover:text-ink"
                        }`}
                      >
                        {snippets[kind].label}
                      </button>
                    ))}
                  </div>
                </div>
                <JsonCodeBlock
                  label={snippets[snippetKind].label}
                  value={snippets[snippetKind].code}
                  onCopy={onCopy}
                />
              </div>
            </div>
          </div>
        )}
      </WorkbenchShell>

      {/* Send Test Email SlideDrawer */}
      <SlideDrawer
        open={composerOpen}
        title="Send Test Email"
        subtitle={`Delivers directly into ${smtpHost}:${smtpPort} Inbox`}
        size="lg"
        onClose={() => {
          setCompError(null);
          setComposerOpen(false);
        }}
        footer={
          <>
            <Button
              onClick={() => {
                setCompError(null);
                setComposerOpen(false);
              }}
            >
              Cancel
            </Button>
            <Button
              type="submit"
              form="smtp-send-test-form"
              variant="primary"
              disabled={sendingTest}
            >
              <Send className="w-3.5 h-3.5" />
              <span>{sendingTest ? "Sending..." : "Send Email"}</span>
            </Button>
          </>
        }
      >
        <form
          id="smtp-send-test-form"
          noValidate
          onSubmit={(e) => void handleSendTestSubmit(e)}
          className="flex flex-col gap-3.5"
        >
          {compError && (
            <div
              role="alert"
              className="text-[12.5px] text-err bg-err-soft px-3 py-2 rounded-[7px]"
            >
              {compError}
            </div>
          )}

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">From</span>
            <input
              type="text"
              value={compFrom}
              onChange={(e) => {
                setCompFrom(e.target.value);
                if (compError) setCompError(null);
              }}
              placeholder="noreply@midbox.local"
              className="field-input font-mono text-[12.5px] w-full"
            />
          </label>

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">
              To <span className="text-faint font-normal">(comma-separated)</span>
            </span>
            <input
              type="text"
              value={compTo}
              onChange={(e) => {
                setCompTo(e.target.value);
                if (compError) setCompError(null);
              }}
              placeholder="dev@midbox.local"
              className="field-input font-mono text-[12.5px] w-full"
            />
          </label>

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Subject</span>
            <input
              type="text"
              value={compSubject}
              onChange={(e) => setCompSubject(e.target.value)}
              placeholder="Test Email from MidBox"
              className="field-input text-[12.5px] w-full"
            />
          </label>

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Plain Text Body</span>
            <textarea
              rows={4}
              value={compText}
              onChange={(e) => {
                setCompText(e.target.value);
                if (compError) setCompError(null);
              }}
              placeholder="Plain text content..."
              className="field-input font-mono text-[12px] w-full resize-y"
            />
          </label>

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">
              HTML Body <span className="text-faint font-normal">(optional)</span>
            </span>
            <textarea
              rows={6}
              value={compHtml}
              onChange={(e) => {
                setCompHtml(e.target.value);
                if (compError) setCompError(null);
              }}
              placeholder="<div>Optional HTML content...</div>"
              className="field-input font-mono text-[12px] w-full resize-y"
            />
          </label>
        </form>
      </SlideDrawer>

      {/* Clear All Emails Confirmation Modal */}
      <Modal
        open={confirmClearOpen}
        title="Clear Inbox"
        onClose={() => setConfirmClearOpen(false)}
      >
        <div className="px-[18px] py-4 flex flex-col gap-4">
          <p className="m-0 text-[13px] text-muted leading-relaxed">
            Delete all <strong className="text-ink font-mono">{totalCount}</strong> caught{" "}
            {totalCount === 1 ? "email" : "emails"} from this namespace? This action cannot be
            undone.
          </p>
          <div className="flex items-center justify-end gap-2">
            <Button onClick={() => setConfirmClearOpen(false)} disabled={clearingAll}>
              Cancel
            </Button>
            <Button
              variant="danger"
              disabled={clearingAll}
              onClick={() => void handleClearAll()}
            >
              <Trash2 className="w-3.5 h-3.5" />
              <span>{clearingAll ? "Clearing..." : "Clear All"}</span>
            </Button>
          </div>
        </div>
      </Modal>
    </>
  );
}
