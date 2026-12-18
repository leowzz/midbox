import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { RefreshCw, Send, Sparkles, Trash2 } from "lucide-react";
import { api, formatBytes } from "@/api/client";
import { Button, IconButton } from "@/components/ui";
import { SplitBrowser, WorkbenchShell, type BrowserItem } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mailMessages } from "@/i18n/workbenches/mail";
import type { WorkbenchProps } from "@/workbenches/registry";
import { MailDetailBody, MailDetailHeader } from "./MailDetailPane";
import {
  ClearEmailsModal,
  MailComposerDrawer,
  type SendTestEmailPayload,
} from "./MailDialogs";
import { MailQuickStartTab } from "./MailQuickStartTab";
import type {
  DetailSubTab,
  MailAttachmentDownload,
  MailAttachmentMeta,
  MailMessageDetail,
  MailMessagesResult,
  MailMessageSummary,
  MailStats,
  MailTab,
} from "./types";
import { base64ToUint8Array, formatShortTime, triggerBlobDownload } from "./utils";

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
  const { t } = useI18n();
  const wt = useScopedT(mailMessages);
  const resolveTab = (tab?: string): MailTab => {
    if (tab === "quickstart" || tab === "runtime") return "quickstart";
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
  const [composerOpen, setComposerOpen] = useState(false);
  const selectSeqRef = useRef(0);
  const selectedIdRef = useRef<string | null>(null);
  selectedIdRef.current = selectedId;

  const [stats, setStats] = useState<MailStats | null>(null);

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
      onToast(wt("toast.emailDeleted"));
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
      onToast(wt("toast.clearedEmails", { count: res.deleted }));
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
      onToast(wt("toast.seededDemo", { count: res.count }));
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

  const handleSendTest = async (payload: SendTestEmailPayload) => {
    const res = await inspect<{ id: string }>("send_test", {
      from: payload.from,
      to: payload.to,
      subject: payload.subject,
      text: payload.text,
      html: payload.html,
    });
    onToast(wt("toast.testSent"));
    await onRefresh();
    await loadMessages(appliedQuery);
    await loadStats();
    setActiveTab("inbox");
    if (res.id) {
      void selectMessage(res.id);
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
      const subj = m.subject || wt("mail.noSubject");
      const label = m.read ? subj : `● ${subj}`;
      const sublabel = `${m.from || m.envelope_from || wt("mail.unknownSender")} · ${formatShortTime(m.received_at)}`;
      let badge: string | undefined;
      let badgeClass: string | undefined;
      if (m.otp_code) {
        badge = m.otp_code;
        badgeClass = "badge-zset";
      } else if (m.attachment_count > 0) {
        badge = wt("badge.attachments", { count: m.attachment_count });
        badgeClass = "badge-set";
      } else if (!m.read) {
        badge = wt("badge.new");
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
  }, [messages, wt]);

  const smtpHost = stats?.host || service.host || "127.0.0.1";
  const smtpPort = stats?.port || service.port || 1025;
  const authUsername = stats?.username ?? String(service.options?.username ?? "");
  const authPassword = String(service.options?.password ?? "");
  const authEnabled = false;

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          {
            id: "inbox",
            label: wt("tab.inbox"),
            badge: running
              ? unreadCount > 0
                ? `${unreadCount}/${totalCount}`
                : totalCount
              : undefined,
          },
          { id: "quickstart", label: t("common.quickStart") },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          const next = id as MailTab;
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "quickstart"}
        actions={
          activeTab !== "quickstart" ? (
            <>
              <Button
                size="sm"
                disabled={!running}
                onClick={() => void handleSeedDemo()}
                title={wt("btn.seedDemoTitle")}
              >
                <Sparkles className="w-3.5 h-3.5" />
                <span>{t("common.seedDemo")}</span>
              </Button>
              <Button
                size="sm"
                variant="primary"
                disabled={!running}
                onClick={() => setComposerOpen(true)}
              >
                <Send className="w-3.5 h-3.5" />
                <span>{wt("btn.sendTestEmail")}</span>
              </Button>
            </>
          ) : undefined
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
      >
        {activeTab === "inbox" ? (
          <SplitBrowser
            filter={filterText}
            filterPlaceholder={wt("filter.placeholder")}
            filterResetValue=""
            liveFilter
            onFilterChange={(v) => setFilterText(v)}
            onFilterSubmit={handleSearchSubmit}
            countLabel={
              appliedQuery
                ? wt("filter.matchedCount", {
                    matched: messages.length,
                    total: totalCount,
                    unread: unreadCount,
                  })
                : wt("filter.totalCount", {
                    total: totalCount,
                    unread: unreadCount,
                  })
            }
            toolbarExtra={
              <>
                <IconButton
                  subtle
                  onClick={() => {
                    void loadMessages(appliedQuery);
                    void loadStats();
                  }}
                  title={wt("btn.refreshInbox")}
                  aria-label={wt("btn.refreshInbox")}
                >
                  <RefreshCw className="w-3.5 h-3.5" />
                </IconButton>
                {totalCount > 0 && (
                  <IconButton
                    subtle
                    onClick={() => setConfirmClearOpen(true)}
                    title={wt("btn.clearAllTitle")}
                    aria-label={wt("btn.clearAllTitle")}
                  >
                    <Trash2 className="w-3.5 h-3.5 text-err" />
                  </IconButton>
                )}
              </>
            }
            items={browserItems}
            selectedId={selectedId}
            emptyText={
              appliedQuery ? wt("filter.searchEmpty") : wt("filter.inboxEmpty")
            }
            onSelect={(id) => void selectMessage(id)}
            defaultLeftWidth={340}
            detailHeader={
              <MailDetailHeader
                detail={detail}
                onToggleRead={() => void handleToggleRead()}
                onDownloadEml={handleDownloadEml}
                onDelete={() => void handleDeleteMessage()}
              />
            }
            detailBody={
              <MailDetailBody
                detail={detail}
                loadingDetail={loadingDetail}
                totalCount={totalCount}
                smtpHost={smtpHost}
                smtpPort={smtpPort}
                detailTab={detailTab}
                onDetailTabChange={setDetailTab}
                copiedOtp={copiedOtp}
                onCopyOtp={handleCopyOtp}
                downloadingIdx={downloadingIdx}
                onDownloadAttachment={(msgId, att) => void handleDownloadAttachment(msgId, att)}
                onSeedDemo={() => void handleSeedDemo()}
                onOpenComposer={() => setComposerOpen(true)}
                onCopy={onCopy}
              />
            }
          />
        ) : (
          <MailQuickStartTab
            service={service}
            stats={stats}
            running={running}
            unreadCount={unreadCount}
            smtpHost={smtpHost}
            smtpPort={smtpPort}
            authEnabled={authEnabled}
            authUsername={authUsername}
            authPassword={authPassword}
            onOpenComposer={() => setComposerOpen(true)}
            onSeedDemo={() => void handleSeedDemo()}
            onCopy={onCopy}
          />
        )}
      </WorkbenchShell>

      <MailComposerDrawer
        open={composerOpen}
        smtpHost={smtpHost}
        smtpPort={smtpPort}
        onSend={handleSendTest}
        onToast={onToast}
        onClose={() => setComposerOpen(false)}
      />

      <ClearEmailsModal
        open={confirmClearOpen}
        totalCount={totalCount}
        clearing={clearingAll}
        onConfirm={() => void handleClearAll()}
        onClose={() => setConfirmClearOpen(false)}
      />
    </>
  );
}
