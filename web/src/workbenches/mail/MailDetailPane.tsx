import { useMemo } from "react";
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
  Send,
  Sparkles,
  Trash2,
} from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, EmptyState, SegmentedTabs } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mailMessages } from "@/i18n/workbenches/mail";
import type { DetailSubTab, MailAttachmentMeta, MailMessageDetail } from "./types";
import { formatTimestamp } from "./utils";

interface MailDetailHeaderProps {
  detail: MailMessageDetail | null;
  onToggleRead: () => void;
  onDownloadEml: (msg: MailMessageDetail) => void;
  onDelete: () => void;
}

export function MailDetailHeader({
  detail,
  onToggleRead,
  onDownloadEml,
  onDelete,
}: MailDetailHeaderProps) {
  const { t } = useI18n();
  const wt = useScopedT(mailMessages);

  return (
    <>
      <div className="flex items-center gap-2 min-w-0">
        <strong
          className="text-[13.5px] font-semibold truncate text-ink"
          title={detail?.subject || wt("mail.noSubject")}
        >
          {detail ? detail.subject || wt("mail.noSubject") : wt("detail.inspectorTitle")}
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
            onClick={onToggleRead}
            title={detail.read ? wt("btn.markUnreadTitle") : wt("btn.markReadTitle")}
          >
            {detail.read ? (
              <MailOpen className="w-3.5 h-3.5" />
            ) : (
              <MailCheck className="w-3.5 h-3.5" />
            )}
            <span>{detail.read ? wt("btn.markUnread") : wt("btn.markRead")}</span>
          </Button>
          <Button
            size="sm"
            onClick={() => onDownloadEml(detail)}
            title={wt("btn.downloadEmlTitle")}
          >
            <Download className="w-3.5 h-3.5" />
            <span>.eml</span>
          </Button>
          <Button size="sm" variant="danger" onClick={onDelete}>
            <Trash2 className="w-3 h-3" />
            <span>{t("common.delete")}</span>
          </Button>
        </div>
      )}
    </>
  );
}

interface MailDetailBodyProps {
  detail: MailMessageDetail | null;
  loadingDetail: boolean;
  totalCount: number;
  smtpHost: string;
  smtpPort: number;
  detailTab: DetailSubTab;
  onDetailTabChange: (tab: DetailSubTab) => void;
  copiedOtp: string | null;
  onCopyOtp: (code: string) => void;
  downloadingIdx: number | null;
  onDownloadAttachment: (msgId: string, att: MailAttachmentMeta) => void;
  onSeedDemo: () => void;
  onOpenComposer: () => void;
  onCopy: (text: string) => void;
}

export function MailDetailBody({
  detail,
  loadingDetail,
  totalCount,
  smtpHost,
  smtpPort,
  detailTab,
  onDetailTabChange,
  copiedOtp,
  onCopyOtp,
  downloadingIdx,
  onDownloadAttachment,
  onSeedDemo,
  onOpenComposer,
  onCopy,
}: MailDetailBodyProps) {
  const { t } = useI18n();
  const wt = useScopedT(mailMessages);

  const headerRows = useMemo(() => {
    if (!detail?.headers) return [];
    return Object.entries(detail.headers)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([k, vals]) => ({
        key: k,
        value: vals.join("\n"),
      }));
  }, [detail]);

  if (loadingDetail && !detail) {
    return (
      <div className="text-[12.5px] text-faint py-8 text-center font-mono">
        {wt("detail.loading")}
      </div>
    );
  }

  if (!detail) {
    return (
      <EmptyState
        icon={<Mail className="w-4 h-4" />}
        title={totalCount === 0 ? wt("empty.inboxEmpty") : wt("empty.selectEmail")}
        description={
          totalCount === 0
            ? wt("empty.inboxEmptyDesc", { addr: `${smtpHost}:${smtpPort}` })
            : wt("empty.selectEmailDesc")
        }
        action={
          totalCount === 0 ? (
            <>
              <Button onClick={onSeedDemo}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{wt("btn.seedDemoEmails")}</span>
              </Button>
              <Button variant="primary" onClick={onOpenComposer}>
                <Send className="w-3.5 h-3.5" />
                <span>{wt("btn.sendTestEmail")}</span>
              </Button>
            </>
          ) : undefined
        }
      />
    );
  }

  const subTabs = [
    { id: "html", label: wt("subtab.html") },
    { id: "text", label: wt("subtab.text") },
    { id: "headers", label: wt("subtab.headers"), badge: headerRows.length },
    { id: "raw", label: wt("subtab.raw") },
    {
      id: "attachments",
      label: wt("subtab.attachments"),
      badge: detail.attachments?.length ?? 0,
    },
  ];

  return (
    <div className="flex flex-col gap-3.5">
      {/* Envelope & Address Metadata */}
      <div className="bg-subtle border border-line rounded-[9px] px-3.5 py-2.5 flex flex-col gap-1.5 text-[12.5px]">
        <div className="flex items-baseline gap-2 min-w-0">
          <span className="text-faint font-mono text-[11px] uppercase w-14 shrink-0">
            {wt("meta.from")}
          </span>
          <span className="font-mono text-ink break-all">
            {detail.from || detail.envelope_from || "-"}
          </span>
        </div>
        <div className="flex items-baseline gap-2 min-w-0">
          <span className="text-faint font-mono text-[11px] uppercase w-14 shrink-0">
            {wt("meta.to")}
          </span>
          <span className="font-mono text-ink break-all">
            {(detail.to && detail.to.length > 0 ? detail.to : detail.envelope_to).join(", ") || "-"}
          </span>
        </div>
        {detail.cc && detail.cc.length > 0 && (
          <div className="flex items-baseline gap-2 min-w-0">
            <span className="text-faint font-mono text-[11px] uppercase w-14 shrink-0">
              {wt("meta.cc")}
            </span>
            <span className="font-mono text-muted break-all">{detail.cc.join(", ")}</span>
          </div>
        )}
        <div className="flex items-baseline justify-between gap-2 flex-wrap pt-0.5">
          <div className="flex items-baseline gap-2 min-w-0">
            <span className="text-faint font-mono text-[11px] uppercase w-14 shrink-0">
              {wt("meta.date")}
            </span>
            <span className="font-mono text-[12px] text-muted tnum">
              {formatTimestamp(detail.date || detail.received_at)}
            </span>
          </div>
          {detail.message_id && (
            <button
              type="button"
              onClick={() => onCopy(detail.message_id || "")}
              title={wt("btn.copyMessageId")}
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
            <span>{wt("detail.detectedOtp")}</span>
          </div>
          <div className="flex items-center gap-1.5 flex-wrap">
            {detail.otp_codes.map((code) => {
              const isCopied = copiedOtp === code;
              return (
                <button
                  key={code}
                  type="button"
                  onClick={() => onCopyOtp(code)}
                  title={wt("detail.copyOtpTitle", { code })}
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
          onChange={(id) => onDetailTabChange(id as DetailSubTab)}
        />
        {detail.attachments && detail.attachments.length > 0 && detailTab !== "attachments" && (
          <button
            type="button"
            onClick={() => onDetailTabChange("attachments")}
            className="inline-flex items-center gap-1 text-[11.5px] font-mono text-muted hover:text-ink bg-subtle border border-line rounded-[6px] px-2 py-1 cursor-pointer transition-colors"
          >
            <Paperclip className="w-3 h-3" />
            <span>
              {detail.attachments.length === 1
                ? wt("detail.attachmentCountOne", { count: 1 })
                : wt("detail.attachmentCountMany", { count: detail.attachments.length })}
            </span>
          </button>
        )}
      </div>

      {/* Sub-tab Body */}
      {detailTab === "html" ? (
        detail.html_body ? (
          <div className="border border-line rounded-[9px] overflow-hidden bg-white shadow-xs">
            <iframe
              title={wt("detail.htmlPreviewTitle", { subject: detail.subject || detail.id })}
              sandbox=""
              srcDoc={detail.html_body}
              className="w-full min-h-[380px] border-0 block bg-white"
            />
          </div>
        ) : (
          <EmptyState
            icon={<Code2 className="w-4 h-4" />}
            title={wt("detail.noHtmlTitle")}
            description={wt("detail.noHtmlDesc")}
            action={
              detail.text_body ? (
                <Button size="sm" onClick={() => onDetailTabChange("text")}>
                  {wt("btn.viewPlainText")}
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
            title={wt("detail.noTextTitle")}
            description={wt("detail.noTextDesc")}
          />
        )
      ) : detailTab === "headers" ? (
        <KeyValueTable
          keyHeader={wt("col.header")}
          valueHeader={t("common.value")}
          rows={headerRows}
        />
      ) : detailTab === "raw" ? (
        <JsonCodeBlock
          label={wt("detail.rawEmlLabel", { size: formatBytes(detail.size) })}
          value={detail.raw}
          onCopy={onCopy}
          maxHeight="max-h-[480px]"
        />
      ) : (
        <div className="flex flex-col gap-2">
          {!detail.attachments || detail.attachments.length === 0 ? (
            <EmptyState
              icon={<Paperclip className="w-4 h-4" />}
              title={wt("detail.noAttachmentsTitle")}
              description={wt("detail.noAttachmentsDesc")}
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
                          {wt("detail.inlineBadge")}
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
                  onClick={() => onDownloadAttachment(detail.id, att)}
                >
                  <Download className="w-3.5 h-3.5" />
                  <span>
                    {downloadingIdx === att.index ? wt("btn.downloading") : wt("btn.download")}
                  </span>
                </Button>
              </div>
            ))
          )}
        </div>
      )}
    </div>
  );
}
