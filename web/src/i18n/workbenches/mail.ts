import type { LocaleMessages } from "@/i18n";

const zh = {
  "tab.inbox": "收件箱",

  "mail.noSubject": "（无主题）",
  "mail.unknownSender": "未知发件人",

  "badge.attachments": "{count} 附件",
  "badge.new": "未读",

  "toast.emailDeleted": "已删除邮件",
  "toast.clearedEmails": "已清空 {count} 封邮件",
  "toast.seededDemo": "已填充 {count} 封示例邮件",
  "toast.testSent": "测试邮件已投递至收件箱",

  "err.recipientRequired": "请填写收件人（To）。",
  "err.bodyRequired": "发送前请至少填写纯文本或 HTML 正文。",

  "btn.seedDemoTitle": "填充逼真的中英文示例邮件",
  "btn.seedDemoEmails": "填充示例邮件",
  "btn.sendTestEmail": "发送测试邮件",
  "btn.refreshInbox": "刷新收件箱",
  "btn.clearAllTitle": "清空全部邮件",
  "btn.markUnread": "标为未读",
  "btn.markRead": "标为已读",
  "btn.markUnreadTitle": "标记为未读",
  "btn.markReadTitle": "标记为已读",
  "btn.downloadEmlTitle": "下载原始 .eml 文件",
  "btn.copyMessageId": "复制 Message-ID",
  "btn.viewPlainText": "查看纯文本",
  "btn.download": "下载",
  "btn.downloading": "下载中...",

  "filter.placeholder": "搜索主题、发件人、正文...",
  "filter.matchedCount": "匹配 {matched} 封 · 共 {total} 封（{unread} 封未读）",
  "filter.totalCount": "共 {total} 封邮件 · {unread} 封未读",
  "filter.searchEmpty": "没有匹配搜索条件的邮件。",
  "filter.inboxEmpty": "尚未捕获任何邮件。可发送测试邮件或填充示例邮件。",

  "empty.inboxEmpty": "收件箱为空",
  "empty.selectEmail": "请选择一封邮件以查看详情",
  "empty.inboxEmptyDesc":
    "将应用的 SMTP 客户端指向 {addr}、发送测试邮件，或填充逼真的示例邮件。",
  "empty.selectEmailDesc":
    "从左侧收件箱选择任意捕获的邮件，可预览沙箱 HTML、纯文本、邮件头、原始 .eml 或下载附件。",

  "detail.inspectorTitle": "邮件检查器",
  "detail.loading": "正在加载邮件...",
  "detail.detectedOtp": "识别到验证码",
  "detail.copyOtpTitle": "复制验证码 {code}",
  "detail.attachmentCountOne": "{count} 个附件",
  "detail.attachmentCountMany": "{count} 个附件",
  "detail.htmlPreviewTitle": "邮件 HTML 预览：{subject}",
  "detail.noHtmlTitle": "无 HTML 正文",
  "detail.noHtmlDesc": "此邮件仅包含纯文本正文。",
  "detail.noTextTitle": "无纯文本部分",
  "detail.noTextDesc": "此邮件不包含 text/plain MIME 部分。",
  "detail.rawEmlLabel": "原始 .EML（{size}）",
  "detail.noAttachmentsTitle": "无附件",
  "detail.noAttachmentsDesc": "此邮件不包含任何 MIME 附件。",
  "detail.inlineBadge": "内联",

  "subtab.html": "HTML",
  "subtab.text": "纯文本",
  "subtab.headers": "邮件头",
  "subtab.raw": "原始 .eml",
  "subtab.attachments": "附件",

  "meta.from": "发件人",
  "meta.to": "收件人",
  "meta.cc": "抄送",
  "meta.date": "时间",

  "col.header": "邮件头",

  "metric.caughtEmails": "已捕获邮件",
  "metric.unread": "未读邮件",
  "metric.storageUsed": "已用存储",
  "metric.totalSmtpOps": "SMTP 总操作数",

  "demo.title": "演示收件箱邮件",
  "demo.desc":
    "填充逼真的中英文 OTP 验证码邮件、带 CSV/SVG 附件的 HTML 订单回执以及运维告警邮件。",

  "runtime.connectionHeader": "SMTP 连接与运行时",
  "runtime.smtpAddress": "SMTP 地址",
  "runtime.authentication": "鉴权模式",
  "runtime.authDisabledDesc":
    "已关闭（开发模式：接受匿名连接或任意 AUTH PLAIN/LOGIN/CRAM-MD5/XOAUTH2 凭据）",
  "runtime.maxMessages": "最大保留邮件数",
  "runtime.maxMessageSize": "单封邮件上限",
  "runtime.persistence": "持久化",
  "runtime.persistEnabled": "已开启（.eml 文件 + index.jsonl）",
  "runtime.persistMemoryOnly": "仅内存",
  "runtime.engine": "引擎",
  "runtime.dataDir": "数据目录",
  "runtime.uptime": "运行时间",

  "quickstart.title": "客户端快速上手",

  "composer.title": "发送测试邮件",
  "composer.subtitle": "直接投递至 {addr} 收件箱",
  "composer.sending": "发送中...",
  "composer.sendBtn": "发送邮件",
  "composer.fromLabel": "发件人 (From)",
  "composer.toLabel": "收件人 (To)",
  "composer.toHint": "（多个地址用逗号分隔）",
  "composer.subjectLabel": "主题",
  "composer.subjectPlaceholder": "来自 MidBox 的测试邮件",
  "composer.textBodyLabel": "纯文本正文",
  "composer.textBodyPlaceholder": "纯文本内容...",
  "composer.htmlBodyLabel": "HTML 正文",
  "composer.optionalHint": "（可选）",
  "composer.htmlBodyPlaceholder": "<div>可选 HTML 内容...</div>",

  "clearModal.title": "清空收件箱",
  "clearModal.promptPrefix": "确定永久删除当前命名空间中已捕获的全部 ",
  "clearModal.promptSuffixOne": " 封邮件吗？此操作无法撤销。",
  "clearModal.promptSuffixMany": " 封邮件吗？此操作无法撤销。",
  "clearModal.clearing": "清空中...",
  "clearModal.confirmBtn": "全部清空",
} as const;

type Key = keyof typeof zh;

const en: Record<Key, string> = {
  "tab.inbox": "Inbox",

  "mail.noSubject": "(No Subject)",
  "mail.unknownSender": "unknown",

  "badge.attachments": "{count} ATT",
  "badge.new": "NEW",

  "toast.emailDeleted": "Deleted email",
  "toast.clearedEmails": "Cleared {count} emails",
  "toast.seededDemo": "Seeded {count} demo emails",
  "toast.testSent": "Test email delivered to Inbox",

  "err.recipientRequired": "Recipient (To) is required.",
  "err.bodyRequired": "Enter a Plain Text or HTML body before sending.",

  "btn.seedDemoTitle": "Seed realistic Chinese & English demo emails",
  "btn.seedDemoEmails": "Seed Demo Emails",
  "btn.sendTestEmail": "Send Test Email",
  "btn.refreshInbox": "Refresh inbox",
  "btn.clearAllTitle": "Clear all emails",
  "btn.markUnread": "Mark Unread",
  "btn.markRead": "Mark Read",
  "btn.markUnreadTitle": "Mark as unread",
  "btn.markReadTitle": "Mark as read",
  "btn.downloadEmlTitle": "Download raw .eml file",
  "btn.copyMessageId": "Copy Message-ID",
  "btn.viewPlainText": "View Plain Text",
  "btn.download": "Download",
  "btn.downloading": "Downloading...",

  "filter.placeholder": "Search subject, from, body...",
  "filter.matchedCount": "{matched} matched · {total} total ({unread} unread)",
  "filter.totalCount": "{total} emails · {unread} unread",
  "filter.searchEmpty": "No emails match your search.",
  "filter.inboxEmpty": "No emails caught yet. Send a test email or seed demo messages.",

  "empty.inboxEmpty": "Inbox is empty",
  "empty.selectEmail": "Select an email to inspect",
  "empty.inboxEmptyDesc":
    "Point your app's SMTP client to {addr}, send a test message, or seed realistic demo emails.",
  "empty.selectEmailDesc":
    "Choose any caught email from the inbox to preview sandboxed HTML, plain text, headers, raw .eml, or download attachments.",

  "detail.inspectorTitle": "Message Inspector",
  "detail.loading": "Loading email...",
  "detail.detectedOtp": "Detected Verification Code",
  "detail.copyOtpTitle": "Copy OTP {code}",
  "detail.attachmentCountOne": "{count} attachment",
  "detail.attachmentCountMany": "{count} attachments",
  "detail.htmlPreviewTitle": "Email HTML preview: {subject}",
  "detail.noHtmlTitle": "No HTML body",
  "detail.noHtmlDesc": "This email only contains a plain text body.",
  "detail.noTextTitle": "No plain text part",
  "detail.noTextDesc": "This email does not include a text/plain MIME part.",
  "detail.rawEmlLabel": "RAW .EML ({size})",
  "detail.noAttachmentsTitle": "No attachments",
  "detail.noAttachmentsDesc": "This email does not contain any MIME attachments.",
  "detail.inlineBadge": "inline",

  "subtab.html": "HTML",
  "subtab.text": "Text",
  "subtab.headers": "Headers",
  "subtab.raw": "Raw .eml",
  "subtab.attachments": "Attachments",

  "meta.from": "From",
  "meta.to": "To",
  "meta.cc": "Cc",
  "meta.date": "Date",

  "col.header": "Header",

  "metric.caughtEmails": "Caught Emails",
  "metric.unread": "Unread",
  "metric.storageUsed": "Storage Used",
  "metric.totalSmtpOps": "Total SMTP Ops",

  "demo.title": "Demo Inbox Emails",
  "demo.desc":
    "Populates realistic Chinese & English OTP verification codes, an HTML order receipt with CSV/SVG attachments, and an ops alert email.",

  "runtime.connectionHeader": "SMTP Connection & Runtime",
  "runtime.smtpAddress": "SMTP Address",
  "runtime.authentication": "Authentication",
  "runtime.authDisabledDesc":
    "Disabled (dev mode — accepts anonymous or any AUTH PLAIN/LOGIN/CRAM-MD5/XOAUTH2 credentials)",
  "runtime.maxMessages": "Max Messages",
  "runtime.maxMessageSize": "Max Message Size",
  "runtime.persistence": "Persistence",
  "runtime.persistEnabled": "Enabled (.eml files + index.jsonl)",
  "runtime.persistMemoryOnly": "In-memory only",
  "runtime.engine": "Engine",
  "runtime.dataDir": "Data Directory",
  "runtime.uptime": "Uptime",

  "quickstart.title": "Quick Start Snippets",

  "composer.title": "Send Test Email",
  "composer.subtitle": "Delivers directly into {addr} Inbox",
  "composer.sending": "Sending...",
  "composer.sendBtn": "Send Email",
  "composer.fromLabel": "From",
  "composer.toLabel": "To",
  "composer.toHint": "(comma-separated)",
  "composer.subjectLabel": "Subject",
  "composer.subjectPlaceholder": "Test Email from MidBox",
  "composer.textBodyLabel": "Plain Text Body",
  "composer.textBodyPlaceholder": "Plain text content...",
  "composer.htmlBodyLabel": "HTML Body",
  "composer.optionalHint": "(optional)",
  "composer.htmlBodyPlaceholder": "<div>Optional HTML content...</div>",

  "clearModal.title": "Clear Inbox",
  "clearModal.promptPrefix": "Delete all ",
  "clearModal.promptSuffixOne": " caught email from this namespace? This action cannot be undone.",
  "clearModal.promptSuffixMany": " caught emails from this namespace? This action cannot be undone.",
  "clearModal.clearing": "Clearing...",
  "clearModal.confirmBtn": "Clear All",
};

export const mailMessages: LocaleMessages<Key> = { zh, en };
