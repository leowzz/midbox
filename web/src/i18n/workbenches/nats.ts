import type { LocaleMessages } from "@/i18n";

const zh = {
  // Tabs
  "tab.stream": "实时消息流",
  "tab.subscriptions": "订阅列表",
  "tab.clients": "客户端",

  // Buttons & actions
  "btn.request": "请求测试",
  "btn.publish": "发布",
  "btn.publishing": "发布中...",
  "btn.send": "发送",
  "btn.kick": "断开",
  "btn.kickClient": "断开客户端",
  "btn.seeding": "填充中...",
  "btn.requestReply": "Request-Reply 测试",
  "btn.editRepublish": "编辑并重发",
  "btn.republish": "重新发布",
  "btn.republishBinary": "重发二进制消息",
  "btn.filterInStream": "在实时消息流中过滤",
  "btn.publishToSubject": "向此 Subject 发布",
  "btn.clearResult": "清空响应",
  "btn.sendRequest": "发送请求",
  "btn.waitingReply": "等待响应...",
  "btn.clearing": "清空中...",
  "btn.clearAll": "全部清空",

  // Toasts
  "toast.subjectRequired": "请输入 Subject",
  "toast.invalidSubject": "发布 Subject 不能包含通配符（* 或 >）或空白字符",
  "toast.publishedOne": "已发布到 {subject}（匹配 {count} 个订阅者）",
  "toast.publishedMany": "已发布到 {subject}（匹配 {count} 个订阅者）",
  "toast.replyReceived": "已收到响应，耗时 {ms} ms",
  "toast.noResponders": "503 No Responders：该 Subject 暂无响应者",
  "toast.requestTimeout": "请求超时",
  "toast.historyCleared": "已清空 NATS 消息历史",
  "toast.clientKicked": "已断开客户端 {name} (#{id})",
  "toast.demoSeeded": "已填充 {count} 条示例 NATS 消息",

  // Stream & preview
  "preview.binary": "<二进制 {size}>",
  "preview.empty": "(空)",
  "payload.emptyHex": "(空载荷 · 0 bytes)",
  "stream.allSubjects": "> (全部 Subject)",
  "stream.subjectBadge": "{subs} 订阅 · {count}",
  "stream.filterBadge": "过滤",
  "stream.channelTitle": "Subject 与通配符",
  "stream.subjectFilterPlaceholder": "Subject 过滤（>、orders.*、telemetry.>）",
  "stream.subjectFilterAria": "NATS Subject 通配符过滤",
  "stream.summaryFiltered": "显示 {shown} / 共 {total} 条",
  "stream.summaryRing": "环形缓冲共 {total} 条",
  "stream.reloadRing": "重新加载历史环形缓冲",
  "stream.emptyNoMessages": "暂无匹配该 Subject 过滤条件的消息。可点击「填充示例数据」或在底部快捷发布（⌘J）。",
  "stream.emptyNoMatch": "没有消息匹配当前搜索条件。",

  // Quick publish dock
  "dock.title": "快捷发布",
  "dock.summaryOne": "{subject} · {count} 个订阅",
  "dock.summaryMany": "{subject} · {count} 个订阅",
  "dock.emptyHint": "在下方输入 NATS Subject 与消息载荷，按 Enter 即可直接发布到服务器。",
  "dock.subjectAria": "快捷发布 Subject",
  "dock.payloadPlaceholder": '{"order_id":"ORD-10501"} 或纯文本载荷',
  "dock.payloadAria": "快捷发布载荷",
  "dock.subCountOne": "{count} 订阅",
  "dock.subCountMany": "{count} 订阅",

  // Subscriptions tab
  "subs.title": "活跃订阅与 Queue Group",
  "subs.filterPlaceholder": "过滤 Subject、Queue Group 或客户端...",
  "subs.summary": "显示 {shown} / 共 {total} 条订阅",
  "subs.refresh": "刷新订阅列表",
  "subs.maxMsgs": "上限 {count}",
  "subs.noQueueGroup": "（无 · 广播模式）",
  "subs.unlimited": "无限制",
  "subs.empty": '暂无活跃订阅。可通过 nats -s nats://{addr} sub ">" 建立订阅以查看实时 Subject 与 Queue Group。',

  // Clients tab
  "clients.title": "已连接的 NATS 客户端",
  "clients.filterPlaceholder": "过滤客户端名称、ID、语言、IP 或 Subject...",
  "clients.summary": "{count} 个在线",
  "clients.refresh": "刷新客户端列表",
  "clients.empty": "暂无已连接的 NATS 客户端。请连接至 nats://{addr}。",
  "clients.noSubsOnConn": "此连接暂无活跃订阅。",

  // Table columns
  "col.subject": "Subject",
  "col.queueGroup": "Queue Group",
  "col.queue": "队列组",
  "col.client": "客户端",
  "col.sid": "SID",
  "col.delivered": "已投递",
  "col.autoUnsub": "自动退订",
  "col.id": "ID",
  "col.name": "名称",
  "col.clientSdk": "客户端 SDK",
  "col.remoteAddr": "远端地址",
  "col.subs": "订阅数",
  "col.inMsgs": "入站消息",
  "col.outMsgs": "出站消息",
  "col.connected": "已连接时长",

  // Quick Start & Runtime
  "metric.connectedClients": "已连接客户端",
  "metric.historyRing": "历史缓冲消息",
  "metric.historyStorage": "历史存储占用",
  "quickstart.actionsTitle": "快速上手与示例数据",
  "quickstart.actionsDesc": "填充订单、库存、遥测及 RPC 示例 Subject，附带 NATS/1.0 Headers 并持久化至 history.jsonl。",
  "quickstart.connectTitle": "连接官方 NATS 客户端",
  "runtime.property": "运行时属性",
  "runtime.natsUrl": "NATS 地址",
  "runtime.authentication": "鉴权方式",
  "runtime.authDisabled": "未启用（开发模式 — 允许匿名或任意 Token/凭据连接）",
  "runtime.protocol": "协议",
  "runtime.engine": "引擎",
  "runtime.serverId": "Server ID",
  "runtime.maxPayload": "最大载荷",
  "runtime.historyRing": "历史环形缓冲",
  "runtime.ringValue": "{count} / {max} 条消息",
  "runtime.persistence": "持久化",
  "runtime.persistEnabled": "已启用 (history.jsonl)",
  "runtime.persistMemory": "仅内存",
  "runtime.traffic": "流量（入站 / 出站）",
  "runtime.trafficValue": "入站 {inMsgs} 条 ({inBytes}) · 出站 {outMsgs} 条 ({outBytes})",
  "runtime.subsSubjects": "订阅数 / Subject 数",
  "runtime.subsSubjectsValue": "{subs} 个活跃订阅 · 已记录 {subjects} 个 Subject",
  "runtime.dataDir": "数据目录",
  "runtime.uptime": "运行时长",

  // Headers editor
  "headers.title": "Headers (NATS/1.0)",
  "headers.add": "添加 Header",
  "headers.empty": "无 Headers（将发送普通 PUB）",
  "headers.keyPlaceholder": "Header 键名",
  "headers.remove": "移除 Header",

  // Drawers
  "drawer.messageTitle": "消息详情",
  "drawer.copySubject": "复制 Subject",
  "drawer.envelope": "消息信封",
  "drawer.headersCount": "Headers ({count})",
  "drawer.headerCol": "Header",
  "drawer.payload": "消息载荷",
  "drawer.subTitle": "订阅详情",
  "drawer.subField": "订阅属性",
  "drawer.clientTitle": "客户端详情",
  "drawer.clientSubtitle": "客户端 #{id} · {sdk}",
  "drawer.clientProperty": "客户端属性",
  "drawer.activeSubsCount": "活跃订阅 ({count})",
  "drawer.publishTitle": "发布消息",
  "drawer.requestTitle": "Request-Reply 测试器",
  "drawer.response": "响应结果",
  "drawer.replyHeader": "响应 Header",

  // Form fields
  "field.subject": "Subject",
  "field.replyToOptional": "Reply-To（可选）",
  "field.payloadLabel": "载荷（JSON 或纯文本）",
  "field.targetSubject": "目标 Subject",
  "field.timeoutMs": "超时时间 (ms)",
  "field.requestPayload": "请求载荷",

  // Request-Reply statuses
  "req.statusOk": "200 OK · {ms}ms",
  "req.statusNoResponders": "503 No Responders · {ms}ms",
  "req.statusTimeout": "超时 · {ms}ms",

  // Confirmation modal
  "modal.clearTitle": "清空消息历史",
  "modal.clearPromptPrefix": "确定要删除 NATS 历史环形缓冲中已持久化的全部 ",
  "modal.clearPromptSuffixOne": " 条消息吗？此操作无法撤销。",
  "modal.clearPromptSuffixMany": " 条消息吗？此操作无法撤销。",
} as const;

type Key = keyof typeof zh;

const en: Record<Key, string> = {
  // Tabs
  "tab.stream": "Live Stream",
  "tab.subscriptions": "Subscriptions",
  "tab.clients": "Clients",

  // Buttons & actions
  "btn.request": "Request",
  "btn.publish": "Publish",
  "btn.publishing": "Publishing...",
  "btn.send": "Send",
  "btn.kick": "Kick",
  "btn.kickClient": "Kick Client",
  "btn.seeding": "Seeding...",
  "btn.requestReply": "Request-Reply",
  "btn.editRepublish": "Edit & Republish",
  "btn.republish": "Republish",
  "btn.republishBinary": "Republish Binary",
  "btn.filterInStream": "Filter in Live Stream",
  "btn.publishToSubject": "Publish to Subject",
  "btn.clearResult": "Clear Result",
  "btn.sendRequest": "Send Request",
  "btn.waitingReply": "Waiting for Reply...",
  "btn.clearing": "Clearing...",
  "btn.clearAll": "Clear All",

  // Toasts
  "toast.subjectRequired": "Subject is required",
  "toast.invalidSubject": "Publish subject cannot contain wildcards (* or >) or whitespace",
  "toast.publishedOne": "Published to {subject} ({count} sub)",
  "toast.publishedMany": "Published to {subject} ({count} subs)",
  "toast.replyReceived": "Reply received in {ms}ms",
  "toast.noResponders": "503 No Responders on subject",
  "toast.requestTimeout": "Request timed out",
  "toast.historyCleared": "Cleared NATS message history",
  "toast.clientKicked": "Kicked client {name} (#{id})",
  "toast.demoSeeded": "Seeded {count} demo NATS messages",

  // Stream & preview
  "preview.binary": "<binary {size}>",
  "preview.empty": "(empty)",
  "payload.emptyHex": "(empty payload · 0 bytes)",
  "stream.allSubjects": "> (All Subjects)",
  "stream.subjectBadge": "{subs} sub · {count}",
  "stream.filterBadge": "filter",
  "stream.channelTitle": "Subjects & Wildcards",
  "stream.subjectFilterPlaceholder": "Subject filter (>, orders.*, telemetry.>)",
  "stream.subjectFilterAria": "NATS subject wildcard filter",
  "stream.summaryFiltered": "{shown} of {total}",
  "stream.summaryRing": "{total} in ring",
  "stream.reloadRing": "Reload history ring",
  "stream.emptyNoMessages":
    'No NATS messages matching this subject filter yet. Click "Seed Demo" or publish below (⌘J).',
  "stream.emptyNoMatch": "No messages match the current search query.",

  // Quick publish dock
  "dock.title": "Quick Publish",
  "dock.summaryOne": "{subject} · {count} sub",
  "dock.summaryMany": "{subject} · {count} subs",
  "dock.emptyHint":
    "Enter a NATS subject and payload below, then press Enter to publish directly to the server.",
  "dock.subjectAria": "Quick publish subject",
  "dock.payloadPlaceholder": '{"order_id":"ORD-10501"} or text payload',
  "dock.payloadAria": "Quick publish payload",
  "dock.subCountOne": "{count} sub",
  "dock.subCountMany": "{count} subs",

  // Subscriptions tab
  "subs.title": "Active Subscriptions & Queue Groups",
  "subs.filterPlaceholder": "Filter subject, queue group, or client...",
  "subs.summary": "{shown} of {total} subscriptions",
  "subs.refresh": "Refresh subscriptions",
  "subs.maxMsgs": "max {count}",
  "subs.noQueueGroup": "(none · broadcast)",
  "subs.unlimited": "unlimited",
  "subs.empty":
    'No active subscriptions. Subscribe via nats -s nats://{addr} sub ">" to see live subjects and queue groups.',

  // Clients tab
  "clients.title": "Connected NATS Clients",
  "clients.filterPlaceholder": "Filter client name, ID, lang, IP, or subject...",
  "clients.summary": "{count} online",
  "clients.refresh": "Refresh clients",
  "clients.empty": "No NATS clients connected yet. Connect to nats://{addr}.",
  "clients.noSubsOnConn": "No active subscriptions on this connection.",

  // Table columns
  "col.subject": "Subject",
  "col.queueGroup": "Queue Group",
  "col.queue": "Queue",
  "col.client": "Client",
  "col.sid": "SID",
  "col.delivered": "Delivered",
  "col.autoUnsub": "Auto-Unsub",
  "col.id": "ID",
  "col.name": "Name",
  "col.clientSdk": "Client SDK",
  "col.remoteAddr": "Remote Addr",
  "col.subs": "Subs",
  "col.inMsgs": "In Msgs",
  "col.outMsgs": "Out Msgs",
  "col.connected": "Connected",

  // Quick Start & Runtime
  "metric.connectedClients": "Connected Clients",
  "metric.historyRing": "History Ring",
  "metric.historyStorage": "History Storage",
  "quickstart.actionsTitle": "Quick Start & Demo Data",
  "quickstart.actionsDesc":
    "Seed sample orders, inventory, telemetry, and RPC subjects with NATS/1.0 headers persisted to history.jsonl.",
  "quickstart.connectTitle": "Connect Official NATS Clients",
  "runtime.property": "Runtime Property",
  "runtime.natsUrl": "NATS URL",
  "runtime.authentication": "Authentication",
  "runtime.authDisabled": "Disabled (dev mode — accepts anonymous or any token/credentials)",
  "runtime.protocol": "Protocol",
  "runtime.engine": "Engine",
  "runtime.serverId": "Server ID",
  "runtime.maxPayload": "Max Payload",
  "runtime.historyRing": "History Ring",
  "runtime.ringValue": "{count} / {max} messages",
  "runtime.persistence": "Persistence",
  "runtime.persistEnabled": "Enabled (history.jsonl)",
  "runtime.persistMemory": "In-memory only",
  "runtime.traffic": "Traffic (In / Out)",
  "runtime.trafficValue": "{inMsgs} msgs ({inBytes}) in · {outMsgs} msgs ({outBytes}) out",
  "runtime.subsSubjects": "Subscriptions / Subjects",
  "runtime.subsSubjectsValue": "{subs} active · {subjects} seen",
  "runtime.dataDir": "Data Directory",
  "runtime.uptime": "Uptime",

  // Headers editor
  "headers.title": "Headers (NATS/1.0)",
  "headers.add": "Add Header",
  "headers.empty": "No headers (sends plain PUB)",
  "headers.keyPlaceholder": "Header-Key",
  "headers.remove": "Remove header",

  // Drawers
  "drawer.messageTitle": "Message",
  "drawer.copySubject": "Copy subject",
  "drawer.envelope": "Envelope",
  "drawer.headersCount": "Headers ({count})",
  "drawer.headerCol": "Header",
  "drawer.payload": "Payload",
  "drawer.subTitle": "Subscription",
  "drawer.subField": "Subscription Field",
  "drawer.clientTitle": "Client",
  "drawer.clientSubtitle": "Client #{id} · {sdk}",
  "drawer.clientProperty": "Client Property",
  "drawer.activeSubsCount": "Active Subscriptions ({count})",
  "drawer.publishTitle": "Publish Message",
  "drawer.requestTitle": "Request-Reply Tester",
  "drawer.response": "Response",
  "drawer.replyHeader": "Reply Header",

  // Form fields
  "field.subject": "Subject",
  "field.replyToOptional": "Reply-To (optional)",
  "field.payloadLabel": "Payload (JSON or plain text)",
  "field.targetSubject": "Target Subject",
  "field.timeoutMs": "Timeout (ms)",
  "field.requestPayload": "Request Payload",

  // Request-Reply statuses
  "req.statusOk": "200 OK · {ms}ms",
  "req.statusNoResponders": "503 No Responders · {ms}ms",
  "req.statusTimeout": "Timeout · {ms}ms",

  // Confirmation modal
  "modal.clearTitle": "Clear Message History",
  "modal.clearPromptPrefix": "Delete all ",
  "modal.clearPromptSuffixOne":
    " persisted message from the NATS history ring? This action cannot be undone.",
  "modal.clearPromptSuffixMany":
    " persisted messages from the NATS history ring? This action cannot be undone.",
};

export const natsMessages: LocaleMessages<Key> = { zh, en };
