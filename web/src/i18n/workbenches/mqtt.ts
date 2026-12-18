import type { LocaleMessages } from "@/i18n";

const zh = {
  // Tabs
  "tab.stream": "实时消息流",
  "tab.retained": "保留消息",
  "tab.clients": "客户端与订阅",

  // Buttons & actions
  "btn.publish": "发布",
  "btn.publishing": "发布中...",
  "btn.publishMessage": "发布消息",
  "btn.send": "发送",
  "btn.seeding": "填充中...",
  "btn.seedTelemetry": "填充示例遥测数据",
  "btn.editRepublish": "编辑并重发",
  "btn.republish": "重新发布",
  "btn.republishBinary": "重发二进制消息",
  "btn.deleteRetained": "删除保留消息",
  "btn.updateRepublish": "更新 / 重新发布",
  "btn.disconnectClient": "断开客户端",
  "btn.purgeSession": "清理会话",

  // Toasts
  "toast.topicRequired": "请输入 Topic",
  "toast.invalidTopic": "发布 Topic 不能包含 MQTT 通配符（+ 或 #）",
  "toast.published": "已发布到 {topic}（QoS {qos}）",
  "toast.publishedRetained": "已发布到 {topic}（QoS {qos} · Retained）",
  "toast.retainedDeleted": "已删除 {topic} 的保留消息",
  "toast.clientDisconnected": "已断开客户端 {clientId}",
  "toast.demoSeeded": "已填充 {count} 条示例 IoT 遥测消息",

  // Preview & payload
  "preview.binary": "<二进制 {size}>",
  "preview.empty": "(空)",
  "payload.emptyHex": "(空载荷 · 0 bytes)",

  // Stream
  "stream.allTopics": "# (全部 Topic)",
  "stream.filterBadge": "过滤",
  "stream.channelTitle": "Topic 与通配符",
  "stream.topicFilterPlaceholder": "Topic 过滤（#、factory/+/temp）",
  "stream.topicFilterAria": "MQTT Topic 通配符过滤",
  "stream.reloadRing": "重新加载环形缓冲",
  "stream.emptyNoMessages": "暂无匹配该 Topic 过滤条件的消息。可点击「填充示例数据」或在底部快捷发布（⌘J）。",
  "stream.emptyNoMatch": "没有消息匹配当前载荷过滤条件。",

  // Quick publish dock
  "dock.title": "快捷发布",
  "dock.emptyHint": "在下方输入 Topic 与消息载荷，按 Enter 即可直接发布到 Broker。",
  "dock.topicPlaceholder": "topic/path",
  "dock.topicAria": "快捷发布 Topic",
  "dock.payloadPlaceholder": '{"temp":24.5} 或纯文本载荷',
  "dock.payloadAria": "快捷发布载荷",
  "dock.qosAria": "快捷发布 QoS",
  "dock.subCountOne": "{count} 订阅",
  "dock.subCountMany": "{count} 订阅",

  // Retained tab
  "retained.title": "保留消息 (Retained)",
  "retained.filterPlaceholder": "过滤保留消息的 Topic 或载荷...",
  "retained.summary": "显示 {shown} / 共 {total} 条保留消息",
  "retained.refresh": "刷新保留消息",
  "retained.empty": "暂无已存储的保留消息。可在发布时勾选「保留消息」或填充示例遥测数据。",

  // Clients tab
  "clients.title": "已连接客户端与持久会话",
  "clients.filterPlaceholder": "过滤 Client ID、IP 或订阅 Topic...",
  "clients.summary": "{online} 个在线 · 共 {total} 个会话",
  "clients.refresh": "刷新客户端列表",
  "clients.statusOnline": "在线",
  "clients.statusPersistent": "持久会话",
  "clients.statusPersistentOffline": "持久会话（离线）",
  "clients.statusConnected": "已连接",
  "clients.statusOfflinePersistent": "离线（持久会话）",
  "clients.offlineQueued": "{count} 条排队",
  "clients.empty": "暂无已连接的 MQTT 客户端。请通过 mqtt://{addr} 或 ws://{addr}/mqtt 连接。",
  "clients.noSubs": "暂无活跃订阅。",

  // Table columns
  "col.topic": "Topic",
  "col.qos": "QoS",
  "col.size": "大小",
  "col.publisher": "发布方",
  "col.payloadPreview": "载荷预览",
  "col.updated": "更新时间",
  "col.clientId": "Client ID",
  "col.status": "状态",
  "col.protocol": "协议",
  "col.remoteAddr": "远端地址",
  "col.keepAlive": "KeepAlive",
  "col.subs": "订阅数",
  "col.connected": "已连接时长",
  "col.topicFilter": "Topic 过滤器",
  "col.maxQos": "最大 QoS",

  // Runtime & Quick Start
  "metric.connectedClients": "已连接客户端",
  "metric.retainedMessages": "保留消息数",
  "metric.retainedStorage": "保留消息存储",
  "quickstart.actionsTitle": "快速上手与示例遥测",
  "quickstart.actionsDesc": "填充工厂、车队与边缘网关 Topic 的模拟 IoT 传感器保留消息与实时遥测流。",
  "quickstart.connectTitle": "连接客户端（TCP 与 WebSocket）",
  "runtime.property": "运行时属性",

  // Drawers
  "drawer.messageTitle": "消息详情",
  "drawer.retainedTag": "Retained",
  "drawer.copyTopic": "复制 Topic",
  "drawer.envelope": "消息信封",
  "drawer.payload": "消息载荷",
  "drawer.retainedTitle": "保留消息详情",
  "drawer.metadata": "元数据",
  "drawer.clientTitle": "客户端会话",
  "drawer.sessionProperty": "会话属性",
  "drawer.subsCount": "订阅列表 ({count})",
  "drawer.publishTitle": "发布消息",

  // Form fields
  "field.topic": "Topic",
  "field.qosLevel": "QoS 等级",
  "field.retainShort": "保留",
  "field.retainMessage": "设为保留消息 (Retain)",
  "field.payloadLabel": "载荷（JSON 或纯文本）",
} as const;

type Key = keyof typeof zh;

const en: Record<Key, string> = {
  // Tabs
  "tab.stream": "Live Stream",
  "tab.retained": "Retained",
  "tab.clients": "Clients & Subs",

  // Buttons & actions
  "btn.publish": "Publish",
  "btn.publishing": "Publishing...",
  "btn.publishMessage": "Publish Message",
  "btn.send": "Send",
  "btn.seeding": "Seeding...",
  "btn.seedTelemetry": "Seed Demo Telemetry",
  "btn.editRepublish": "Edit & Republish",
  "btn.republish": "Republish",
  "btn.republishBinary": "Republish Binary",
  "btn.deleteRetained": "Delete Retained",
  "btn.updateRepublish": "Update / Republish",
  "btn.disconnectClient": "Disconnect Client",
  "btn.purgeSession": "Purge Session",

  // Toasts
  "toast.topicRequired": "Topic is required",
  "toast.invalidTopic": "Publish topic cannot contain MQTT wildcards (+ or #)",
  "toast.published": "Published to {topic} (QoS {qos})",
  "toast.publishedRetained": "Published to {topic} (QoS {qos} · retained)",
  "toast.retainedDeleted": "Deleted retained message on {topic}",
  "toast.clientDisconnected": "Disconnected {clientId}",
  "toast.demoSeeded": "Seeded {count} demo IoT telemetry messages",

  // Preview & payload
  "preview.binary": "<binary {size}>",
  "preview.empty": "(empty)",
  "payload.emptyHex": "(empty payload · 0 bytes)",

  // Stream
  "stream.allTopics": "# (All Topics)",
  "stream.filterBadge": "filter",
  "stream.channelTitle": "Topics & Wildcards",
  "stream.topicFilterPlaceholder": "Topic filter (#, factory/+/temp)",
  "stream.topicFilterAria": "MQTT topic wildcard filter",
  "stream.reloadRing": "Reload ring buffer",
  "stream.emptyNoMessages":
    'No messages matching this topic filter yet. Click "Seed Demo" or publish a message below (⌘J).',
  "stream.emptyNoMatch": "No messages match the current payload filter.",

  // Quick publish dock
  "dock.title": "Quick Publish",
  "dock.emptyHint":
    "Enter a topic and payload below, then press Enter to publish directly to the broker.",
  "dock.topicPlaceholder": "topic/path",
  "dock.topicAria": "Quick publish topic",
  "dock.payloadPlaceholder": '{"temp":24.5} or text payload',
  "dock.payloadAria": "Quick publish payload",
  "dock.qosAria": "Quick publish QoS",
  "dock.subCountOne": "{count} sub",
  "dock.subCountMany": "{count} subs",

  // Retained tab
  "retained.title": "Retained Messages",
  "retained.filterPlaceholder": "Filter retained topic or payload...",
  "retained.summary": "{shown} of {total} retained",
  "retained.refresh": "Refresh retained messages",
  "retained.empty":
    'No retained messages stored. Publish with "Retain" enabled or seed demo telemetry.',

  // Clients tab
  "clients.title": "Connected Clients & Persistent Sessions",
  "clients.filterPlaceholder": "Filter client ID, IP, or subscription...",
  "clients.summary": "{online} online · {total} total sessions",
  "clients.refresh": "Refresh clients",
  "clients.statusOnline": "online",
  "clients.statusPersistent": "persistent",
  "clients.statusPersistentOffline": "persistent offline",
  "clients.statusConnected": "connected",
  "clients.statusOfflinePersistent": "offline (persistent)",
  "clients.offlineQueued": "{count} queued",
  "clients.empty":
    "No MQTT clients connected yet. Connect via mqtt://{addr} or ws://{addr}/mqtt.",
  "clients.noSubs": "No active subscriptions.",

  // Table columns
  "col.topic": "Topic",
  "col.qos": "QoS",
  "col.size": "Size",
  "col.publisher": "Publisher",
  "col.payloadPreview": "Payload Preview",
  "col.updated": "Updated",
  "col.clientId": "Client ID",
  "col.status": "Status",
  "col.protocol": "Protocol",
  "col.remoteAddr": "Remote Addr",
  "col.keepAlive": "KeepAlive",
  "col.subs": "Subs",
  "col.connected": "Connected",
  "col.topicFilter": "Topic Filter",
  "col.maxQos": "Max QoS",

  // Runtime & Quick Start
  "metric.connectedClients": "Connected Clients",
  "metric.retainedMessages": "Retained Messages",
  "metric.retainedStorage": "Retained Storage",
  "quickstart.actionsTitle": "Quick Start & Telemetry Seed",
  "quickstart.actionsDesc":
    "Seed realistic IoT sensor retained + live stream messages across factory, fleet, and edge gateway topics.",
  "quickstart.connectTitle": "Connect Clients (TCP & WebSocket)",
  "runtime.property": "Runtime Property",

  // Drawers
  "drawer.messageTitle": "Message",
  "drawer.retainedTag": "Retained",
  "drawer.copyTopic": "Copy topic",
  "drawer.envelope": "Envelope",
  "drawer.payload": "Payload",
  "drawer.retainedTitle": "Retained Message",
  "drawer.metadata": "Metadata",
  "drawer.clientTitle": "Client Session",
  "drawer.sessionProperty": "Session Property",
  "drawer.subsCount": "Subscriptions ({count})",
  "drawer.publishTitle": "Publish Message",

  // Form fields
  "field.topic": "Topic",
  "field.qosLevel": "QoS Level",
  "field.retainShort": "Retain",
  "field.retainMessage": "Retain message",
  "field.payloadLabel": "Payload (JSON or plain text)",
};

export const mqttMessages: LocaleMessages<Key> = { zh, en };
