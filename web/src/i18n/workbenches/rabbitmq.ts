import type { LocaleMessages } from "@/i18n";

const zh = {
  // Display helpers
  "display.defaultExchange": "(AMQP 默认)",
  "display.empty": "(空)",
  "display.unrouted": "(未路由)",
  "display.anon": "(匿名)",

  // Tabs
  "tab.queues": "Queue 列表",
  "tab.exchanges": "Exchange 列表",
  "tab.publish": "发布与动态",

  // Toasts
  "toast.demoSeeded": "已填充示例 RabbitMQ Exchange、Queue、Binding 与消息",
  "toast.queueDeclared": "已声明 Queue {name}",
  "toast.exchangeDeclared": "已声明 {type} 类型 Exchange {name}",
  "toast.selectExchangeAndQueue": "请同时选择 Exchange 和 Queue",
  "toast.bound": "已绑定 {queue} <- {exchange}（{rk}）",
  "toast.unbound": "已解除 {queue} 与 {exchange} 的绑定",
  "toast.purged": "已从 {queue} 清空 {count} 条消息",
  "toast.queueDeleted": "已删除 Queue {name}",
  "toast.exchangeDeleted": "已删除 Exchange {name}",
  "toast.publishedRouted": "已发布至 {exchange} -> 路由到 {count} 个 Queue",
  "toast.publishedUnrouted": "已发布至 {exchange}（未路由：0 个 Queue 匹配）",
  "toast.quickPublished": "已发布至 {exchange}（{rk}）-> {count} 个 Queue",

  // Buttons & actions
  "action.seedDemoTitle": "填充示例 Exchange、Queue、Binding 与消息",
  "btn.seeding": "填充中...",
  "btn.newExchange": "新建 Exchange",
  "btn.newQueue": "新建 Queue",
  "btn.addBinding": "添加 Binding",
  "btn.publish": "发布",
  "btn.publishing": "发布中...",
  "btn.publishMessage": "发布消息",
  "btn.addHeaderShort": "Header",
  "btn.peek": "查看消息",
  "btn.purge": "清空",
  "btn.bind": "绑定",
  "btn.binding": "绑定中...",
  "btn.bindQueue": "绑定 Queue",
  "btn.copyPayload": "复制载荷",
  "btn.declaring": "声明中...",
  "btn.declareQueue": "声明 Queue",
  "btn.declareExchange": "声明 Exchange",
  "btn.addHeaderPredicate": "添加 Header 条件",

  // Aria & tooltips
  "aria.quickPublishExchange": "快速发布目标 Exchange",
  "aria.removeHeader": "移除 Header",
  "aria.removeHeaderPredicate": "移除 Header 匹配条件",
  "action.refreshQueues": "刷新 Queue 列表",
  "action.refreshExchanges": "刷新 Exchange 列表",
  "action.refreshActivity": "刷新动态",
  "action.unbind": "解除绑定",

  // Dock
  "dock.title": "快速发布",
  "dock.routingKeyPlaceholder": "routing.key",
  "dock.payloadPlaceholder": '{"event":"hello"} — 按 Enter 发布',
  "dock.emptyHint": "在下方快速发布 AMQP 消息（按 Enter 发送）。",

  // Queues tab
  "empty.noQueuesTitle": "暂未声明 AMQP Queue",
  "empty.noQueuesDesc":
    "可创建持久化 Queue、填充带 DLX 死信拓扑的示例数据，或连接任意 AMQP 0-9-1 客户端。",
  "queues.title": "Queue 列表",
  "queues.filterPlaceholder": "过滤 Queue 或 DLX...",
  "queues.summary": "{queues} 个 Queue · {ready} 就绪 · {unacked} 未确认",
  "queues.emptyFilter": "没有符合当前过滤条件的 Queue。",
  "col.queueName": "Queue 名称",
  "col.features": "特性",
  "col.ready": "就绪 (Ready)",
  "col.unacked": "未确认 (Unacked)",
  "col.consumers": "消费者",
  "col.total": "总计",

  // Exchanges tab
  "exchanges.title": "Exchange 列表",
  "exchanges.filterPlaceholder": "过滤 Exchange 或类型...",
  "exchanges.summary": "{exchanges} 个 Exchange · {bindings} 个 Binding",
  "exchanges.emptyFilter": "没有符合当前过滤条件的 Exchange。",
  "col.exchange": "Exchange",
  "col.type": "类型",
  "col.bindings": "Binding 数",
  "badge.builtIn": "内置",
  "badge.implicit": "隐式",

  // Publish & Activity tab
  "field.exchange": "Exchange",
  "field.routingKey": "Routing Key",
  "placeholder.pubRoutingKey": "order.created.us（默认 Exchange 填 Queue 名）",
  "field.deliveryMode": "投递模式",
  "deliveryMode.persistent": "持久化 (2)",
  "deliveryMode.transient": "非持久化 (1)",
  "field.contentType": "Content-Type",
  "field.ttlMs": "TTL (ms)",
  "placeholder.optional": "可选",
  "field.payload": "消息载荷 (Payload)",
  "field.headers": "Headers",
  "placeholder.key": "键",
  "placeholder.value": "值",
  "publish.statusLine": "将发布至 {exchange} · routing_key={rk}",
  "activity.all": "全部动态",
  "activity.channelTitle": "Exchange",
  "activity.empty": "暂无 Broker 活动记录。可在上方发布一条消息，或点击「填充示例数据」。",

  // Quick Start tab
  "metric.exchangesBindings": "Exchange / Binding",
  "metric.queues": "Queue 数",
  "metric.readyUnacked": "就绪 / 未确认",
  "metric.connectionsConsumers": "连接 / 消费者",
  "maint.title": "快速上手示例拓扑",
  "maint.desc":
    "填充 Topic / Fanout / DLX Exchange（orders.topic、notifications.fanout、dlx.dead-letters）、绑定 Queue 及示例 JSON 消息。",
  "quickstart.title": "客户端快速上手",
  "quickstart.descPrefix": "使用标准 AMQP 0-9-1 客户端直连 ",
  "quickstart.descSuffix": "。",
  "conns.title": "活跃 AMQP 连接（{count}）",
  "col.id": "ID",
  "col.remote": "远端地址",
  "col.user": "用户",
  "col.client": "客户端",
  "col.channels": "Channel 数",
  "conns.empty": "当前没有活跃的 AMQP 客户端连接。",
  "runtime.property": "Broker 运行时属性",

  // Queue detail drawer
  "drawer.queueTitle": "Queue 详情",
  "drawer.queueSubtitle": "就绪 {ready} · 未确认 {unacked} · 消费者 {consumers}",
  "drawer.queueProperty": "Queue 属性",
  "drawer.bindingsCount": "Binding 列表（{count}）",
  "drawer.noQueueBindings":
    "暂无显式 Binding（仍可通过默认 Exchange 按 Queue 名称直接路由）。",
  "drawer.peekTitle": "查看消息（{count}）— 无损只读",
  "drawer.loading": "加载中...",
  "drawer.noReadyMessages": "该 Queue 暂无可查看的就绪消息。",
  "badge.redelivered": "重新投递",
  "drawer.headerCol": "Header",

  // Exchange detail drawer
  "drawer.exchangeTitle": "Exchange 详情",
  "drawer.exchangeSubtitle": "类型：{type} · Binding 数：{count}",
  "drawer.exchangeProperty": "Exchange 属性",
  "col.queue": "Queue",
  "col.routingKey": "Routing Key",
  "col.arguments": "参数",
  "drawer.defaultExchangeEmpty":
    "默认 Direct Exchange 会隐式将每条消息按 Routing Key 路由至同名 Queue。",
  "drawer.noExchangeBindings": "暂无 Queue 绑定到此 Exchange。",

  // Activity event drawer
  "drawer.eventTitle": "Broker 事件",
  "drawer.eventField": "事件字段",
  "drawer.payloadLabel": "消息载荷 (Payload)",

  // Create Queue / Exchange / Binding drawers
  "field.queueNameAuto": "Queue 名称（留空则自动生成）",
  "field.durable": "持久化 (Durable)",
  "field.autoDelete": "自动删除 (Auto-Delete)",
  "field.dlxOptional": "x-dead-letter-exchange（可选）",
  "field.dlxRkOptional": "x-dead-letter-routing-key（可选）",
  "field.ttlOptional": "x-message-ttl 毫秒（可选）",
  "field.exchangeName": "Exchange 名称",
  "field.type": "类型",
  "drawer.addBindingSubtitle": "将消息从 Exchange 路由至指定 Queue",
  "field.destQueue": "目标 Queue",
  "field.noQueuesDeclared": "暂无已声明的 Queue",
  "field.routingKeyPattern": "Routing Key 模式",
  "placeholder.routingKeyPattern": "order.created.* 或 order.#",
  "field.headersMatching": "Headers 匹配规则",
  "placeholder.headerKey": "header-key",

  // Delete modals
  "modal.deleteQueueTitle": "删除 Queue",
  "modal.deleteQueuePrefix": "确定永久删除 Queue ",
  "modal.deleteQueueSuffix": "、其所有 Binding 及队列中全部消息吗？",
  "modal.deleteExchangeTitle": "删除 Exchange",
  "modal.deleteExchangePrefix": "确定永久删除 Exchange ",
  "modal.deleteExchangeSuffix": " 及其所有 Binding 吗？",
} as const;

type Key = keyof typeof zh;

const en: Record<Key, string> = {
  // Display helpers
  "display.defaultExchange": "(AMQP default)",
  "display.empty": "(empty)",
  "display.unrouted": "(unrouted)",
  "display.anon": "(anon)",

  // Tabs
  "tab.queues": "Queues",
  "tab.exchanges": "Exchanges",
  "tab.publish": "Publish",

  // Toasts
  "toast.demoSeeded": "Seeded demo RabbitMQ exchanges, queues, bindings & messages",
  "toast.queueDeclared": "Declared queue {name}",
  "toast.exchangeDeclared": "Declared {type} exchange {name}",
  "toast.selectExchangeAndQueue": "Select both exchange and queue",
  "toast.bound": "Bound {queue} <- {exchange} ({rk})",
  "toast.unbound": "Unbound {queue} from {exchange}",
  "toast.purged": "Purged {count} message(s) from {queue}",
  "toast.queueDeleted": "Deleted queue {name}",
  "toast.exchangeDeleted": "Deleted exchange {name}",
  "toast.publishedRouted": "Published to {exchange} -> {count} queue(s)",
  "toast.publishedUnrouted": "Published to {exchange} (unrouted: 0 queues matched)",
  "toast.quickPublished": "Published to {exchange} ({rk}) -> {count} queue(s)",

  // Buttons & actions
  "action.seedDemoTitle": "Seed demo exchanges, queues, bindings, and messages",
  "btn.seeding": "Seeding...",
  "btn.newExchange": "New Exchange",
  "btn.newQueue": "New Queue",
  "btn.addBinding": "Add Binding",
  "btn.publish": "Publish",
  "btn.publishing": "Publishing...",
  "btn.publishMessage": "Publish Message",
  "btn.addHeaderShort": "Header",
  "btn.peek": "Peek",
  "btn.purge": "Purge",
  "btn.bind": "Bind",
  "btn.binding": "Binding...",
  "btn.bindQueue": "Bind Queue",
  "btn.copyPayload": "Copy Payload",
  "btn.declaring": "Declaring...",
  "btn.declareQueue": "Declare Queue",
  "btn.declareExchange": "Declare Exchange",
  "btn.addHeaderPredicate": "Add Header Predicate",

  // Aria & tooltips
  "aria.quickPublishExchange": "Quick publish exchange",
  "aria.removeHeader": "Remove header",
  "aria.removeHeaderPredicate": "Remove header predicate",
  "action.refreshQueues": "Refresh queues",
  "action.refreshExchanges": "Refresh exchanges",
  "action.refreshActivity": "Refresh activity",
  "action.unbind": "Unbind",

  // Dock
  "dock.title": "Quick Publish",
  "dock.routingKeyPlaceholder": "routing.key",
  "dock.payloadPlaceholder": '{"event":"hello"} — press Enter to publish',
  "dock.emptyHint": "Publish quick AMQP messages below (Enter to send).",

  // Queues tab
  "empty.noQueuesTitle": "No AMQP queues declared yet",
  "empty.noQueuesDesc":
    "Create a durable queue, seed demo exchanges & queues with a dead-letter topology, or connect any AMQP 0-9-1 client.",
  "queues.title": "Queues",
  "queues.filterPlaceholder": "Filter queues or DLX...",
  "queues.summary": "{queues} queues · {ready} ready · {unacked} unacked",
  "queues.emptyFilter": "No queues match the current filter.",
  "col.queueName": "Queue Name",
  "col.features": "Features",
  "col.ready": "Ready",
  "col.unacked": "Unacked",
  "col.consumers": "Consumers",
  "col.total": "Total",

  // Exchanges tab
  "exchanges.title": "Exchanges",
  "exchanges.filterPlaceholder": "Filter exchanges or type...",
  "exchanges.summary": "{exchanges} exchanges · {bindings} bindings",
  "exchanges.emptyFilter": "No exchanges match the current filter.",
  "col.exchange": "Exchange",
  "col.type": "Type",
  "col.bindings": "Bindings",
  "badge.builtIn": "built-in",
  "badge.implicit": "implicit",

  // Publish & Activity tab
  "field.exchange": "Exchange",
  "field.routingKey": "Routing Key",
  "placeholder.pubRoutingKey": "order.created.us (or queue name for default)",
  "field.deliveryMode": "Delivery Mode",
  "deliveryMode.persistent": "Persistent (2)",
  "deliveryMode.transient": "Transient (1)",
  "field.contentType": "Content-Type",
  "field.ttlMs": "TTL (ms)",
  "placeholder.optional": "optional",
  "field.payload": "Payload",
  "field.headers": "Headers",
  "placeholder.key": "key",
  "placeholder.value": "value",
  "publish.statusLine": "Publishing to {exchange} · routing_key={rk}",
  "activity.all": "All Activity",
  "activity.channelTitle": "Exchanges",
  "activity.empty": "No broker activity recorded yet. Publish a message above or click Seed Demo.",

  // Quick Start tab
  "metric.exchangesBindings": "Exchanges / Bindings",
  "metric.queues": "Queues",
  "metric.readyUnacked": "Ready / Unacked",
  "metric.connectionsConsumers": "Connections / Consumers",
  "maint.title": "Quick Start Demo Topology",
  "maint.desc":
    "Seed topic/fanout/DLX exchanges (orders.topic, notifications.fanout, dlx.dead-letters), bound queues, and sample JSON messages.",
  "quickstart.title": "Client Snippets",
  "quickstart.descPrefix": "Connect standard AMQP 0-9-1 drivers directly to ",
  "quickstart.descSuffix": ".",
  "conns.title": "Active AMQP Connections ({count})",
  "col.id": "ID",
  "col.remote": "Remote",
  "col.user": "User",
  "col.client": "Client",
  "col.channels": "Channels",
  "conns.empty": "No active AMQP client connections.",
  "runtime.property": "Broker Runtime Property",

  // Queue detail drawer
  "drawer.queueTitle": "Queue",
  "drawer.queueSubtitle": "Ready {ready} · Unacked {unacked} · Consumers {consumers}",
  "drawer.queueProperty": "Queue Property",
  "drawer.bindingsCount": "Bindings ({count})",
  "drawer.noQueueBindings":
    "No explicit bindings (still routable via default exchange using queue name).",
  "drawer.peekTitle": "Peek Messages ({count}) — non-destructive",
  "drawer.loading": "Loading...",
  "drawer.noReadyMessages": "Queue has no ready messages to peek.",
  "badge.redelivered": "redelivered",
  "drawer.headerCol": "Header",

  // Exchange detail drawer
  "drawer.exchangeTitle": "Exchange",
  "drawer.exchangeSubtitle": "Type: {type} · Bindings: {count}",
  "drawer.exchangeProperty": "Exchange Property",
  "col.queue": "Queue",
  "col.routingKey": "Routing Key",
  "col.arguments": "Arguments",
  "drawer.defaultExchangeEmpty":
    "The default direct exchange implicitly routes every routing key to the queue with the same name.",
  "drawer.noExchangeBindings": "No queues bound to this exchange yet.",

  // Activity event drawer
  "drawer.eventTitle": "Broker Event",
  "drawer.eventField": "Event Field",
  "drawer.payloadLabel": "Payload",

  // Create Queue / Exchange / Binding drawers
  "field.queueNameAuto": "Queue Name (blank to auto-generate)",
  "field.durable": "Durable",
  "field.autoDelete": "Auto-Delete",
  "field.dlxOptional": "x-dead-letter-exchange (optional)",
  "field.dlxRkOptional": "x-dead-letter-routing-key (optional)",
  "field.ttlOptional": "x-message-ttl ms (optional)",
  "field.exchangeName": "Exchange Name",
  "field.type": "Type",
  "drawer.addBindingSubtitle": "Route messages from an exchange to a queue",
  "field.destQueue": "Destination Queue",
  "field.noQueuesDeclared": "No queues declared",
  "field.routingKeyPattern": "Routing Key Pattern",
  "placeholder.routingKeyPattern": "order.created.* or order.#",
  "field.headersMatching": "Headers Matching",
  "placeholder.headerKey": "header-key",

  // Delete modals
  "modal.deleteQueueTitle": "Delete Queue",
  "modal.deleteQueuePrefix": "Permanently delete queue ",
  "modal.deleteQueueSuffix": ", its bindings, and all queued messages?",
  "modal.deleteExchangeTitle": "Delete Exchange",
  "modal.deleteExchangePrefix": "Permanently delete exchange ",
  "modal.deleteExchangeSuffix": " and all of its bindings?",
};

export const rabbitmqMessages: LocaleMessages<Key> = { zh, en };
