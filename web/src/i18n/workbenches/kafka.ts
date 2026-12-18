import type { LocaleMessages } from "@/i18n";

const zh = {
  // Tabs
  "tab.stream": "Topic 与消息流",
  "tab.groups": "Consumer Group",

  // Toasts
  "toast.demoSeeded": "已填充示例 Kafka Topic 与 Consumer Group",
  "toast.topicCreated": "已创建 Topic {name}",
  "toast.topicDeleted": "已删除 Topic {name}",
  "toast.produced": "已写入 {topic}[P{partition}] @ Offset {offset}",
  "toast.selectTopicFirst": "请先选择或输入一个 Topic",
  "toast.quickSent": "已发送至 {topic}[P{partition}] #{offset}",
  "toast.offsetReset": "已重置 {groupId}（{topic}）的 Offset",

  // Buttons & actions
  "btn.newTopic": "新建 Topic",
  "btn.produce": "生产消息",
  "btn.send": "发送",
  "btn.sending": "发送中...",
  "btn.seeding": "填充中...",
  "btn.seedDemoTopics": "填充示例 Topic",
  "btn.seedDemoTopic": "填充示例 Topic",
  "btn.creating": "创建中...",
  "btn.createTopic": "创建 Topic",
  "btn.produceMessage": "发送消息",
  "btn.copyPayload": "复制载荷",
  "btn.resetting": "重置中...",
  "btn.applyReset": "应用 Offset 重置",
  "btn.addHeader": "添加 Header",

  // Aria & tooltips
  "aria.partitionFilter": "按 Partition 过滤",
  "aria.quickProduceTopic": "快速生产目标 Topic",
  "aria.seekMode": "偏移量定位模式",
  "aria.startOffset": "起始 Offset",
  "aria.removeHeader": "移除 Header",
  "action.refreshStream": "刷新消息流",
  "action.deleteTopicTitle": "删除 Topic {topic}",
  "action.refreshGroups": "刷新 Consumer Group",

  // Context & dock
  "filter.allPartitions": "全部 Partition ({count})",
  "dock.title": "快速生产",
  "dock.noTopics": "暂无 Topic",
  "dock.keyPlaceholder": "Key（可选）",
  "dock.valuePlaceholder": '{"event":"hello"} — 按 Enter 发送',
  "dock.emptyHint": "在下方快速向任意 Topic 发送消息（按 Enter 发送）。",

  // Stream tab
  "empty.noTopicsTitle": "暂无 Kafka Topic",
  "empty.noTopicsDesc":
    "可新建 Topic、填充示例事件流，或将任意 Kafka 客户端指向此 Broker（默认开启自动创建 Topic）。",
  "stream.channelTitle": "Topic 列表",
  "stream.noKey": "(无 Key)",
  "stream.emptyInTopic": "{topic} 暂无消息。点击「生产消息」或使用底部快速生产（⌘J）。",
  "stream.selectTopicHint": "从左侧选择一个 Topic 查看消息流。",
  "seek.latest": "尾部追踪（Latest）",
  "seek.earliest": "从最早开始（Earliest）",
  "seek.offset": "指定 Offset",

  // Consumer Groups tab
  "groups.title": "Consumer Group",
  "groups.filterPlaceholder": "过滤 Consumer Group 或 Topic...",
  "groups.summary": "{count} 个消费组",
  "groups.empty":
    "暂无已注册的 Consumer Group。可连接消费者，或在「快速上手」中填充示例 Topic。",
  "col.groupId": "Group ID",
  "col.state": "状态",
  "col.members": "成员数",
  "col.topics": "Topic",
  "col.trackedPartitions": "已追踪 Partition",
  "col.totalLag": "总积压 (Lag)",

  // Runtime / Quick Start tab
  "metric.topics": "Topic 数",
  "metric.messages": "消息总数",
  "metric.logStorage": "日志存储",
  "maint.title": "快速上手示例数据",
  "maint.desc":
    "创建示例 Topic（orders.events、payments.ledger、telemetry.metrics），附带 JSON 事件、Header 与示例 Consumer Group Offset。",
  "quickstart.title": "客户端快速上手",
  "quickstart.descPrefix": "使用标准 Kafka 客户端直连 ",
  "quickstart.descSuffix": "。",
  "runtime.property": "Broker 运行时属性",

  // Message inspector drawer
  "drawer.messageTitle": "消息详情",
  "drawer.metadataHeader": "元数据",
  "drawer.nullValue": "(空)",
  "drawer.headerCol": "Header",
  "drawer.payloadLabel": "消息载荷 (Payload)",

  // Consumer group drawer
  "drawer.groupTitle": "Consumer Group",
  "drawer.groupSubtitle": "状态：{state} · 代际 Gen {gen} · 积压 Lag {lag}",
  "drawer.committedOffsets": "已提交 Offset 与积压 (Lag)",
  "col.topic": "Topic",
  "col.part": "Partition",
  "col.committed": "已提交",
  "col.end": "末端 (LEO)",
  "col.lag": "积压 (Lag)",
  "drawer.noOffsets": "该消费组暂无已提交的 Offset 记录。",
  "drawer.activeMembers": "活跃成员（{count}）",
  "col.memberId": "成员 ID",
  "col.client": "客户端",
  "col.host": "主机",
  "reset.title": "重置 Offset",
  "reset.allPartitions": "全部 Partition",
  "reset.targetPosition": "目标位点",
  "reset.earliest": "最早位点（Base Offset）",
  "reset.latest": "最新位点（Log End）",
  "reset.explicit": "指定 Offset",

  // Forms & drawers
  "field.topic": "Topic",
  "field.topicName": "Topic 名称",
  "field.partition": "Partition",
  "field.partitions": "Partition 数量",
  "field.offset": "Offset",
  "field.autoPartition": "自动分配 (-1)",
  "field.keyOptional": "Key（可选）",
  "field.payloadLabel": "消息载荷（JSON 或文本）",
  "field.headers": "Headers",
  "placeholder.headerKey": "header-key",
  "placeholder.headerValue": "值",
  "drawer.produceTitle": "生产消息",

  // Delete modal
  "modal.deleteTopicTitle": "删除 Topic",
  "modal.deleteTopicPrefix": "确定永久删除 Topic ",
  "modal.deleteTopicSuffix": " 及其所有 Partition 日志段吗？此操作不可撤销。",
} as const;

type Key = keyof typeof zh;

const en: Record<Key, string> = {
  // Tabs
  "tab.stream": "Topics & Stream",
  "tab.groups": "Consumer Groups",

  // Toasts
  "toast.demoSeeded": "Seeded demo Kafka topics & consumer groups",
  "toast.topicCreated": "Created topic {name}",
  "toast.topicDeleted": "Deleted topic {name}",
  "toast.produced": "Produced to {topic}[P{partition}] @ offset {offset}",
  "toast.selectTopicFirst": "Select or enter a topic first",
  "toast.quickSent": "Sent to {topic}[P{partition}] #{offset}",
  "toast.offsetReset": "Reset offsets for {groupId} ({topic})",

  // Buttons & actions
  "btn.newTopic": "New Topic",
  "btn.produce": "Produce",
  "btn.send": "Send",
  "btn.sending": "Sending...",
  "btn.seeding": "Seeding...",
  "btn.seedDemoTopics": "Seed Demo Topics",
  "btn.seedDemoTopic": "Seed Demo Topic",
  "btn.creating": "Creating...",
  "btn.createTopic": "Create Topic",
  "btn.produceMessage": "Produce Message",
  "btn.copyPayload": "Copy Payload",
  "btn.resetting": "Resetting...",
  "btn.applyReset": "Apply Offset Reset",
  "btn.addHeader": "Add Header",

  // Aria & tooltips
  "aria.partitionFilter": "Partition filter",
  "aria.quickProduceTopic": "Quick produce topic",
  "aria.seekMode": "Seek mode",
  "aria.startOffset": "Start offset",
  "aria.removeHeader": "Remove header",
  "action.refreshStream": "Refresh stream",
  "action.deleteTopicTitle": "Delete topic {topic}",
  "action.refreshGroups": "Refresh consumer groups",

  // Context & dock
  "filter.allPartitions": "All Partitions ({count})",
  "dock.title": "Quick Produce",
  "dock.noTopics": "No topics",
  "dock.keyPlaceholder": "key (optional)",
  "dock.valuePlaceholder": '{"event":"hello"} — press Enter to produce',
  "dock.emptyHint": "Send quick messages to any topic below (Enter to produce).",

  // Stream tab
  "empty.noTopicsTitle": "No Kafka topics yet",
  "empty.noTopicsDesc":
    "Create a topic, seed realistic demo event streams, or point any Kafka client at this broker (auto-create is enabled by default).",
  "stream.channelTitle": "Topics",
  "stream.noKey": "(no key)",
  "stream.emptyInTopic": "No messages in {topic}. Click Produce or use Quick Produce (⌘J).",
  "stream.selectTopicHint": "Select a topic on the left to inspect its stream.",
  "seek.latest": "Tail (Latest)",
  "seek.earliest": "From Earliest",
  "seek.offset": "From Offset",

  // Consumer Groups tab
  "groups.title": "Consumer Groups",
  "groups.filterPlaceholder": "Filter groups or topics...",
  "groups.summary": "{count} groups",
  "groups.empty":
    "No consumer groups registered yet. Connect a consumer or click Seed Demo Topics in Quick Start.",
  "col.groupId": "Group ID",
  "col.state": "State",
  "col.members": "Members",
  "col.topics": "Topics",
  "col.trackedPartitions": "Tracked Partitions",
  "col.totalLag": "Total Lag",

  // Runtime / Quick Start tab
  "metric.topics": "Topics",
  "metric.messages": "Messages",
  "metric.logStorage": "Log Storage",
  "maint.title": "Quick Start Data",
  "maint.desc":
    "Create sample topics (orders.events, payments.ledger, telemetry.metrics) with JSON events, headers, and demo consumer group offsets.",
  "quickstart.title": "Client Snippets",
  "quickstart.descPrefix": "Connect standard Kafka clients directly to ",
  "quickstart.descSuffix": ".",
  "runtime.property": "Broker Runtime Property",

  // Message inspector drawer
  "drawer.messageTitle": "Message",
  "drawer.metadataHeader": "Metadata",
  "drawer.nullValue": "(null)",
  "drawer.headerCol": "Header",
  "drawer.payloadLabel": "Payload",

  // Consumer group drawer
  "drawer.groupTitle": "Consumer Group",
  "drawer.groupSubtitle": "State: {state} · Gen {gen} · Lag {lag}",
  "drawer.committedOffsets": "Committed Offsets & Lag",
  "col.topic": "Topic",
  "col.part": "Part",
  "col.committed": "Committed",
  "col.end": "End",
  "col.lag": "Lag",
  "drawer.noOffsets": "No committed offsets recorded for this group.",
  "drawer.activeMembers": "Active Members ({count})",
  "col.memberId": "Member ID",
  "col.client": "Client",
  "col.host": "Host",
  "reset.title": "Reset Offsets",
  "reset.allPartitions": "All Partitions",
  "reset.targetPosition": "Target Position",
  "reset.earliest": "Earliest (base offset)",
  "reset.latest": "Latest (log end)",
  "reset.explicit": "Explicit Offset",

  // Forms & drawers
  "field.topic": "Topic",
  "field.topicName": "Topic Name",
  "field.partition": "Partition",
  "field.partitions": "Partitions",
  "field.offset": "Offset",
  "field.autoPartition": "Auto (-1)",
  "field.keyOptional": "Key (optional)",
  "field.payloadLabel": "Payload (JSON or text)",
  "field.headers": "Headers",
  "placeholder.headerKey": "header-key",
  "placeholder.headerValue": "value",
  "drawer.produceTitle": "Produce Message",

  // Delete modal
  "modal.deleteTopicTitle": "Delete Topic",
  "modal.deleteTopicPrefix": "Permanently delete topic ",
  "modal.deleteTopicSuffix": " and all of its partition log segments? This cannot be undone.",
};

export const kafkaMessages: LocaleMessages<Key> = { zh, en };
