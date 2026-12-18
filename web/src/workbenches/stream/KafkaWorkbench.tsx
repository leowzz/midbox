import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Copy,
  Plus,
  RefreshCw,
  RotateCcw,
  Send,
  Sparkles,
  Trash2,
  Waves,
} from "lucide-react";
import { api, formatBytes } from "@/api/client";
import {
  Button,
  EmptyState,
  IconButton,
  Modal,
  SegmentedTabs,
  SlideDrawer,
  StatusPill,
} from "@/components/ui";
import {
  JsonCodeBlock,
  KeyValueTable,
  LiveStreamDeck,
  ResourceTable,
  StructuredTable,
  WorkbenchShell,
  type BrowserItem,
  type StreamEventRow,
} from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { kafkaMessages } from "@/i18n/workbenches/kafka";
import type { WorkbenchProps } from "@/workbenches/registry";

interface KafkaPartitionInfo {
  id: number;
  base_offset: number;
  next_offset: number;
  message_count: number;
  storage_bytes: number;
}

interface KafkaTopicInfo {
  name: string;
  num_partitions: number;
  message_count: number;
  storage_bytes: number;
  created_at: string;
  partitions: KafkaPartitionInfo[];
}

interface KafkaTopicsResult {
  topics: KafkaTopicInfo[];
  total_topics: number;
  total_messages: number;
}

interface KafkaMessage {
  topic: string;
  partition: number;
  offset: number;
  timestamp: number;
  key: string;
  value: string;
  headers?: Record<string, string>;
  size_bytes: number;
}

interface KafkaMessagesResult {
  topic: string;
  partition: number;
  seek: string;
  messages: KafkaMessage[];
}

interface KafkaProduceResult {
  topic: string;
  partition: number;
  offset: number;
  timestamp: number;
}

interface KafkaGroupMember {
  member_id: string;
  client_id: string;
  client_host: string;
  last_heartbeat: string;
}

interface KafkaGroupOffset {
  topic: string;
  partition: number;
  committed_offset: number;
  log_start_offset: number;
  log_end_offset: number;
  lag: number;
  metadata?: string;
  committed_at: string;
}

interface KafkaGroupInfo {
  group_id: string;
  state: string;
  protocol_type: string;
  protocol_name: string;
  generation_id: number;
  leader: string;
  member_count: number;
  members: KafkaGroupMember[];
  topics: string[];
  total_lag: number;
  offsets: KafkaGroupOffset[];
}

interface KafkaGroupsResult {
  groups: KafkaGroupInfo[];
  total: number;
}

interface QuickProduceLogEntry {
  id: string;
  time: string;
  topic: string;
  partition: number;
  offset: number;
  key: string;
  value: string;
}

interface HeaderDraft {
  id: number;
  key: string;
  value: string;
}

type StreamTab = "stream" | "groups" | "runtime";
type SeekMode = "latest" | "earliest" | "offset";
type SnippetLang = "kcat" | "go" | "node" | "python";

function formatClock(tsMs: number): string {
  const d = new Date(tsMs);
  if (Number.isNaN(d.getTime())) return "--:--:--";
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  const ss = String(d.getSeconds()).padStart(2, "0");
  const ms = String(d.getMilliseconds()).padStart(3, "0");
  return `${hh}:${mm}:${ss}.${ms}`;
}

function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  const m = Math.floor(seconds / 60);
  if (m < 60) return `${m}m ${Math.floor(seconds % 60)}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

function msgRowId(m: KafkaMessage): string {
  return `${m.topic}:${m.partition}:${m.offset}`;
}

function groupPillState(state: string): "running" | "stopped" | "error" | "neutral" {
  const s = state.toLowerCase();
  if (s === "stable") return "running";
  if (s === "dead") return "error";
  return "neutral";
}

export default function KafkaWorkbench({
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
  const wt = useScopedT(kafkaMessages);
  const resolveTab = (tab?: string): StreamTab => {
    if (tab === "groups") return "groups";
    if (tab === "runtime" || tab === "quickstart") return "runtime";
    return "stream";
  };
  const [activeTab, setActiveTab] = useState<StreamTab>(() => resolveTab(initialTab));

  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);
  const [topics, setTopics] = useState<KafkaTopicInfo[]>([]);
  const [totalMessages, setTotalMessages] = useState(0);
  const [selectedTopic, setSelectedTopic] = useState<string | null>(null);
  const [selectedPartition, setSelectedPartition] = useState<number>(-1);
  const [seekMode, setSeekMode] = useState<SeekMode>("latest");
  const [seekOffset, setSeekOffset] = useState<string>("0");

  const [streaming, setStreaming] = useState(true);
  const [streamFilter, setStreamFilter] = useState("");
  const [messages, setMessages] = useState<KafkaMessage[]>([]);
  const [clearedOffsets, setClearedOffsets] = useState<Record<string, number>>({});
  const [selectedMsg, setSelectedMsg] = useState<KafkaMessage | null>(null);
  const [confirmDeleteTopic, setConfirmDeleteTopic] = useState<string | null>(null);
  const [deletingTopic, setDeletingTopic] = useState(false);
  const messagesReqIdRef = useRef(0);

  const [groups, setGroups] = useState<KafkaGroupInfo[]>([]);
  const [groupFilter, setGroupFilter] = useState("");
  const [selectedGroup, setSelectedGroup] = useState<KafkaGroupInfo | null>(null);
  const [resetTopic, setResetTopic] = useState("");
  const [resetPart, setResetPart] = useState<number>(-1);
  const [resetMode, setResetMode] = useState<SeekMode>("earliest");
  const [resetOffsetVal, setResetOffsetVal] = useState("0");
  const [resettingOffset, setResettingOffset] = useState(false);

  // Drawers
  const [newTopicOpen, setNewTopicOpen] = useState(false);
  const [ntName, setNtName] = useState("");
  const [ntPartitions, setNtPartitions] = useState(3);
  const [creatingTopic, setCreatingTopic] = useState(false);

  const [produceOpen, setProduceOpen] = useState(false);
  const [prTopic, setPrTopic] = useState("");
  const [prPartition, setPrPartition] = useState<number>(-1);
  const [prKey, setPrKey] = useState("");
  const [prValue, setPrValue] = useState('{\n  "event": "ping",\n  "ok": true\n}');
  const [prHeaders, setPrHeaders] = useState<HeaderDraft[]>([
    { id: 1, key: "source", value: "midbox-console" },
  ]);
  const [producing, setProducing] = useState(false);

  // Bottom dock Quick Produce
  const [dockOpen, setDockOpen] = useState(false);
  const [qpTopic, setQpTopic] = useState("");
  const [qpKey, setQpKey] = useState("");
  const [qpValue, setQpValue] = useState("");
  const [qpLog, setQpLog] = useState<QuickProduceLogEntry[]>([]);
  const qpLogRef = useRef<HTMLDivElement | null>(null);

  // Quick start snippets
  const [snippetLang, setSnippetLang] = useState<SnippetLang>("kcat");
  const [seeding, setSeeding] = useState(false);

  const running = service.state === "running";
  const brokerAddr = `${service.host}:${service.port}`;

  const inspect = useCallback(
    <T,>(action: string, params: Record<string, unknown> = {}) =>
      api.inspectService<T>(project, "kafka", action, params),
    [project],
  );

  const loadTopics = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<KafkaTopicsResult>("topics");
      const list = res.topics || [];
      setTopics(list);
      setTotalMessages(res.total_messages || 0);
      setSelectedTopic((prev) => {
        if (prev && list.some((t) => t.name === prev)) return prev;
        return list.length > 0 ? list[0].name : null;
      });
      setQpTopic((prev) => {
        if (prev && list.some((t) => t.name === prev)) return prev;
        return list.length > 0 ? list[0].name : prev;
      });
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, onToast, running]);

  const loadMessages = useCallback(
    async (topicOverride?: string | null) => {
      const target = topicOverride !== undefined ? topicOverride : selectedTopic;
      const reqId = ++messagesReqIdRef.current;
      if (!running || !target) {
        setMessages([]);
        return;
      }
      try {
        const params: Record<string, unknown> = {
          topic: target,
          partition: selectedPartition,
          seek: seekMode,
          limit: 120,
        };
        if (seekMode === "offset") {
          params.offset = Math.max(0, Number(seekOffset) || 0);
        }
        const res = await inspect<KafkaMessagesResult>("messages", params);
        if (reqId !== messagesReqIdRef.current) return;
        setMessages(res.messages || []);
      } catch (err) {
        if (reqId !== messagesReqIdRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [inspect, onToast, running, seekMode, seekOffset, selectedPartition, selectedTopic],
  );

  const loadGroups = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<KafkaGroupsResult>("groups");
      const list = res.groups || [];
      setGroups(list);
      setSelectedGroup((prev) => {
        if (!prev) return null;
        return list.find((g) => g.group_id === prev.group_id) ?? null;
      });
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, onToast, running]);

  // Initial load on project / running state change
  useEffect(() => {
    messagesReqIdRef.current++;
    setSelectedMsg(null);
    setSelectedGroup(null);
    setClearedOffsets({});
    if (running) {
      void loadTopics();
      void loadGroups();
    } else {
      setTopics([]);
      setMessages([]);
      setGroups([]);
      setTotalMessages(0);
    }
  }, [project, running]); // eslint-disable-line react-hooks/exhaustive-deps

  // Reload messages whenever topic / partition / seek changes
  useEffect(() => {
    messagesReqIdRef.current++;
    if (running && selectedTopic) {
      void loadMessages(selectedTopic);
    } else {
      setMessages([]);
    }
  }, [running, selectedTopic, selectedPartition, seekMode, seekOffset]); // eslint-disable-line react-hooks/exhaustive-deps

  // Auto-polling live tail
  useEffect(() => {
    if (!running || !streaming || activeTab !== "stream" || !selectedTopic) return;
    const id = window.setInterval(() => {
      void loadMessages(selectedTopic);
      void loadTopics();
    }, 1500);
    return () => window.clearInterval(id);
  }, [activeTab, loadMessages, loadTopics, running, selectedTopic, streaming]);

  // Refresh groups when entering Consumer Groups tab
  useEffect(() => {
    if (running && activeTab === "groups") {
      void loadGroups();
    }
  }, [activeTab, loadGroups, running]);

  useEffect(() => {
    if (qpLogRef.current) {
      qpLogRef.current.scrollTop = qpLogRef.current.scrollHeight;
    }
  }, [qpLog, dockOpen]);

  const activeTopicObj = useMemo(
    () => topics.find((t) => t.name === selectedTopic) ?? null,
    [selectedTopic, topics],
  );

  const handleSeedDemo = async () => {
    setSeeding(true);
    try {
      await inspect("seed_demo");
      onToast(wt("toast.demoSeeded"));
      await onRefresh();
      await loadTopics();
      await loadGroups();
      setActiveTab("stream");
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setSeeding(false);
    }
  };

  const handleCreateTopic = async (e: React.FormEvent) => {
    e.preventDefault();
    const name = ntName.trim();
    if (!name) return;
    setCreatingTopic(true);
    try {
      await inspect("create_topic", { name, partitions: Number(ntPartitions) || 3 });
      setNewTopicOpen(false);
      setNtName("");
      onToast(wt("toast.topicCreated", { name }));
      await loadTopics();
      setSelectedTopic(name);
      setSelectedPartition(-1);
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setCreatingTopic(false);
    }
  };

  const handleDeleteTopic = async (name: string) => {
    setDeletingTopic(true);
    try {
      await inspect("delete_topic", { name });
      onToast(wt("toast.topicDeleted", { name }));
      setConfirmDeleteTopic(null);
      if (selectedTopic === name) {
        messagesReqIdRef.current++;
        setSelectedTopic(null);
        setMessages([]);
        setSelectedMsg(null);
      }
      await loadTopics();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setDeletingTopic(false);
    }
  };

  const openProduceDrawer = () => {
    const defaultT = selectedTopic || topics[0]?.name || "orders.events";
    setPrTopic(defaultT);
    setPrPartition(-1);
    setProduceOpen(true);
  };

  const handleProduceSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const topic = prTopic.trim();
    if (!topic) return;
    setProducing(true);
    try {
      const headers: Record<string, string> = {};
      for (const h of prHeaders) {
        const k = h.key.trim();
        if (k) headers[k] = h.value;
      }
      const res = await inspect<KafkaProduceResult>("produce", {
        topic,
        partition: prPartition,
        key: prKey,
        value: prValue,
        headers,
      });
      setProduceOpen(false);
      onToast(
        wt("toast.produced", {
          topic: res.topic,
          partition: res.partition,
          offset: res.offset,
        }),
      );
      await loadTopics();
      setSelectedTopic(topic);
      await loadMessages(topic);
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setProducing(false);
    }
  };

  const handleQuickProduce = async (e: React.FormEvent) => {
    e.preventDefault();
    const topic = (qpTopic || selectedTopic || "").trim();
    const value = qpValue.trim();
    if (!topic) {
      onToast(wt("toast.selectTopicFirst"), true);
      return;
    }
    if (!value) return;
    try {
      const res = await inspect<KafkaProduceResult>("produce", {
        topic,
        partition: -1,
        key: qpKey.trim(),
        value,
      });
      setQpValue("");
      setQpLog((prev) => [
        ...prev.slice(-40),
        {
          id: `${res.topic}-${res.partition}-${res.offset}-${Date.now()}`,
          time: formatClock(res.timestamp),
          topic: res.topic,
          partition: res.partition,
          offset: res.offset,
          key: qpKey.trim(),
          value,
        },
      ]);
      onToast(
        wt("toast.quickSent", {
          topic: res.topic,
          partition: res.partition,
          offset: res.offset,
        }),
      );
      await loadTopics();
      if (selectedTopic === topic) {
        await loadMessages(topic);
      }
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const openGroupDrawer = (g: KafkaGroupInfo) => {
    setSelectedGroup(g);
    const firstTopic =
      g.topics.find((name) => topics.some((t) => t.name === name)) || topics[0]?.name || "";
    setResetTopic(firstTopic);
    setResetPart(-1);
    setResetMode("earliest");
    setResetOffsetVal("0");
  };

  const handleResetOffset = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!selectedGroup || !resetTopic) return;
    setResettingOffset(true);
    try {
      const updated = await inspect<KafkaGroupInfo>("reset_offset", {
        group_id: selectedGroup.group_id,
        topic: resetTopic,
        partition: resetPart,
        mode: resetMode,
        offset: Number(resetOffsetVal) || 0,
      });
      setSelectedGroup(updated);
      onToast(wt("toast.offsetReset", { groupId: selectedGroup.group_id, topic: resetTopic }));
      await loadGroups();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setResettingOffset(false);
    }
  };

  // Channel list for LiveStreamDeck
  const topicChannels: BrowserItem[] = useMemo(
    () =>
      topics.map((t) => ({
        id: t.name,
        label: t.name,
        badge: `${t.num_partitions}P · ${t.message_count}`,
      })),
    [topics],
  );

  // Filtered messages + StreamEventRow mapping (newest first for live tail ergonomics)
  const filteredMessages = useMemo(() => {
    const q = streamFilter.trim().toLowerCase();
    const visible = messages.filter((m) => {
      const cut = clearedOffsets[`${m.topic}:${m.partition}`];
      return cut === undefined || m.offset > cut;
    });
    const ordered = [...visible].reverse();
    if (!q) return ordered;
    return ordered.filter((m) => {
      if (m.key.toLowerCase().includes(q)) return true;
      if (m.value.toLowerCase().includes(q)) return true;
      if (`p${m.partition}`.includes(q) || String(m.offset).includes(q)) return true;
      if (m.headers) {
        for (const [hk, hv] of Object.entries(m.headers)) {
          if (hk.toLowerCase().includes(q) || hv.toLowerCase().includes(q)) return true;
        }
      }
      return false;
    });
  }, [clearedOffsets, messages, streamFilter]);

  const messageById = useMemo(() => {
    const map = new Map<string, KafkaMessage>();
    for (const m of filteredMessages) {
      map.set(msgRowId(m), m);
    }
    return map;
  }, [filteredMessages]);

  const streamEvents: StreamEventRow[] = useMemo(
    () =>
      filteredMessages.map((m) => ({
        id: msgRowId(m),
        timestamp: formatClock(m.timestamp),
        meta: `P${m.partition} #${m.offset}`,
        source: m.key || wt("stream.noKey"),
        preview: m.value.replace(/\s+/g, " ").trim(),
      })),
    [filteredMessages, wt],
  );

  const filteredGroups = useMemo(() => {
    const q = groupFilter.trim().toLowerCase();
    if (!q) return groups;
    return groups.filter(
      (g) =>
        g.group_id.toLowerCase().includes(q) ||
        g.state.toLowerCase().includes(q) ||
        g.topics.some((t) => t.toLowerCase().includes(q)),
    );
  }, [groupFilter, groups]);

  const produceTopicObj = useMemo(
    () => topics.find((t) => t.name === prTopic) ?? null,
    [prTopic, topics],
  );

  const resetTopicObj = useMemo(
    () => topics.find((t) => t.name === resetTopic) ?? null,
    [resetTopic, topics],
  );

  const snippets: Record<SnippetLang, { label: string; code: string }> = useMemo(() => {
    const sampleTopic = selectedTopic || "orders.events";
    return {
      kcat: {
        label: "Shell (kcat)",
        code: `# Produce messages\necho 'ord-1:{"event":"order.created","amount":99}' | kcat -P -b ${brokerAddr} -t ${sampleTopic} -K:\n\n# Consume from beginning\nkcat -C -b ${brokerAddr} -t ${sampleTopic} -o beginning -f 'P%p #%o key=%k value=%s\\n'`,
      },
      go: {
        label: "Go (segmentio/kafka-go)",
        code: `package main\n\nimport (\n\t"context"\n\t"fmt"\n\t"github.com/segmentio/kafka-go"\n)\n\nfunc main() {\n\tw := &kafka.Writer{\n\t\tAddr:                   kafka.TCP("${brokerAddr}"),\n\t\tTopic:                  "${sampleTopic}",\n\t\tBalancer:               &kafka.LeastBytes{},\n\t\tAllowAutoTopicCreation: true,\n\t}\n\tdefer w.Close()\n\t_ = w.WriteMessages(context.Background(), kafka.Message{\n\t\tKey:   []byte("ord-1"),\n\t\tValue: []byte(\`{"event":"order.created"}\`),\n\t})\n\n\tr := kafka.NewReader(kafka.ReaderConfig{\n\t\tBrokers:     []string{"${brokerAddr}"},\n\t\tGroupID:     "demo-group",\n\t\tTopic:       "${sampleTopic}",\n\t\tStartOffset: kafka.FirstOffset,\n\t})\n\tdefer r.Close()\n\tmsg, _ := r.ReadMessage(context.Background())\n\tfmt.Printf("P%d #%d %s=%s\\n", msg.Partition, msg.Offset, msg.Key, msg.Value)\n}`,
      },
      node: {
        label: "Node.js (kafkajs)",
        code: `import { Kafka } from "kafkajs";\n\nconst kafka = new Kafka({ clientId: "midbox-app", brokers: ["${brokerAddr}"] });\n\nconst producer = kafka.producer();\nawait producer.connect();\nawait producer.send({\n  topic: "${sampleTopic}",\n  messages: [{ key: "ord-1", value: JSON.stringify({ event: "order.created" }) }],\n});\nawait producer.disconnect();\n\nconst consumer = kafka.consumer({ groupId: "demo-group" });\nawait consumer.connect();\nawait consumer.subscribe({ topic: "${sampleTopic}", fromBeginning: true });\nawait consumer.run({\n  eachMessage: async ({ partition, message }) => {\n    console.log({ partition, offset: message.offset, value: message.value?.toString() });\n  },\n});`,
      },
      python: {
        label: "Python (kafka-python)",
        code: `from kafka import KafkaProducer, KafkaConsumer\nimport json\n\nproducer = KafkaProducer(\n    bootstrap_servers="${brokerAddr}",\n    value_serializer=lambda v: json.dumps(v).encode("utf-8"),\n)\nproducer.send("${sampleTopic}", key=b"ord-1", value={"event": "order.created"})\nproducer.flush()\n\nconsumer = KafkaConsumer(\n    "${sampleTopic}",\n    bootstrap_servers="${brokerAddr}",\n    group_id="demo-group",\n    auto_offset_reset="earliest",\n)\nfor msg in consumer:\n    print(f"P{msg.partition} #{msg.offset} {msg.key} -> {msg.value.decode()}")`,
      },
    };
  }, [brokerAddr, selectedTopic]);

  const runtimeRows = useMemo(() => {
    const rows: Array<{ key: string; value: string }> = [
      { key: "protocol", value: service.meta.protocol },
      { key: "engine", value: service.meta.engine },
      { key: "bootstrap_servers", value: brokerAddr },
      { key: "data_dir", value: service.data_dir || "-" },
      { key: "uptime", value: formatDuration(service.metrics.uptime_seconds || 0) },
      { key: "connections", value: String(service.metrics.connections ?? 0) },
      { key: "total_ops", value: String(service.metrics.total_ops ?? 0) },
      { key: "error_count", value: String(service.metrics.error_count ?? 0) },
    ];
    for (const [k, v] of Object.entries(service.options ?? {})) {
      rows.push({ key: `option.${k}`, value: String(v) });
    }
    for (const [k, v] of Object.entries(service.metrics.extra ?? {})) {
      rows.push({
        key: `metric.${k}`,
        value: typeof v === "object" ? JSON.stringify(v) : String(v),
      });
    }
    return rows;
  }, [brokerAddr, service]);

  const quickProduceForm = (compact: boolean) => (
    <form
      onSubmit={(e) => void handleQuickProduce(e)}
      className={`flex items-center gap-2 ${
        compact ? "w-full" : "px-3.5 py-2 border-t border-line bg-surface shrink-0"
      }`}
    >
      <select
        aria-label={wt("aria.quickProduceTopic")}
        value={qpTopic}
        onChange={(e) => setQpTopic(e.target.value)}
        className="field-input font-mono h-6 !py-0 !px-2 text-[11.5px] max-w-[165px] shrink-0"
      >
        {topics.length === 0 ? (
          <option value="">{wt("dock.noTopics")}</option>
        ) : (
          topics.map((topic) => (
            <option key={topic.name} value={topic.name}>
              {topic.name}
            </option>
          ))
        )}
      </select>
      <input
        type="text"
        value={qpKey}
        onChange={(e) => setQpKey(e.target.value)}
        placeholder={wt("dock.keyPlaceholder")}
        className="w-[110px] sm:w-[130px] shrink-0 border-0 bg-transparent outline-none font-mono text-[12px] text-muted placeholder:text-faint"
      />
      <span className="text-line-strong select-none">|</span>
      <input
        type="text"
        value={qpValue}
        onChange={(e) => setQpValue(e.target.value)}
        autoComplete="off"
        placeholder={wt("dock.valuePlaceholder")}
        className="flex-1 min-w-0 border-0 bg-transparent outline-none font-mono text-[12px] text-ink placeholder:text-faint"
      />
      <Button
        type="submit"
        variant={compact ? "default" : "primary"}
        size="xs"
        disabled={!qpTopic || !qpValue.trim()}
      >
        <Send className="w-3 h-3" />
        <span>{wt("btn.send")}</span>
      </Button>
    </form>
  );

  const lastQuick = qpLog[qpLog.length - 1];

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          { id: "stream", label: wt("tab.stream"), badge: running ? topics.length : undefined },
          { id: "groups", label: wt("tab.groups"), badge: running ? groups.length : undefined },
          { id: "runtime", label: t("common.quickStartRuntime") },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          const next = id as StreamTab;
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "runtime"}
        contextSlot={
          activeTab === "stream" && activeTopicObj ? (
            <select
              aria-label={wt("aria.partitionFilter")}
              value={selectedPartition}
              onChange={(e) => setSelectedPartition(Number(e.target.value))}
              className="field-input font-mono h-7 !py-0 !px-2 text-[12px] shadow-xs"
            >
              <option value={-1}>
                {wt("filter.allPartitions", { count: activeTopicObj.num_partitions })}
              </option>
              {activeTopicObj.partitions.map((p) => (
                <option key={p.id} value={p.id}>
                  P{p.id} ({p.base_offset}..{p.next_offset})
                </option>
              ))}
            </select>
          ) : undefined
        }
        actions={
          <>
            <Button size="sm" disabled={!running} onClick={() => setNewTopicOpen(true)}>
              <Plus className="w-3.5 h-3.5" />
              <span>{wt("btn.newTopic")}</span>
            </Button>
            <Button size="sm" variant="primary" disabled={!running} onClick={openProduceDrawer}>
              <Send className="w-3.5 h-3.5" />
              <span>{wt("btn.produce")}</span>
            </Button>
          </>
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
        dock={{
          title: wt("dock.title"),
          summary: lastQuick
            ? `${lastQuick.topic}[P${lastQuick.partition}] #${lastQuick.offset}`
            : undefined,
          open: dockOpen,
          onToggle: () => setDockOpen((o) => !o),
          collapsedBar: quickProduceForm(true),
          children: (
            <>
              <div
                ref={qpLogRef}
                className="flex-1 overflow-y-auto px-3.5 py-2.5 font-mono text-[12px] flex flex-col gap-1.5 min-h-0"
              >
                {qpLog.length === 0 ? (
                  <div className="text-faint text-[12px]">{wt("dock.emptyHint")}</div>
                ) : (
                  qpLog.map((entry) => (
                    <div key={entry.id} className="flex items-center gap-2.5 min-w-0 tnum">
                      <span className="text-faint text-[11px] shrink-0">{entry.time}</span>
                      <span className="text-ok shrink-0">
                        {entry.topic}[P{entry.partition}] #{entry.offset}
                      </span>
                      {entry.key && (
                        <span className="text-muted shrink-0">key={entry.key}</span>
                      )}
                      <span className="text-ink truncate">{entry.value}</span>
                    </div>
                  ))
                )}
              </div>
              {quickProduceForm(false)}
            </>
          ),
        }}
      >
        {activeTab === "stream" ? (
          topics.length === 0 ? (
            <div className="flex-1 bg-surface border border-line rounded-[10px] shadow-xs grid place-items-center">
              <EmptyState
                icon={<Waves className="w-4 h-4" />}
                title={wt("empty.noTopicsTitle")}
                description={wt("empty.noTopicsDesc")}
                action={
                  <>
                    <Button disabled={seeding} onClick={() => void handleSeedDemo()}>
                      <Sparkles className="w-3.5 h-3.5" />
                      <span>{seeding ? wt("btn.seeding") : wt("btn.seedDemoTopics")}</span>
                    </Button>
                    <Button variant="primary" onClick={() => setNewTopicOpen(true)}>
                      <Plus className="w-3.5 h-3.5" />
                      <span>{wt("btn.newTopic")}</span>
                    </Button>
                  </>
                }
              />
            </div>
          ) : (
            <LiveStreamDeck
              channelTitle={wt("stream.channelTitle")}
              channels={topicChannels}
              selectedChannel={selectedTopic}
              onSelectChannel={(name) => {
                setSelectedTopic(name);
                setSelectedPartition(-1);
                setSelectedMsg(null);
              }}
              streaming={streaming}
              onToggleStreaming={() => setStreaming((s) => !s)}
              filter={streamFilter}
              onFilterChange={setStreamFilter}
              onClear={() => {
                setClearedOffsets((prev) => {
                  const next = { ...prev };
                  for (const m of messages) {
                    const k = `${m.topic}:${m.partition}`;
                    if (next[k] === undefined || m.offset > next[k]) {
                      next[k] = m.offset;
                    }
                  }
                  return next;
                });
                setSelectedMsg(null);
              }}
              events={streamEvents}
              selectedEventId={selectedMsg ? msgRowId(selectedMsg) : null}
              onSelectEvent={(ev) => {
                const found = messageById.get(ev.id) ?? null;
                setSelectedMsg(found);
              }}
              emptyText={
                selectedTopic
                  ? wt("stream.emptyInTopic", { topic: selectedTopic })
                  : wt("stream.selectTopicHint")
              }
              streamActions={
                <>
                  <select
                    aria-label={wt("aria.seekMode")}
                    value={seekMode}
                    onChange={(e) => {
                      setClearedOffsets({});
                      setSeekMode(e.target.value as SeekMode);
                    }}
                    className="field-input font-mono h-7 !py-0 !px-2 text-[11.5px]"
                  >
                    <option value="latest">{wt("seek.latest")}</option>
                    <option value="earliest">{wt("seek.earliest")}</option>
                    <option value="offset">{wt("seek.offset")}</option>
                  </select>
                  {seekMode === "offset" && (
                    <input
                      type="number"
                      min={0}
                      value={seekOffset}
                      onChange={(e) => {
                        setClearedOffsets({});
                        setSeekOffset(e.target.value);
                      }}
                      aria-label={wt("aria.startOffset")}
                      className="field-input font-mono h-7 !py-0 !px-2 text-[11.5px] w-[76px]"
                    />
                  )}
                  <IconButton
                    subtle
                    onClick={() => {
                      void loadTopics();
                      void loadMessages();
                    }}
                    title={wt("action.refreshStream")}
                    aria-label={wt("action.refreshStream")}
                  >
                    <RefreshCw className="w-3.5 h-3.5" />
                  </IconButton>
                  {selectedTopic && (
                    <IconButton
                      subtle
                      onClick={() => setConfirmDeleteTopic(selectedTopic)}
                      title={wt("action.deleteTopicTitle", { topic: selectedTopic })}
                      aria-label={wt("action.deleteTopicTitle", { topic: selectedTopic })}
                    >
                      <Trash2 className="w-3.5 h-3.5 text-err" />
                    </IconButton>
                  )}
                </>
              }
            />
          )
        ) : activeTab === "groups" ? (
          <ResourceTable
            title={wt("groups.title")}
            filter={groupFilter}
            filterPlaceholder={wt("groups.filterPlaceholder")}
            onFilterChange={setGroupFilter}
            summary={wt("groups.summary", { count: filteredGroups.length })}
            actions={
              <IconButton
                subtle
                onClick={() => void loadGroups()}
                title={wt("action.refreshGroups")}
                aria-label={wt("action.refreshGroups")}
              >
                <RefreshCw className="w-3.5 h-3.5" />
              </IconButton>
            }
            columns={[
              {
                key: "group",
                header: wt("col.groupId"),
                render: (g) => <span className="font-semibold text-ink">{g.group_id}</span>,
              },
              {
                key: "state",
                header: wt("col.state"),
                width: "130px",
                render: (g) => <StatusPill state={groupPillState(g.state)} label={g.state} />,
              },
              {
                key: "members",
                header: wt("col.members"),
                width: "90px",
                align: "right",
                render: (g) => g.member_count,
              },
              {
                key: "topics",
                header: wt("col.topics"),
                render: (g) =>
                  g.topics.length > 0 ? (
                    <span className="text-muted">{g.topics.join(", ")}</span>
                  ) : (
                    <span className="text-faint">-</span>
                  ),
              },
              {
                key: "offsets",
                header: wt("col.trackedPartitions"),
                width: "145px",
                align: "right",
                render: (g) => g.offsets.length,
              },
              {
                key: "lag",
                header: wt("col.totalLag"),
                width: "110px",
                align: "right",
                render: (g) => (
                  <span className={g.total_lag > 0 ? "text-warn font-semibold" : "text-ok"}>
                    {g.total_lag.toLocaleString()}
                  </span>
                ),
              },
            ]}
            rows={filteredGroups}
            rowKey={(g) => g.group_id}
            selectedKey={selectedGroup?.group_id ?? null}
            onRowClick={openGroupDrawer}
            emptyText={wt("groups.empty")}
          />
        ) : (
          <div className="flex-1 overflow-y-auto min-h-0">
            <div className="w-full max-w-[980px] mx-auto flex flex-col gap-4 pb-4">
              {/* Broker Metrics KPI Strip */}
              <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{wt("metric.topics")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {topics.length.toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{wt("metric.messages")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {Math.max(totalMessages, service.metrics.item_count).toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{t("common.throughput")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {Math.round(service.metrics.ops_per_sec).toLocaleString()}{" "}
                    <span className="text-[11.5px] font-normal text-muted">ops/s</span>
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{wt("metric.logStorage")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {formatBytes(service.metrics.storage_bytes)}
                  </div>
                </div>
              </div>

              {/* One-click Seed Demo Topic Card */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
                <div>
                  <div className="text-[13.5px] font-semibold text-ink">{wt("maint.title")}</div>
                  <div className="text-[12px] text-muted mt-0.5">{wt("maint.desc")}</div>
                </div>
                <Button size="sm" variant="primary" disabled={!running || seeding} onClick={() => void handleSeedDemo()}>
                  <Sparkles className="w-3.5 h-3.5" />
                  <span>{seeding ? wt("btn.seeding") : wt("btn.seedDemoTopic")}</span>
                </Button>
              </div>

              {/* Copyable Client Connection Snippets */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
                <div className="flex items-center justify-between gap-2 flex-wrap">
                  <div>
                    <div className="text-[13.5px] font-semibold text-ink">
                      {wt("quickstart.title")}
                    </div>
                    <div className="text-[12px] text-muted mt-0.5">
                      {wt("quickstart.descPrefix")}
                      <span className="font-mono text-ink">{brokerAddr}</span>
                      {wt("quickstart.descSuffix")}
                    </div>
                  </div>
                  <SegmentedTabs
                    items={[
                      { id: "kcat", label: "kcat" },
                      { id: "go", label: "Go (kafka-go)" },
                      { id: "node", label: "Node (kafkajs)" },
                      { id: "python", label: "Python (kafka-python)" },
                    ]}
                    value={snippetLang}
                    onChange={(id) => setSnippetLang(id as SnippetLang)}
                  />
                </div>
                <JsonCodeBlock
                  label={snippets[snippetLang].label}
                  value={snippets[snippetLang].code}
                  onCopy={onCopy}
                />
              </div>

              {/* Runtime Properties */}
              <KeyValueTable
                keyHeader={wt("runtime.property")}
                valueHeader={t("common.value")}
                rows={runtimeRows}
              />
            </div>
          </div>
        )}
      </WorkbenchShell>

      {/* Message Inspector SlideDrawer */}
      <SlideDrawer
        open={selectedMsg !== null}
        size="lg"
        title={
          selectedMsg
            ? `${selectedMsg.topic} · P${selectedMsg.partition} #${selectedMsg.offset}`
            : wt("drawer.messageTitle")
        }
        subtitle={
          selectedMsg ? new Date(selectedMsg.timestamp).toISOString() : undefined
        }
        headerActions={
          selectedMsg && (
            <Button size="xs" onClick={() => onCopy(selectedMsg.value)}>
              <Copy className="w-3 h-3" />
              <span>{wt("btn.copyPayload")}</span>
            </Button>
          )
        }
        onClose={() => setSelectedMsg(null)}
      >
        {selectedMsg && (
          <div className="flex flex-col gap-4">
            <KeyValueTable
              keyHeader={wt("drawer.metadataHeader")}
              valueHeader={t("common.value")}
              rows={[
                { key: "topic", value: selectedMsg.topic },
                { key: "partition", value: String(selectedMsg.partition) },
                { key: "offset", value: String(selectedMsg.offset) },
                { key: "timestamp", value: new Date(selectedMsg.timestamp).toISOString() },
                { key: "key", value: selectedMsg.key || wt("drawer.nullValue") },
                { key: "size", value: formatBytes(selectedMsg.size_bytes) },
              ]}
            />

            {selectedMsg.headers && Object.keys(selectedMsg.headers).length > 0 && (
              <KeyValueTable
                keyHeader={wt("drawer.headerCol")}
                valueHeader={t("common.value")}
                rows={Object.entries(selectedMsg.headers).map(([k, v]) => ({
                  key: k,
                  value: v,
                }))}
              />
            )}

            <JsonCodeBlock
              label={wt("drawer.payloadLabel")}
              value={selectedMsg.value}
              onCopy={onCopy}
            />
          </div>
        )}
      </SlideDrawer>

      {/* Consumer Group Detail & Offset Reset SlideDrawer */}
      <SlideDrawer
        open={selectedGroup !== null}
        size="lg"
        title={selectedGroup ? selectedGroup.group_id : wt("drawer.groupTitle")}
        subtitle={
          selectedGroup
            ? wt("drawer.groupSubtitle", {
                state: selectedGroup.state,
                gen: selectedGroup.generation_id,
                lag: selectedGroup.total_lag,
              })
            : undefined
        }
        onClose={() => setSelectedGroup(null)}
      >
        {selectedGroup && (
          <div className="flex flex-col gap-5">
            <div>
              <div className="text-[12px] font-semibold text-ink mb-2">
                {wt("drawer.committedOffsets")}
              </div>
              <StructuredTable
                columns={[
                  { key: "topic", header: wt("col.topic"), render: (o) => o.topic },
                  {
                    key: "part",
                    header: wt("col.part"),
                    width: "64px",
                    align: "right",
                    render: (o) => `P${o.partition}`,
                  },
                  {
                    key: "committed",
                    header: wt("col.committed"),
                    width: "96px",
                    align: "right",
                    render: (o) => o.committed_offset,
                  },
                  {
                    key: "leo",
                    header: wt("col.end"),
                    width: "80px",
                    align: "right",
                    render: (o) => o.log_end_offset,
                  },
                  {
                    key: "lag",
                    header: wt("col.lag"),
                    width: "76px",
                    align: "right",
                    render: (o) => (
                      <span className={o.lag > 0 ? "text-warn font-semibold" : "text-ok"}>
                        {o.lag}
                      </span>
                    ),
                  },
                ]}
                rows={selectedGroup.offsets}
                rowKey={(o) => `${o.topic}-${o.partition}`}
                emptyText={wt("drawer.noOffsets")}
              />
            </div>

            {selectedGroup.members.length > 0 && (
              <div>
                <div className="text-[12px] font-semibold text-ink mb-2">
                  {wt("drawer.activeMembers", { count: selectedGroup.members.length })}
                </div>
                <StructuredTable
                  columns={[
                    { key: "member", header: wt("col.memberId"), render: (m) => m.member_id },
                    { key: "client", header: wt("col.client"), render: (m) => m.client_id || "-" },
                    { key: "host", header: wt("col.host"), render: (m) => m.client_host || "-" },
                  ]}
                  rows={selectedGroup.members}
                  rowKey={(m) => m.member_id}
                />
              </div>
            )}

            <form
              onSubmit={(e) => void handleResetOffset(e)}
              className="border border-line rounded-[10px] p-3.5 bg-subtle flex flex-col gap-3"
            >
              <div className="text-[12.5px] font-semibold text-ink">{wt("reset.title")}</div>
              <div className="grid grid-cols-2 gap-2.5">
                <label className="flex flex-col gap-1">
                  <span className="text-[11.5px] text-muted">{wt("field.topic")}</span>
                  <select
                    value={resetTopic}
                    onChange={(e) => {
                      setResetTopic(e.target.value);
                      setResetPart(-1);
                    }}
                    className="field-input font-mono text-[12px]"
                  >
                    {topics.map((topic) => (
                      <option key={topic.name} value={topic.name}>
                        {topic.name}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="flex flex-col gap-1">
                  <span className="text-[11.5px] text-muted">{wt("field.partition")}</span>
                  <select
                    value={resetPart}
                    onChange={(e) => setResetPart(Number(e.target.value))}
                    className="field-input font-mono text-[12px]"
                  >
                    <option value={-1}>{wt("reset.allPartitions")}</option>
                    {(resetTopicObj?.partitions ?? []).map((p) => (
                      <option key={p.id} value={p.id}>
                        P{p.id} ({p.base_offset}..{p.next_offset})
                      </option>
                    ))}
                  </select>
                </label>
              </div>
              <div className="grid grid-cols-2 gap-2.5">
                <label className="flex flex-col gap-1">
                  <span className="text-[11.5px] text-muted">{wt("reset.targetPosition")}</span>
                  <select
                    value={resetMode}
                    onChange={(e) => setResetMode(e.target.value as SeekMode)}
                    className="field-input font-mono text-[12px]"
                  >
                    <option value="earliest">{wt("reset.earliest")}</option>
                    <option value="latest">{wt("reset.latest")}</option>
                    <option value="offset">{wt("reset.explicit")}</option>
                  </select>
                </label>
                {resetMode === "offset" && (
                  <label className="flex flex-col gap-1">
                    <span className="text-[11.5px] text-muted">{wt("field.offset")}</span>
                    <input
                      type="number"
                      min={0}
                      value={resetOffsetVal}
                      onChange={(e) => setResetOffsetVal(e.target.value)}
                      className="field-input font-mono text-[12px]"
                    />
                  </label>
                )}
              </div>
              <div className="flex justify-end">
                <Button
                  type="submit"
                  size="sm"
                  variant="primary"
                  disabled={resettingOffset || !resetTopic}
                >
                  <RotateCcw className="w-3 h-3" />
                  <span>{resettingOffset ? wt("btn.resetting") : wt("btn.applyReset")}</span>
                </Button>
              </div>
            </form>
          </div>
        )}
      </SlideDrawer>

      {/* New Topic SlideDrawer */}
      <SlideDrawer
        open={newTopicOpen}
        size="sm"
        title={wt("btn.newTopic")}
        subtitle={brokerAddr}
        onClose={() => setNewTopicOpen(false)}
        footer={
          <>
            <Button onClick={() => setNewTopicOpen(false)}>{t("common.cancel")}</Button>
            <Button
              type="submit"
              form="kafka-new-topic-form"
              variant="primary"
              disabled={creatingTopic}
            >
              {creatingTopic ? wt("btn.creating") : wt("btn.createTopic")}
            </Button>
          </>
        }
      >
        <form
          id="kafka-new-topic-form"
          onSubmit={(e) => void handleCreateTopic(e)}
          className="flex flex-col gap-3.5"
        >
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("field.topicName")}</span>
            <input
              autoFocus
              type="text"
              required
              placeholder="orders.events"
              value={ntName}
              onChange={(e) => setNtName(e.target.value)}
              className="field-input font-mono"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("field.partitions")}</span>
            <input
              type="number"
              min={1}
              max={64}
              value={ntPartitions}
              onChange={(e) => setNtPartitions(Number(e.target.value))}
              className="field-input font-mono"
            />
          </label>
        </form>
      </SlideDrawer>

      {/* Produce Message SlideDrawer */}
      <SlideDrawer
        open={produceOpen}
        size="md"
        title={wt("drawer.produceTitle")}
        subtitle={brokerAddr}
        onClose={() => setProduceOpen(false)}
        footer={
          <>
            <Button onClick={() => setProduceOpen(false)}>{t("common.cancel")}</Button>
            <Button
              type="submit"
              form="kafka-produce-form"
              variant="primary"
              disabled={producing}
            >
              <Send className="w-3.5 h-3.5" />
              <span>{producing ? wt("btn.sending") : wt("btn.produceMessage")}</span>
            </Button>
          </>
        }
      >
        <form
          id="kafka-produce-form"
          onSubmit={(e) => void handleProduceSubmit(e)}
          className="flex flex-col gap-3.5"
        >
          <div className="grid grid-cols-[1fr_130px] gap-2.5">
            <label className="flex flex-col gap-1">
              <span className="text-[12px] font-medium text-muted">{wt("field.topic")}</span>
              {topics.length > 0 ? (
                <select
                  value={prTopic}
                  onChange={(e) => {
                    setPrTopic(e.target.value);
                    setPrPartition(-1);
                  }}
                  className="field-input font-mono"
                >
                  {topics.map((topic) => (
                    <option key={topic.name} value={topic.name}>
                      {topic.name}
                    </option>
                  ))}
                </select>
              ) : (
                <input
                  type="text"
                  required
                  value={prTopic}
                  onChange={(e) => setPrTopic(e.target.value)}
                  placeholder="orders.events"
                  className="field-input font-mono"
                />
              )}
            </label>
            <label className="flex flex-col gap-1">
              <span className="text-[12px] font-medium text-muted">{wt("field.partition")}</span>
              <select
                value={prPartition}
                onChange={(e) => setPrPartition(Number(e.target.value))}
                className="field-input font-mono"
              >
                <option value={-1}>{wt("field.autoPartition")}</option>
                {(produceTopicObj?.partitions ?? []).map((p) => (
                  <option key={p.id} value={p.id}>
                    P{p.id}
                  </option>
                ))}
              </select>
            </label>
          </div>

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("field.keyOptional")}</span>
            <input
              type="text"
              placeholder="ord-9001"
              value={prKey}
              onChange={(e) => setPrKey(e.target.value)}
              className="field-input font-mono"
            />
          </label>

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("field.payloadLabel")}</span>
            <textarea
              rows={8}
              value={prValue}
              onChange={(e) => setPrValue(e.target.value)}
              placeholder='{"event":"order.created"}'
              className="field-input font-mono leading-relaxed"
            />
          </label>

          <div className="flex flex-col gap-2">
            <div className="flex items-center justify-between">
              <span className="text-[12px] font-medium text-muted">{wt("field.headers")}</span>
              <Button
                size="xs"
                variant="subtle"
                onClick={() =>
                  setPrHeaders((prev) => [...prev, { id: Date.now(), key: "", value: "" }])
                }
              >
                <Plus className="w-3 h-3" />
                <span>{wt("btn.addHeader")}</span>
              </Button>
            </div>
            {prHeaders.map((h) => (
              <div key={h.id} className="grid grid-cols-[1fr_1fr_auto] gap-1.5 items-center">
                <input
                  type="text"
                  placeholder={wt("placeholder.headerKey")}
                  value={h.key}
                  onChange={(e) =>
                    setPrHeaders((prev) =>
                      prev.map((x) => (x.id === h.id ? { ...x, key: e.target.value } : x)),
                    )
                  }
                  className="field-input font-mono text-[12px]"
                />
                <input
                  type="text"
                  placeholder={wt("placeholder.headerValue")}
                  value={h.value}
                  onChange={(e) =>
                    setPrHeaders((prev) =>
                      prev.map((x) => (x.id === h.id ? { ...x, value: e.target.value } : x)),
                    )
                  }
                  className="field-input font-mono text-[12px]"
                />
                <IconButton
                  subtle
                  onClick={() => setPrHeaders((prev) => prev.filter((x) => x.id !== h.id))}
                  aria-label={wt("aria.removeHeader")}
                >
                  <Trash2 className="w-3.5 h-3.5" />
                </IconButton>
              </div>
            ))}
          </div>
        </form>
      </SlideDrawer>

      {/* Delete Topic Confirmation Modal */}
      <Modal
        open={confirmDeleteTopic !== null}
        title={wt("modal.deleteTopicTitle")}
        onClose={() => !deletingTopic && setConfirmDeleteTopic(null)}
      >
        <div className="px-[18px] py-4 flex flex-col gap-4">
          <p className="m-0 text-[13px] text-muted leading-relaxed">
            {wt("modal.deleteTopicPrefix")}
            <strong className="font-mono text-ink">{confirmDeleteTopic}</strong>
            {wt("modal.deleteTopicSuffix")}
          </p>
          <div className="flex items-center justify-end gap-2">
            <Button disabled={deletingTopic} onClick={() => setConfirmDeleteTopic(null)}>
              {t("common.cancel")}
            </Button>
            <Button
              variant="danger"
              disabled={deletingTopic}
              onClick={() => confirmDeleteTopic && void handleDeleteTopic(confirmDeleteTopic)}
            >
              <Trash2 className="w-3.5 h-3.5" />
              <span>{deletingTopic ? t("common.deleting") : wt("modal.deleteTopicTitle")}</span>
            </Button>
          </div>
        </div>
      </Modal>
    </>
  );
}
