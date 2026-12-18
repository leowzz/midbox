import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Copy,
  Pin,
  PlugZap,
  RefreshCw,
  Repeat2,
  Send,
  Sparkles,
  Trash2,
  UserX,
} from "lucide-react";
import { api, formatBytes } from "@/api/client";
import {
  Button,
  IconButton,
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
import { mqttMessages } from "@/i18n/workbenches/mqtt";
import type { WorkbenchProps } from "@/workbenches/registry";

interface MqttStreamMessage {
  seq: number;
  ts: string;
  topic: string;
  qos: number;
  retain: boolean;
  client_id: string;
  payload: string;
  payload_b64: string;
  size: number;
  is_binary: boolean;
  content_type?: string;
}

interface MqttMessagesResponse {
  messages: MqttStreamMessage[];
  last_seq: number;
  total_in_ring: number;
  topic_filter: string;
}

interface MqttRetainedItem {
  topic: string;
  payload: string;
  payload_b64: string;
  size: number;
  is_binary: boolean;
  qos: number;
  client_id: string;
  updated_at: string;
  content_type?: string;
}

interface MqttRetainedResponse {
  retained: MqttRetainedItem[];
  total: number;
}

interface MqttClientSub {
  filter: string;
  qos: number;
  no_local?: boolean;
  retain_as_published?: boolean;
  retain_handling?: number;
}

interface MqttClientInfo {
  client_id: string;
  connected: boolean;
  protocol_version: string;
  remote_addr: string;
  transport: string;
  keep_alive: number;
  clean_start: boolean;
  username?: string;
  connected_at?: string;
  connected_seconds: number;
  last_active: string;
  subscriptions: MqttClientSub[];
  subscription_count: number;
  offline_queue_len: number;
}

interface MqttClientsResponse {
  clients: MqttClientInfo[];
  connected: number;
  total: number;
}

interface MqttTopicSummary {
  topic: string;
  msg_count: number;
  last_ts: string;
  last_qos: number;
  last_size: number;
  retained: boolean;
  subscribers: number;
}

interface MqttTopicsResponse {
  topics: MqttTopicSummary[];
  total: number;
}

interface MqttPublishResponse {
  status: string;
  seq: number;
  topic: string;
  qos: number;
  retain: boolean;
  size: number;
  matched_subscribers: number;
}

interface MqttSeedResponse {
  status: string;
  published: number;
  retained_count: number;
}

interface PublishHistoryEntry {
  id: number;
  ts: string;
  topic: string;
  qos: number;
  retain: boolean;
  payload: string;
  matched: number;
}

type WorkbenchTab = "stream" | "retained" | "clients" | "runtime";
type SnippetLang = "mosquitto" | "mqttjs" | "go" | "python";

function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  const m = Math.floor(seconds / 60);
  if (m < 60) return `${m}m ${Math.floor(seconds % 60)}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

function formatClock(iso: string): string {
  if (!iso) return "-";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleTimeString([], {
    hour12: false,
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function formatHexDump(
  b64: string,
  fallbackText: string,
  emptyLabel = "(empty payload · 0 bytes)",
): string {
  let bytes: Uint8Array;
  try {
    const raw = atob(b64 || "");
    bytes = new Uint8Array(raw.length);
    for (let i = 0; i < raw.length; i++) {
      bytes[i] = raw.charCodeAt(i);
    }
  } catch {
    bytes = new TextEncoder().encode(fallbackText || "");
  }
  if (bytes.length === 0) return emptyLabel;

  const lines: string[] = [];
  for (let offset = 0; offset < bytes.length; offset += 16) {
    const slice = bytes.subarray(offset, offset + 16);
    const hexParts: string[] = [];
    const asciiParts: string[] = [];
    for (let i = 0; i < 16; i++) {
      if (i < slice.length) {
        const b = slice[i];
        hexParts.push(b.toString(16).padStart(2, "0"));
        asciiParts.push(b >= 32 && b <= 126 ? String.fromCharCode(b) : ".");
      } else {
        hexParts.push("  ");
      }
    }
    const addr = offset.toString(16).padStart(4, "0");
    lines.push(
      `${addr}  ${hexParts.slice(0, 8).join(" ")}  ${hexParts.slice(8).join(" ")}  |${asciiParts.join("")}|`,
    );
  }
  return lines.join("\n");
}

function compactPreview(
  payload: string,
  isBinary: boolean,
  size: number,
  formatBinary: (size: string) => string,
  emptyLabel: string,
): string {
  if (isBinary) return formatBinary(formatBytes(size));
  const clean = payload.replace(/\s+/g, " ").trim();
  if (!clean) return emptyLabel;
  return clean.length > 140 ? `${clean.slice(0, 140)}…` : clean;
}

export default function MqttWorkbench({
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
  const wt = useScopedT(mqttMessages);
  const resolveTab = (t?: string): WorkbenchTab => {
    if (t === "retained") return "retained";
    if (t === "clients") return "clients";
    if (t === "runtime" || t === "quickstart") return "runtime";
    return "stream";
  };
  const [activeTab, setActiveTab] = useState<WorkbenchTab>(() => resolveTab(initialTab));
  const running = service.state === "running";

  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);

  // Live Stream state
  const [topicFilter, setTopicFilter] = useState("#");
  const [topicFilterInput, setTopicFilterInput] = useState("#");
  const [payloadFilter, setPayloadFilter] = useState("");
  const [streaming, setStreaming] = useState(true);
  const [messages, setMessages] = useState<MqttStreamMessage[]>([]);
  const [topics, setTopics] = useState<MqttTopicSummary[]>([]);
  const [selectedMessage, setSelectedMessage] = useState<MqttStreamMessage | null>(null);
  const [payloadViewMode, setPayloadViewMode] = useState<"formatted" | "hex">("formatted");
  const lastSeqRef = useRef<number>(0);
  const pollEpochRef = useRef<number>(0);

  // Retained tab state
  const [retained, setRetained] = useState<MqttRetainedItem[]>([]);
  const [retainedFilter, setRetainedFilter] = useState("");
  const [selectedRetained, setSelectedRetained] = useState<MqttRetainedItem | null>(null);
  const [retainedViewMode, setRetainedViewMode] = useState<"formatted" | "hex">("formatted");

  // Clients tab state
  const [clients, setClients] = useState<MqttClientInfo[]>([]);
  const [connectedCount, setConnectedCount] = useState(0);
  const [clientFilter, setClientFilter] = useState("");
  const [selectedClient, setSelectedClient] = useState<MqttClientInfo | null>(null);

  // Publish Drawer state
  const [publishOpen, setPublishOpen] = useState(false);
  const [pubTopic, setPubTopic] = useState("sensors/room-1/telemetry");
  const [pubPayload, setPubPayload] = useState('{\n  "temperature": 24.6,\n  "unit": "C"\n}');
  const [pubQoS, setPubQoS] = useState<number>(1);
  const [pubRetain, setPubRetain] = useState<boolean>(false);
  const [publishing, setPublishing] = useState(false);

  // Quick Publish Bottom Dock (⌘J) state
  const [dockOpen, setDockOpen] = useState(false);
  const [quickTopic, setQuickTopic] = useState("factory/line-a/temp");
  const [quickPayload, setQuickPayload] = useState('{"celsius":68.9}');
  const [quickQoS, setQuickQoS] = useState<number>(0);
  const [quickRetain, setQuickRetain] = useState<boolean>(false);
  const [publishHistory, setPublishHistory] = useState<PublishHistoryEntry[]>([]);
  const dockLogRef = useRef<HTMLDivElement | null>(null);

  // Quick Start snippets state
  const [snippetLang, setSnippetLang] = useState<SnippetLang>("mosquitto");
  const [seeding, setSeeding] = useState(false);

  const inspect = useCallback(
    <T,>(action: string, params: Record<string, unknown> = {}) =>
      api.inspectService<T>(project, service.meta.type, action, params),
    [project, service.meta.type],
  );

  const loadTopics = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<MqttTopicsResponse>("topics");
      setTopics(res.topics || []);
    } catch {
      // background poll errors are non-fatal
    }
  }, [inspect, running]);

  const loadRetained = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<MqttRetainedResponse>("retained", { filter: "" });
      setRetained(res.retained || []);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, onToast, running]);

  const loadClients = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<MqttClientsResponse>("clients");
      setClients(res.clients || []);
      setConnectedCount(res.connected || 0);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, onToast, running]);

  const pollMessages = useCallback(
    async (reset = false, filterOverride?: string) => {
      if (!running) return;
      const activeFilter = (filterOverride ?? topicFilter).trim() || "#";
      const epoch = reset ? ++pollEpochRef.current : pollEpochRef.current;
      const since = reset ? 0 : lastSeqRef.current;
      try {
        const res = await inspect<MqttMessagesResponse>("messages", {
          since_seq: since,
          topic_filter: activeFilter,
          limit: 300,
        });
        // Discard stale responses from superseded filter/project epochs.
        if (epoch !== pollEpochRef.current) return;
        if (typeof res.last_seq === "number" && res.last_seq > lastSeqRef.current) {
          lastSeqRef.current = res.last_seq;
        } else if (reset) {
          lastSeqRef.current = res.last_seq || 0;
        }
        const incoming = res.messages || [];
        if (reset) {
          setMessages([...incoming].reverse());
        } else if (incoming.length > 0) {
          setMessages((prev) => {
            const seen = new Set(prev.map((m) => m.seq));
            const fresh = incoming.filter((m) => !seen.has(m.seq));
            if (fresh.length === 0) return prev;
            return [...fresh.reverse(), ...prev].slice(0, 500);
          });
        }
      } catch {
        // non-fatal poll failure
      }
    },
    [inspect, running, topicFilter],
  );

  // Reset state and load secondary resources when project or running state changes
  useEffect(() => {
    pollEpochRef.current += 1;
    lastSeqRef.current = 0;
    setSelectedMessage(null);
    setSelectedRetained(null);
    setSelectedClient(null);
    if (!running) {
      setMessages([]);
      setTopics([]);
      setRetained([]);
      setClients([]);
      setConnectedCount(0);
      return;
    }
    void loadTopics();
    void loadRetained();
    void loadClients();
  }, [project, running]); // eslint-disable-line react-hooks/exhaustive-deps

  // Initial load and reload from ring whenever project, running, or topicFilter changes
  useEffect(() => {
    if (!running) return;
    lastSeqRef.current = 0;
    void pollMessages(true, topicFilter);
  }, [project, topicFilter, running, pollMessages]);

  // Live polling loop
  useEffect(() => {
    if (!running || !streaming) return;
    const id = window.setInterval(() => {
      void pollMessages(false);
      void loadTopics();
      if (activeTab === "clients") {
        void loadClients();
      } else if (activeTab === "retained") {
        void loadRetained();
      }
    }, 1200);
    return () => window.clearInterval(id);
  }, [running, streaming, activeTab, pollMessages, loadTopics, loadClients, loadRetained]);

  // Refresh secondary tabs on tab switch
  useEffect(() => {
    if (!running) return;
    if (activeTab === "retained") void loadRetained();
    if (activeTab === "clients") void loadClients();
    if (activeTab === "stream") void loadTopics();
  }, [activeTab, running, loadRetained, loadClients, loadTopics]);

  useEffect(() => {
    if (dockLogRef.current) {
      dockLogRef.current.scrollTop = dockLogRef.current.scrollHeight;
    }
  }, [publishHistory, dockOpen]);

  const publishMessage = async (
    topic: string,
    payload: string,
    qos: number,
    retain: boolean,
    payloadB64?: string,
  ): Promise<boolean> => {
    const cleanTopic = topic.trim();
    if (!cleanTopic) {
      onToast(wt("toast.topicRequired"), true);
      return false;
    }
    if (cleanTopic.includes("+") || cleanTopic.includes("#")) {
      onToast(wt("toast.invalidTopic"), true);
      return false;
    }
    try {
      const params: Record<string, unknown> = {
        topic: cleanTopic,
        qos,
        retain,
      };
      if (payloadB64) {
        params.payload_b64 = payloadB64;
      } else {
        params.payload = payload;
      }
      const res = await inspect<MqttPublishResponse>("publish", params);
      setPublishHistory((prev) => [
        ...prev.slice(-40),
        {
          id: Date.now() + Math.random(),
          ts: formatClock(new Date().toISOString()),
          topic: cleanTopic,
          qos,
          retain,
          payload: payloadB64 ? wt("preview.binary", { size: formatBytes(res.size ?? 0) }) : payload,
          matched: res.matched_subscribers ?? 0,
        },
      ]);
      onToast(
        wt(retain ? "toast.publishedRetained" : "toast.published", {
          topic: cleanTopic,
          qos,
        }),
      );
      void pollMessages(false);
      void loadTopics();
      if (retain) void loadRetained();
      void onRefresh();
      return true;
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
      return false;
    }
  };

  const handlePublishDrawerSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setPublishing(true);
    try {
      const ok = await publishMessage(pubTopic, pubPayload, pubQoS, pubRetain);
      if (ok) setPublishOpen(false);
    } finally {
      setPublishing(false);
    }
  };

  const handleQuickPublishSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    await publishMessage(quickTopic, quickPayload, quickQoS, quickRetain);
  };

  const openPublishDrawerWith = (preset?: {
    topic: string;
    payload: string;
    qos: number;
    retain: boolean;
  }) => {
    if (preset) {
      setPubTopic(preset.topic);
      setPubPayload(preset.payload);
      setPubQoS(preset.qos);
      setPubRetain(preset.retain);
    }
    setPublishOpen(true);
  };

  const handleDeleteRetained = async (topic: string) => {
    try {
      await inspect("delete_retained", { topic });
      onToast(wt("toast.retainedDeleted", { topic }));
      if (selectedRetained?.topic === topic) {
        setSelectedRetained(null);
      }
      await loadRetained();
      await loadTopics();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleDisconnectClient = async (clientId: string) => {
    try {
      await inspect("disconnect_client", { client_id: clientId });
      onToast(wt("toast.clientDisconnected", { clientId }));
      if (selectedClient?.client_id === clientId) {
        setSelectedClient(null);
      }
      await loadClients();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleSeedDemo = async () => {
    setSeeding(true);
    try {
      const res = await inspect<MqttSeedResponse>("seed_demo");
      onToast(wt("toast.demoSeeded", { count: res.published }));
      lastSeqRef.current = 0;
      await Promise.all([
        pollMessages(true, topicFilter),
        loadTopics(),
        loadRetained(),
        onRefresh(),
      ]);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setSeeding(false);
    }
  };

  const applyTopicFilter = (next: string) => {
    const clean = next.trim() || "#";
    setTopicFilter(clean);
    setTopicFilterInput(clean);
  };

  // Build interactive topic tree + wildcard prefix channels for LiveStreamDeck left rail
  const channelItems = useMemo<BrowserItem[]>(() => {
    const totalMsgs = topics.reduce((acc, t) => acc + t.msg_count, 0);
    const items: BrowserItem[] = [
      {
        id: "#",
        label: wt("stream.allTopics"),
        badge: totalMsgs > 0 ? String(totalMsgs) : undefined,
      },
    ];

    const prefixCounts = new Map<string, number>();
    for (const t of topics) {
      const slash = t.topic.indexOf("/");
      if (slash > 0) {
        const prefix = `${t.topic.slice(0, slash)}/#`;
        prefixCounts.set(prefix, (prefixCounts.get(prefix) || 0) + Math.max(1, t.msg_count));
      }
    }

    const sortedPrefixes = Array.from(prefixCounts.entries()).sort(([a], [b]) =>
      a.localeCompare(b),
    );
    for (const [prefix, count] of sortedPrefixes) {
      items.push({
        id: prefix,
        label: prefix,
        badge: `${count}`,
      });
    }

    for (const t of topics) {
      items.push({
        id: t.topic,
        label: t.topic,
        badge: t.retained ? `RET · ${t.msg_count}` : String(t.msg_count),
      });
    }

    // If user typed a custom wildcard filter not already listed, pin it near top
    if (topicFilter && !items.some((it) => it.id === topicFilter)) {
      items.splice(1, 0, {
        id: topicFilter,
        label: topicFilter,
        badge: wt("stream.filterBadge"),
      });
    }

    return items;
  }, [topics, topicFilter, wt]);

  const filteredStreamEvents = useMemo<StreamEventRow[]>(() => {
    const q = payloadFilter.trim().toLowerCase();
    return messages
      .filter((m) => {
        if (!q) return true;
        return (
          m.topic.toLowerCase().includes(q) ||
          m.payload.toLowerCase().includes(q) ||
          m.client_id.toLowerCase().includes(q)
        );
      })
      .map((m) => ({
        id: String(m.seq),
        timestamp: formatClock(m.ts),
        source: m.topic,
        meta: `Q${m.qos}${m.retain ? " · RET" : ""}`,
        preview: compactPreview(
          m.payload,
          m.is_binary,
          m.size,
          (size) => wt("preview.binary", { size }),
          wt("preview.empty"),
        ),
      }));
  }, [messages, payloadFilter, wt]);

  const messageById = useMemo(() => {
    const map = new Map<string, MqttStreamMessage>();
    for (const m of messages) map.set(String(m.seq), m);
    return map;
  }, [messages]);

  const filteredRetained = useMemo(() => {
    const q = retainedFilter.trim().toLowerCase();
    if (!q) return retained;
    return retained.filter(
      (r) =>
        r.topic.toLowerCase().includes(q) ||
        r.payload.toLowerCase().includes(q) ||
        r.client_id.toLowerCase().includes(q),
    );
  }, [retained, retainedFilter]);

  const filteredClients = useMemo(() => {
    const q = clientFilter.trim().toLowerCase();
    if (!q) return clients;
    return clients.filter(
      (c) =>
        c.client_id.toLowerCase().includes(q) ||
        c.remote_addr.toLowerCase().includes(q) ||
        c.subscriptions.some((s) => s.filter.toLowerCase().includes(q)),
    );
  }, [clients, clientFilter]);

  const configuredUser = String(service.options?.username ?? "");
  const authCliFlags = configuredUser ? ` -u ${configuredUser} -P '<password>'` : "";

  const snippetCode = useMemo(() => {
    const host = service.host || "127.0.0.1";
    const port = service.port || 1883;
    const authOptsJs = configuredUser
      ? `,\n  username: "${configuredUser}",\n  password: "<password>"`
      : "";
    const authOptsPy = configuredUser
      ? `client.username_pw_set("${configuredUser}", "<password>")\n`
      : "";
    const authOptsGo = configuredUser
      ? `\topts.SetUsername("${configuredUser}")\n\topts.SetPassword("<password>")\n`
      : "";

    switch (snippetLang) {
      case "mosquitto":
        return `# Subscribe to all factory telemetry (wildcards + and #)
mosquitto_sub -h ${host} -p ${port}${authCliFlags} -t 'factory/+/temp' -v

# Publish a retained JSON sensor reading (QoS 1)
mosquitto_pub -h ${host} -p ${port}${authCliFlags} -t 'factory/line-a/temp' -q 1 -r \\
  -m '{"sensor":"T-104","celsius":68.4}'

# MQTT 5.0 shared subscription worker pool
mosquitto_sub -V mqttv5 -h ${host} -p ${port}${authCliFlags} -t '$share/workers/jobs/+' -v`;

      case "mqttjs":
        return `import mqtt from "mqtt";

// Native TCP (Node.js) or Browser WebSocket on the same port:
// TCP: mqtt://${host}:${port}
// WS:  ws://${host}:${port}/mqtt
const client = mqtt.connect("ws://${host}:${port}/mqtt", {
  protocolVersion: 5,
  clientId: "web-studio-" + Math.random().toString(16).slice(2, 8)${authOptsJs}
});

client.on("connect", () => {
  client.subscribe("factory/#", { qos: 1 });
  client.publish("factory/line-a/temp", JSON.stringify({ celsius: 69.2 }), { qos: 1, retain: true });
});

client.on("message", (topic, payload) => {
  console.log(topic, payload.toString());
});`;

      case "go":
        return `package main

import (
\t"fmt"
\tmqtt "github.com/eclipse/paho.mqtt.golang"
)

func main() {
\topts := mqtt.NewClientOptions().
\t\tAddBroker("tcp://${host}:${port}").
\t\tSetClientID("go-worker-1")
${authOptsGo}\tclient := mqtt.NewClient(opts)
\tif token := client.Connect(); token.Wait() && token.Error() != nil {
\t\tpanic(token.Error())
\t}
\tdefer client.Disconnect(250)

\tclient.Subscribe("factory/+/temp", 1, func(_ mqtt.Client, msg mqtt.Message) {
\t\tfmt.Printf("%s -> %s\\n", msg.Topic(), msg.Payload())
\t})
\tclient.Publish("factory/line-a/temp", 1, true, \`{"celsius":68.5}\`).Wait()
}`;

      case "python":
        return `import json
import paho.mqtt.client as mqtt

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="py-sensor-1", protocol=mqtt.MQTTv5)
${authOptsPy}client.connect("${host}", ${port}, keepalive=60)
client.subscribe("factory/+/temp", qos=1)
client.publish("factory/line-a/temp", json.dumps({"celsius": 68.4}), qos=1, retain=True)
client.loop_forever()`;
    }
  }, [service.host, service.port, configuredUser, authCliFlags, snippetLang]);

  const runtimeRows = useMemo(() => {
    const rows: Array<{ key: string; value: string }> = [
      { key: "protocol", value: service.meta.protocol },
      { key: "engine", value: service.meta.engine },
      { key: "tcp_endpoint", value: `mqtt://${service.host}:${service.port}` },
      { key: "ws_endpoint", value: `ws://${service.host}:${service.port}/mqtt` },
      { key: "data_dir", value: service.data_dir || "-" },
      { key: "uptime", value: formatDuration(service.metrics.uptime_seconds || 0) },
      { key: "error_count", value: String(service.metrics.error_count ?? 0) },
    ];
    for (const [k, v] of Object.entries(service.options ?? {})) {
      rows.push({
        key: `option.${k}`,
        value: k === "password" && v ? "••••••••" : String(v),
      });
    }
    for (const [k, v] of Object.entries(service.metrics.extra ?? {})) {
      rows.push({
        key: `metric.${k}`,
        value: typeof v === "object" ? JSON.stringify(v) : String(v),
      });
    }
    return rows;
  }, [service]);

  const lastPub = publishHistory[publishHistory.length - 1];

  const quickPublishBar = (compact: boolean) => (
    <form
      onSubmit={(e) => void handleQuickPublishSubmit(e)}
      className={`flex items-center gap-2 ${
        compact ? "w-full" : "px-3.5 py-2 border-t border-line bg-surface shrink-0"
      }`}
    >
      <span className="font-mono text-ok font-bold text-[11.5px] shrink-0">PUB</span>
      <input
        type="text"
        value={quickTopic}
        onChange={(e) => setQuickTopic(e.target.value)}
        placeholder={wt("dock.topicPlaceholder")}
        aria-label={wt("dock.topicAria")}
        className="field-input font-mono w-[170px] sm:w-[210px] h-6 !py-0 !px-2 text-[11.5px] shrink-0"
      />
      <input
        type="text"
        value={quickPayload}
        onChange={(e) => setQuickPayload(e.target.value)}
        placeholder={wt("dock.payloadPlaceholder")}
        aria-label={wt("dock.payloadAria")}
        className="flex-1 min-w-0 border-0 bg-transparent outline-none font-mono text-[12px] text-ink placeholder:text-faint"
      />
      <select
        aria-label={wt("dock.qosAria")}
        value={quickQoS}
        onChange={(e) => setQuickQoS(Number(e.target.value))}
        className="field-input font-mono h-6 !py-0 !px-1.5 text-[11px] shrink-0"
      >
        <option value={0}>QoS 0</option>
        <option value={1}>QoS 1</option>
        <option value={2}>QoS 2</option>
      </select>
      <label className="inline-flex items-center gap-1 text-[11px] font-mono text-muted cursor-pointer shrink-0 select-none">
        <input
          type="checkbox"
          checked={quickRetain}
          onChange={(e) => setQuickRetain(e.target.checked)}
          className="accent-[var(--accent)]"
        />
        <span>{wt("field.retainShort")}</span>
      </label>
      <Button type="submit" variant={compact ? "default" : "primary"} size="xs">
        <Send className="w-3 h-3" />
        <span>{wt("btn.send")}</span>
      </Button>
    </form>
  );

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          { id: "stream", label: wt("tab.stream"), badge: running ? messages.length : undefined },
          { id: "retained", label: wt("tab.retained"), badge: running ? retained.length : undefined },
          { id: "clients", label: wt("tab.clients"), badge: running ? connectedCount : undefined },
          { id: "runtime", label: t("common.quickStartRuntime") },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          const next = id as WorkbenchTab;
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "runtime"}
        contextSlot={
          activeTab === "stream" ? (
            <form
              onSubmit={(e) => {
                e.preventDefault();
                applyTopicFilter(topicFilterInput);
              }}
              className="flex items-center gap-1.5"
            >
              <input
                type="text"
                value={topicFilterInput}
                onChange={(e) => setTopicFilterInput(e.target.value)}
                onBlur={() => {
                  if (topicFilterInput.trim() !== topicFilter) {
                    applyTopicFilter(topicFilterInput);
                  }
                }}
                placeholder={wt("stream.topicFilterPlaceholder")}
                aria-label={wt("stream.topicFilterAria")}
                className="field-input font-mono h-7 w-[170px] sm:w-[215px] !py-0 !px-2 text-[12px] shadow-xs"
              />
            </form>
          ) : undefined
        }
        actions={
          <Button
            size="sm"
            variant="primary"
            disabled={!running}
            onClick={() => openPublishDrawerWith()}
          >
            <Send className="w-3.5 h-3.5" />
            <span>{wt("btn.publish")}</span>
          </Button>
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
        dock={{
          title: wt("dock.title"),
          summary: lastPub
            ? `${lastPub.topic} · Q${lastPub.qos}${lastPub.retain ? " · RET" : ""}`
            : undefined,
          open: dockOpen,
          onToggle: () => setDockOpen((o) => !o),
          collapsedBar: quickPublishBar(true),
          children: (
            <>
              <div
                ref={dockLogRef}
                className="flex-1 overflow-y-auto px-3.5 py-2.5 font-mono text-[12px] flex flex-col gap-1.5 min-h-0 tnum"
              >
                {publishHistory.length === 0 ? (
                  <div className="text-faint text-[12px]">{wt("dock.emptyHint")}</div>
                ) : (
                  publishHistory.map((entry) => (
                    <div key={entry.id} className="flex items-center gap-2 text-[11.5px]">
                      <span className="text-faint shrink-0">{entry.ts}</span>
                      <span className="px-1.5 py-0.5 rounded-[4px] bg-subtle border border-line text-muted text-[10px] shrink-0">
                        Q{entry.qos}
                        {entry.retain ? " · RET" : ""}
                      </span>
                      <span className="text-ink font-medium shrink-0">{entry.topic}</span>
                      <span className="text-muted truncate flex-1">{entry.payload}</span>
                      <span className="text-faint text-[10.5px] shrink-0">
                        {wt(entry.matched === 1 ? "dock.subCountOne" : "dock.subCountMany", {
                          count: entry.matched,
                        })}
                      </span>
                    </div>
                  ))
                )}
              </div>
              {quickPublishBar(false)}
            </>
          ),
        }}
      >
        {activeTab === "stream" && (
          <LiveStreamDeck
            channelTitle={wt("stream.channelTitle")}
            channels={channelItems}
            selectedChannel={topicFilter}
            onSelectChannel={(id) => applyTopicFilter(id)}
            streaming={streaming}
            onToggleStreaming={() => setStreaming((s) => !s)}
            filter={payloadFilter}
            onFilterChange={setPayloadFilter}
            onClear={() => setMessages([])}
            events={filteredStreamEvents}
            selectedEventId={selectedMessage ? String(selectedMessage.seq) : null}
            onSelectEvent={(ev) => {
              const found = messageById.get(ev.id);
              if (found) {
                setPayloadViewMode(found.is_binary ? "hex" : "formatted");
                setSelectedMessage(found);
              }
            }}
            streamActions={
              <>
                <Button size="sm" variant="subtle" onClick={() => void handleSeedDemo()}>
                  <Sparkles className="w-3 h-3" />
                  <span>{t("common.seedDemo")}</span>
                </Button>
                <IconButton
                  subtle
                  onClick={() => {
                    lastSeqRef.current = 0;
                    void pollMessages(true);
                    void loadTopics();
                  }}
                  title={wt("stream.reloadRing")}
                  aria-label={wt("stream.reloadRing")}
                >
                  <RefreshCw className="w-3.5 h-3.5" />
                </IconButton>
              </>
            }
            emptyText={
              messages.length === 0 ? wt("stream.emptyNoMessages") : wt("stream.emptyNoMatch")
            }
          />
        )}

        {activeTab === "retained" && (
          <ResourceTable
            title={wt("retained.title")}
            filter={retainedFilter}
            filterPlaceholder={wt("retained.filterPlaceholder")}
            onFilterChange={setRetainedFilter}
            summary={wt("retained.summary", {
              shown: filteredRetained.length,
              total: retained.length,
            })}
            actions={
              <>
                <Button size="sm" onClick={() => void handleSeedDemo()} disabled={seeding}>
                  <Sparkles className="w-3 h-3" />
                  <span>{t("common.seedDemo")}</span>
                </Button>
                <IconButton
                  subtle
                  onClick={() => void loadRetained()}
                  title={wt("retained.refresh")}
                  aria-label={wt("retained.refresh")}
                >
                  <RefreshCw className="w-3.5 h-3.5" />
                </IconButton>
              </>
            }
            columns={[
              {
                key: "topic",
                header: wt("col.topic"),
                render: (row) => (
                  <span className="text-ink font-medium inline-flex items-center gap-1.5">
                    <Pin className="w-3 h-3 text-muted shrink-0" />
                    <span className="break-all">{row.topic}</span>
                  </span>
                ),
              },
              {
                key: "qos",
                header: wt("col.qos"),
                width: "70px",
                render: (row) => (
                  <span className="text-[11px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
                    Q{row.qos}
                  </span>
                ),
              },
              {
                key: "size",
                header: wt("col.size"),
                width: "84px",
                align: "right",
                render: (row) => <span className="text-muted">{formatBytes(row.size)}</span>,
              },
              {
                key: "client_id",
                header: wt("col.publisher"),
                width: "140px",
                render: (row) => <span className="text-muted truncate">{row.client_id || "-"}</span>,
              },
              {
                key: "preview",
                header: wt("col.payloadPreview"),
                render: (row) => (
                  <span className="text-muted block max-w-[360px] truncate">
                    {compactPreview(
                      row.payload,
                      row.is_binary,
                      row.size,
                      (size) => wt("preview.binary", { size }),
                      wt("preview.empty"),
                    )}
                  </span>
                ),
              },
              {
                key: "updated",
                header: wt("col.updated"),
                width: "92px",
                align: "right",
                render: (row) => <span className="text-faint">{formatClock(row.updated_at)}</span>,
              },
              {
                key: "actions",
                header: "",
                width: "84px",
                align: "right",
                render: (row) => (
                  <Button
                    size="xs"
                    variant="danger"
                    onClick={(e) => {
                      e.stopPropagation();
                      void handleDeleteRetained(row.topic);
                    }}
                  >
                    <Trash2 className="w-3 h-3" />
                    <span>{t("common.clear")}</span>
                  </Button>
                ),
              },
            ]}
            rows={filteredRetained}
            rowKey={(row) => row.topic}
            selectedKey={selectedRetained?.topic ?? null}
            onRowClick={(row) => {
              setRetainedViewMode(row.is_binary ? "hex" : "formatted");
              setSelectedRetained(row);
            }}
            emptyText={wt("retained.empty")}
          />
        )}

        {activeTab === "clients" && (
          <ResourceTable
            title={wt("clients.title")}
            filter={clientFilter}
            filterPlaceholder={wt("clients.filterPlaceholder")}
            onFilterChange={setClientFilter}
            summary={wt("clients.summary", { online: connectedCount, total: clients.length })}
            actions={
              <IconButton
                subtle
                onClick={() => void loadClients()}
                title={wt("clients.refresh")}
                aria-label={wt("clients.refresh")}
              >
                <RefreshCw className="w-3.5 h-3.5" />
              </IconButton>
            }
            columns={[
              {
                key: "client_id",
                header: wt("col.clientId"),
                render: (row) => <span className="text-ink font-medium">{row.client_id}</span>,
              },
              {
                key: "status",
                header: wt("col.status"),
                width: "118px",
                render: (row) => (
                  <StatusPill
                    state={row.connected ? "running" : "neutral"}
                    label={row.connected ? wt("clients.statusOnline") : wt("clients.statusPersistent")}
                  />
                ),
              },
              {
                key: "proto",
                header: wt("col.protocol"),
                width: "110px",
                render: (row) => (
                  <span className="text-[11px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
                    {row.protocol_version} · {row.transport.toUpperCase()}
                  </span>
                ),
              },
              {
                key: "remote",
                header: wt("col.remoteAddr"),
                width: "160px",
                render: (row) => <span className="text-muted">{row.remote_addr || "-"}</span>,
              },
              {
                key: "keepalive",
                header: wt("col.keepAlive"),
                width: "92px",
                align: "right",
                render: (row) => (
                  <span className="text-muted">
                    {row.keep_alive ? `${row.keep_alive}s` : t("common.off")}
                  </span>
                ),
              },
              {
                key: "subs",
                header: wt("col.subs"),
                width: "76px",
                align: "right",
                render: (row) => (
                  <span className="text-ink font-medium">{row.subscription_count}</span>
                ),
              },
              {
                key: "duration",
                header: wt("col.connected"),
                width: "100px",
                align: "right",
                render: (row) => (
                  <span className="text-faint">
                    {row.connected
                      ? formatDuration(row.connected_seconds)
                      : wt("clients.offlineQueued", { count: row.offline_queue_len })}
                  </span>
                ),
              },
            ]}
            rows={filteredClients}
            rowKey={(row) => row.client_id}
            selectedKey={selectedClient?.client_id ?? null}
            onRowClick={(row) => setSelectedClient(row)}
            emptyText={wt("clients.empty", { addr: `${service.host}:${service.port}` })}
          />
        )}

        {activeTab === "runtime" && (
          <div className="flex-1 overflow-y-auto min-h-0">
            <div className="w-full max-w-[980px] mx-auto flex flex-col gap-4 pb-4">
              {/* Live Metrics */}
              <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{wt("metric.connectedClients")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {service.metrics.connections.toLocaleString()}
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
                  <div className="text-[11.5px] text-muted">{wt("metric.retainedMessages")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {service.metrics.item_count.toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{wt("metric.retainedStorage")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {formatBytes(service.metrics.storage_bytes)}
                  </div>
                </div>
              </div>

              {/* Quick Actions */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
                <div>
                  <div className="text-[13.5px] font-semibold text-ink">
                    {wt("quickstart.actionsTitle")}
                  </div>
                  <div className="text-[12px] text-muted mt-0.5">
                    {wt("quickstart.actionsDesc")}
                  </div>
                </div>
                <div className="flex items-center gap-2">
                  <Button
                    size="sm"
                    variant="primary"
                    disabled={!running || seeding}
                    onClick={() => void handleSeedDemo()}
                  >
                    <Sparkles className="w-3.5 h-3.5" />
                    <span>{seeding ? wt("btn.seeding") : wt("btn.seedTelemetry")}</span>
                  </Button>
                  <Button size="sm" disabled={!running} onClick={() => openPublishDrawerWith()}>
                    <Send className="w-3.5 h-3.5" />
                    <span>{wt("btn.publishMessage")}</span>
                  </Button>
                </div>
              </div>

              {/* Client SDK & CLI Snippets */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
                <div className="flex items-center justify-between gap-2 flex-wrap">
                  <div className="flex items-center gap-2">
                    <PlugZap className="w-4 h-4 text-muted" />
                    <span className="text-[13.5px] font-semibold text-ink">
                      {wt("quickstart.connectTitle")}
                    </span>
                  </div>
                  <SegmentedTabs
                    items={[
                      { id: "mosquitto", label: "mosquitto CLI" },
                      { id: "mqttjs", label: "mqtt.js (TCP / WS)" },
                      { id: "go", label: "Go (Paho)" },
                      { id: "python", label: "Python (Paho)" },
                    ]}
                    value={snippetLang}
                    onChange={(id) => setSnippetLang(id as SnippetLang)}
                  />
                </div>
                <JsonCodeBlock
                  label={
                    snippetLang === "mosquitto"
                      ? "SHELL"
                      : snippetLang === "mqttjs"
                        ? "TYPESCRIPT / NODE / BROWSER"
                        : snippetLang === "go"
                          ? "GO"
                          : "PYTHON"
                  }
                  value={snippetCode}
                  onCopy={onCopy}
                />
              </div>

              <KeyValueTable
                keyHeader={wt("runtime.property")}
                valueHeader={t("common.value")}
                rows={runtimeRows}
              />
            </div>
          </div>
        )}
      </WorkbenchShell>

      {/* SlideDrawer 1: Live Stream Message Inspector */}
      <SlideDrawer
        open={selectedMessage !== null}
        title={selectedMessage ? selectedMessage.topic : wt("drawer.messageTitle")}
        subtitle={
          selectedMessage
            ? `seq #${selectedMessage.seq} · QoS ${selectedMessage.qos}${selectedMessage.retain ? ` · ${wt("drawer.retainedTag")}` : ""} · ${formatBytes(selectedMessage.size)}`
            : undefined
        }
        size="lg"
        onClose={() => setSelectedMessage(null)}
        headerActions={
          selectedMessage && (
            <IconButton
              subtle
              onClick={() => onCopy(selectedMessage.topic)}
              title={wt("drawer.copyTopic")}
              aria-label={wt("drawer.copyTopic")}
            >
              <Copy className="w-3.5 h-3.5" />
            </IconButton>
          )
        }
        footer={
          selectedMessage && (
            <>
              {!selectedMessage.is_binary && (
                <Button
                  onClick={() => {
                    const m = selectedMessage;
                    setSelectedMessage(null);
                    openPublishDrawerWith({
                      topic: m.topic,
                      payload: m.payload,
                      qos: m.qos,
                      retain: m.retain,
                    });
                  }}
                >
                  {wt("btn.editRepublish")}
                </Button>
              )}
              <Button
                variant="primary"
                onClick={() => {
                  void publishMessage(
                    selectedMessage.topic,
                    selectedMessage.payload,
                    selectedMessage.qos,
                    selectedMessage.retain,
                    selectedMessage.is_binary ? selectedMessage.payload_b64 : undefined,
                  );
                }}
              >
                <Repeat2 className="w-3.5 h-3.5" />
                <span>
                  {selectedMessage.is_binary ? wt("btn.republishBinary") : wt("btn.republish")}
                </span>
              </Button>
            </>
          )
        }
      >
        {selectedMessage && (
          <div className="flex flex-col gap-4">
            <KeyValueTable
              keyHeader={wt("drawer.envelope")}
              valueHeader={t("common.value")}
              rows={[
                { key: "topic", value: selectedMessage.topic },
                { key: "qos", value: `QoS ${selectedMessage.qos}` },
                { key: "retain", value: selectedMessage.retain ? "true" : "false" },
                { key: "client_id", value: selectedMessage.client_id || "-" },
                { key: "size", value: formatBytes(selectedMessage.size) },
                { key: "timestamp", value: selectedMessage.ts },
                ...(selectedMessage.content_type
                  ? [{ key: "content_type", value: selectedMessage.content_type }]
                  : []),
              ]}
            />

            <div className="flex items-center justify-between gap-2">
              <span className="text-[12px] font-semibold text-ink">{wt("drawer.payload")}</span>
              <SegmentedTabs
                items={[
                  { id: "formatted", label: "JSON / UTF-8" },
                  { id: "hex", label: "Hex" },
                ]}
                value={payloadViewMode}
                onChange={(id) => setPayloadViewMode(id as "formatted" | "hex")}
              />
            </div>

            {payloadViewMode === "formatted" ? (
              <JsonCodeBlock
                value={selectedMessage.payload}
                onCopy={onCopy}
                maxHeight="max-h-[340px]"
              />
            ) : (
              <JsonCodeBlock
                label={`HEX · ${formatBytes(selectedMessage.size)}`}
                value={formatHexDump(
                  selectedMessage.payload_b64,
                  selectedMessage.payload,
                  wt("payload.emptyHex"),
                )}
                onCopy={onCopy}
                maxHeight="max-h-[340px]"
              />
            )}
          </div>
        )}
      </SlideDrawer>

      {/* SlideDrawer 2: Retained Message Inspector */}
      <SlideDrawer
        open={selectedRetained !== null}
        title={selectedRetained ? selectedRetained.topic : wt("drawer.retainedTitle")}
        subtitle={
          selectedRetained
            ? `${wt("drawer.retainedTag")} · QoS ${selectedRetained.qos} · ${formatBytes(selectedRetained.size)}`
            : undefined
        }
        size="lg"
        onClose={() => setSelectedRetained(null)}
        footer={
          selectedRetained && (
            <>
              <Button
                variant="danger"
                onClick={() => void handleDeleteRetained(selectedRetained.topic)}
              >
                <Trash2 className="w-3.5 h-3.5" />
                <span>{wt("btn.deleteRetained")}</span>
              </Button>
              {selectedRetained.is_binary ? (
                <Button
                  variant="primary"
                  onClick={() => {
                    void publishMessage(
                      selectedRetained.topic,
                      selectedRetained.payload,
                      selectedRetained.qos,
                      true,
                      selectedRetained.payload_b64,
                    );
                  }}
                >
                  <Repeat2 className="w-3.5 h-3.5" />
                  <span>{wt("btn.republishBinary")}</span>
                </Button>
              ) : (
                <Button
                  variant="primary"
                  onClick={() => {
                    const r = selectedRetained;
                    setSelectedRetained(null);
                    openPublishDrawerWith({
                      topic: r.topic,
                      payload: r.payload,
                      qos: r.qos,
                      retain: true,
                    });
                  }}
                >
                  <Repeat2 className="w-3.5 h-3.5" />
                  <span>{wt("btn.updateRepublish")}</span>
                </Button>
              )}
            </>
          )
        }
      >
        {selectedRetained && (
          <div className="flex flex-col gap-4">
            <KeyValueTable
              keyHeader={wt("drawer.metadata")}
              valueHeader={t("common.value")}
              rows={[
                { key: "topic", value: selectedRetained.topic },
                { key: "qos", value: `QoS ${selectedRetained.qos}` },
                { key: "client_id", value: selectedRetained.client_id || "-" },
                { key: "size", value: formatBytes(selectedRetained.size) },
                { key: "updated_at", value: selectedRetained.updated_at },
                ...(selectedRetained.content_type
                  ? [{ key: "content_type", value: selectedRetained.content_type }]
                  : []),
              ]}
            />
            <div className="flex items-center justify-between gap-2">
              <span className="text-[12px] font-semibold text-ink">{wt("drawer.payload")}</span>
              <SegmentedTabs
                items={[
                  { id: "formatted", label: "JSON / UTF-8" },
                  { id: "hex", label: "Hex" },
                ]}
                value={retainedViewMode}
                onChange={(id) => setRetainedViewMode(id as "formatted" | "hex")}
              />
            </div>
            {retainedViewMode === "formatted" ? (
              <JsonCodeBlock
                value={selectedRetained.payload}
                onCopy={onCopy}
                maxHeight="max-h-[340px]"
              />
            ) : (
              <JsonCodeBlock
                label={`HEX · ${formatBytes(selectedRetained.size)}`}
                value={formatHexDump(
                  selectedRetained.payload_b64,
                  selectedRetained.payload,
                  wt("payload.emptyHex"),
                )}
                onCopy={onCopy}
                maxHeight="max-h-[340px]"
              />
            )}
          </div>
        )}
      </SlideDrawer>

      {/* SlideDrawer 3: Client Session & Subscriptions Inspector */}
      <SlideDrawer
        open={selectedClient !== null}
        title={selectedClient ? selectedClient.client_id : wt("drawer.clientTitle")}
        subtitle={
          selectedClient
            ? `${selectedClient.protocol_version} · ${selectedClient.transport.toUpperCase()} · ${selectedClient.connected ? wt("clients.statusOnline") : wt("clients.statusPersistentOffline")}`
            : undefined
        }
        size="md"
        onClose={() => setSelectedClient(null)}
        footer={
          selectedClient && (
            <>
              <Button onClick={() => setSelectedClient(null)}>{t("common.close")}</Button>
              <Button
                variant="danger"
                onClick={() => void handleDisconnectClient(selectedClient.client_id)}
              >
                <UserX className="w-3.5 h-3.5" />
                <span>
                  {selectedClient.connected ? wt("btn.disconnectClient") : wt("btn.purgeSession")}
                </span>
              </Button>
            </>
          )
        }
      >
        {selectedClient && (
          <div className="flex flex-col gap-4">
            <KeyValueTable
              keyHeader={wt("drawer.sessionProperty")}
              valueHeader={t("common.value")}
              rows={[
                { key: "client_id", value: selectedClient.client_id },
                {
                  key: "status",
                  value: selectedClient.connected
                    ? wt("clients.statusConnected")
                    : wt("clients.statusOfflinePersistent"),
                },
                { key: "protocol", value: selectedClient.protocol_version },
                { key: "transport", value: selectedClient.transport.toUpperCase() },
                { key: "remote_addr", value: selectedClient.remote_addr || "-" },
                { key: "keep_alive", value: `${selectedClient.keep_alive}s` },
                { key: "clean_start", value: selectedClient.clean_start ? "true" : "false" },
                { key: "offline_queue", value: String(selectedClient.offline_queue_len) },
                { key: "last_active", value: selectedClient.last_active },
                ...(selectedClient.username
                  ? [{ key: "username", value: selectedClient.username }]
                  : []),
              ]}
            />

            <div className="flex flex-col gap-2">
              <span className="text-[12px] font-semibold text-ink">
                {wt("drawer.subsCount", { count: selectedClient.subscriptions.length })}
              </span>
              <StructuredTable
                columns={[
                  {
                    key: "filter",
                    header: wt("col.topicFilter"),
                    render: (s) => <span className="text-ink break-all">{s.filter}</span>,
                  },
                  {
                    key: "qos",
                    header: wt("col.maxQos"),
                    width: "84px",
                    align: "right",
                    render: (s) => <span className="text-muted">QoS {s.qos}</span>,
                  },
                ]}
                rows={selectedClient.subscriptions}
                rowKey={(s) => s.filter}
                emptyText={wt("clients.noSubs")}
              />
            </div>
          </div>
        )}
      </SlideDrawer>

      {/* SlideDrawer 4: Publish Message Form */}
      <SlideDrawer
        open={publishOpen}
        title={wt("drawer.publishTitle")}
        subtitle={`mqtt://${service.host}:${service.port}`}
        onClose={() => setPublishOpen(false)}
        footer={
          <>
            <Button onClick={() => setPublishOpen(false)}>{t("common.cancel")}</Button>
            <Button
              type="submit"
              form="mqtt-publish-form"
              variant="primary"
              disabled={publishing}
            >
              <Send className="w-3.5 h-3.5" />
              <span>{publishing ? wt("btn.publishing") : wt("btn.publish")}</span>
            </Button>
          </>
        }
      >
        <form
          id="mqtt-publish-form"
          onSubmit={(e) => void handlePublishDrawerSubmit(e)}
          className="flex flex-col gap-4"
        >
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("field.topic")}</span>
            <input
              autoFocus
              type="text"
              required
              placeholder="factory/line-a/temp"
              value={pubTopic}
              onChange={(e) => setPubTopic(e.target.value)}
              className="field-input font-mono"
            />
          </label>

          <div className="flex items-center justify-between gap-3 flex-wrap">
            <div className="flex flex-col gap-1">
              <span className="text-[12px] font-medium text-muted">{wt("field.qosLevel")}</span>
              <SegmentedTabs
                items={[
                  { id: "0", label: "QoS 0" },
                  { id: "1", label: "QoS 1" },
                  { id: "2", label: "QoS 2" },
                ]}
                value={String(pubQoS)}
                onChange={(id) => setPubQoS(Number(id))}
              />
            </div>

            <label className="inline-flex items-center gap-2 text-[12.5px] font-medium text-ink cursor-pointer mt-4 select-none">
              <input
                type="checkbox"
                checked={pubRetain}
                onChange={(e) => setPubRetain(e.target.checked)}
                className="accent-[var(--accent)] w-3.5 h-3.5"
              />
              <span>{wt("field.retainMessage")}</span>
            </label>
          </div>

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("field.payloadLabel")}</span>
            <textarea
              rows={9}
              placeholder='{"sensor":"T-104","celsius":68.4}'
              value={pubPayload}
              onChange={(e) => setPubPayload(e.target.value)}
              className="field-input font-mono leading-relaxed"
            />
          </label>
        </form>
      </SlideDrawer>
    </>
  );
}
