import { useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import {
  Copy,
  Eraser,
  Link2,
  Plus,
  RefreshCw,
  Send,
  Sparkles,
  Trash2,
  Unlink,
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
import type { WorkbenchProps } from "@/workbenches/registry";

interface RabbitOverview {
  exchanges: number;
  queues: number;
  bindings: number;
  connections: number;
  consumers: number;
  ready: number;
  unacked: number;
  total_messages: number;
  storage_bytes: number;
  published_total: number;
  delivered_total: number;
  acked_total: number;
  nacked_total: number;
  dlx_total: number;
  vhost: string;
  username: string;
  auth_enabled: boolean;
  amqp_url: string;
  uptime_seconds: number;
}

interface ExchangeInfo {
  name: string;
  type: string;
  durable: boolean;
  auto_delete: boolean;
  internal: boolean;
  built_in: boolean;
  bindings: number;
  arguments?: Record<string, unknown>;
}

interface QueueInfo {
  name: string;
  durable: boolean;
  exclusive: boolean;
  auto_delete: boolean;
  ready: number;
  unacked: number;
  total: number;
  consumers: number;
  dlx?: string;
  dlx_routing_key?: string;
  message_ttl_ms?: number;
  arguments?: Record<string, unknown>;
}

interface BindingInfo {
  exchange: string;
  queue: string;
  routing_key: string;
  arguments?: Record<string, unknown>;
}

interface BasicProperties {
  content_type?: string;
  content_encoding?: string;
  headers?: Record<string, unknown>;
  delivery_mode?: number;
  priority?: number;
  correlation_id?: string;
  reply_to?: string;
  expiration?: string;
  message_id?: string;
  timestamp?: number;
  type?: string;
  user_id?: string;
  app_id?: string;
}

interface PeekMessage {
  id: number;
  exchange: string;
  routing_key: string;
  payload: string;
  payload_b64: string;
  size: number;
  is_binary: boolean;
  redelivered: boolean;
  enqueued_at: number;
  expires_at?: number;
  properties: BasicProperties;
}

interface ActivityEvent {
  seq: number;
  timestamp: number;
  event: string;
  exchange: string;
  routing_key: string;
  queue?: string;
  payload: string;
  size: number;
  is_binary: boolean;
  content_type?: string;
  delivery_mode?: number;
  headers?: Record<string, unknown>;
  client?: string;
}

interface ConnectionInfo {
  id: number;
  remote_addr: string;
  username: string;
  vhost: string;
  client_product?: string;
  channels: number;
  consumers: number;
  heartbeat_sec: number;
  connected_at: string;
}

interface HeaderDraft {
  id: number;
  key: string;
  value: string;
}

interface QuickPublishLog {
  id: string;
  time: string;
  exchange: string;
  routingKey: string;
  routed: number;
  payload: string;
}

type AmqpTab = "queues" | "exchanges" | "publish" | "quickstart";
type SnippetLang = "go" | "python" | "node" | "spring";

function displayExchangeName(name: string): string {
  return name === "" ? "(AMQP default)" : name;
}

function sampleRoutingKeyForPattern(pattern: string): string {
  const trimmed = pattern.trim();
  if (!trimmed) return "";
  return trimmed
    .split(".")
    .map((seg, idx) => {
      if (seg === "#") return idx === 0 ? "demo.event" : "sample";
      if (seg === "*") return idx === 0 ? "demo" : "us";
      return seg;
    })
    .join(".");
}

function pickDefaultPublishTarget(
  exchanges: ExchangeInfo[],
  queues: QueueInfo[],
  bindings: BindingInfo[],
): { exchange: string; routingKey: string } {
  const isDlx = (name: string) => /(^|[._-])(dlx|dlq|dead)/i.test(name);
  const nonDlxBinding = bindings.find((b) => b.exchange !== "" && !isDlx(b.exchange));
  if (nonDlxBinding) {
    return {
      exchange: nonDlxBinding.exchange,
      routingKey: sampleRoutingKeyForPattern(nonDlxBinding.routing_key),
    };
  }
  const anyBinding = bindings.find((b) => b.exchange !== "");
  if (anyBinding) {
    return {
      exchange: anyBinding.exchange,
      routingKey: sampleRoutingKeyForPattern(anyBinding.routing_key),
    };
  }
  if (queues.length > 0) {
    return { exchange: "", routingKey: queues[0].name };
  }
  const nonDlxCustom = exchanges.find((e) => !e.built_in && !isDlx(e.name));
  if (nonDlxCustom) {
    return { exchange: nonDlxCustom.name, routingKey: "demo.event" };
  }
  return { exchange: "", routingKey: "" };
}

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

export default function RabbitMQWorkbench({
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
  const resolveTab = (t?: string): AmqpTab => {
    if (t === "exchanges") return "exchanges";
    if (t === "publish") return "publish";
    if (t === "quickstart" || t === "runtime") return "quickstart";
    return "queues";
  };

  const [activeTab, setActiveTab] = useState<AmqpTab>(() => resolveTab(initialTab));
  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);

  // Core data
  const [overview, setOverview] = useState<RabbitOverview | null>(null);
  const [queues, setQueues] = useState<QueueInfo[]>([]);
  const [exchanges, setExchanges] = useState<ExchangeInfo[]>([]);
  const [bindings, setBindings] = useState<BindingInfo[]>([]);
  const [connections, setConnections] = useState<ConnectionInfo[]>([]);
  const [activity, setActivity] = useState<ActivityEvent[]>([]);

  // Filters
  const [queueFilter, setQueueFilter] = useState("");
  const [exchangeFilter, setExchangeFilter] = useState("");

  // Selected Queue Drawer + Peek
  const [selectedQueue, setSelectedQueue] = useState<QueueInfo | null>(null);
  const [peekMessages, setPeekMessages] = useState<PeekMessage[]>([]);
  const [peekLoading, setPeekLoading] = useState(false);
  const [selectedPeekId, setSelectedPeekId] = useState<number | null>(null);
  const [qBindExchange, setQBindExchange] = useState("amq.topic");
  const [qBindRK, setQBindRK] = useState("");
  const [confirmDeleteQueue, setConfirmDeleteQueue] = useState<string | null>(null);
  const [deletingQueue, setDeletingQueue] = useState(false);

  // Selected Exchange Drawer
  const [selectedExchange, setSelectedExchange] = useState<ExchangeInfo | null>(null);
  const [exBindQueue, setExBindQueue] = useState("");
  const [exBindRK, setExBindRK] = useState("");
  const [confirmDeleteExchange, setConfirmDeleteExchange] = useState<string | null>(null);
  const [deletingExchange, setDeletingExchange] = useState(false);

  // Create Queue Drawer
  const [newQueueOpen, setNewQueueOpen] = useState(false);
  const [nqName, setNqName] = useState("");
  const [nqDurable, setNqDurable] = useState(true);
  const [nqAutoDelete, setNqAutoDelete] = useState(false);
  const [nqDlx, setNqDlx] = useState("");
  const [nqDlxRK, setNqDlxRK] = useState("");
  const [nqTtl, setNqTtl] = useState("");
  const [creatingQueue, setCreatingQueue] = useState(false);

  // Create Exchange Drawer
  const [newExchangeOpen, setNewExchangeOpen] = useState(false);
  const [neName, setNeName] = useState("");
  const [neType, setNeType] = useState<"direct" | "fanout" | "topic" | "headers">("topic");
  const [neDurable, setNeDurable] = useState(true);
  const [neAutoDelete, setNeAutoDelete] = useState(false);
  const [creatingExchange, setCreatingExchange] = useState(false);

  // Add Binding Drawer
  const [newBindingOpen, setNewBindingOpen] = useState(false);
  const [nbExchange, setNbExchange] = useState("amq.topic");
  const [nbQueue, setNbQueue] = useState("");
  const [nbRoutingKey, setNbRoutingKey] = useState("");
  const [nbMatchMode, setNbMatchMode] = useState<"all" | "any">("all");
  const [nbHeaders, setNbHeaders] = useState<HeaderDraft[]>([]);
  const [creatingBinding, setCreatingBinding] = useState(false);

  // Publish Tab + Activity LiveStreamDeck
  const [pubExchange, setPubExchange] = useState("");
  const [pubRoutingKey, setPubRoutingKey] = useState("");
  const pubInitializedRef = useRef(false);
  const [pubDeliveryMode, setPubDeliveryMode] = useState<1 | 2>(2);
  const [pubContentType, setPubContentType] = useState("application/json");
  const [pubExpiration, setPubExpiration] = useState("");
  const [pubPayload, setPubPayload] = useState('{\n  "event": "order.created",\n  "amount": 99.50\n}');
  const [pubHeaders, setPubHeaders] = useState<HeaderDraft[]>([
    { id: 1, key: "source", value: "midbox-console" },
  ]);
  const [publishing, setPublishing] = useState(false);

  const [activityChannel, setActivityChannel] = useState<string | null>("__all__");
  const [activityStreaming, setActivityStreaming] = useState(true);
  const [activityFilter, setActivityFilter] = useState("");
  const [clearedActivitySeq, setClearedActivitySeq] = useState(0);
  const [selectedActivity, setSelectedActivity] = useState<ActivityEvent | null>(null);

  // Quick Start
  const [snippetLang, setSnippetLang] = useState<SnippetLang>("go");
  const [seeding, setSeeding] = useState(false);

  // Bottom Dock Quick Publish
  const [dockOpen, setDockOpen] = useState(false);
  const [qpExchange, setQpExchange] = useState("");
  const [qpRoutingKey, setQpRoutingKey] = useState("");
  const [qpPayload, setQpPayload] = useState("");
  const [qpLog, setQpLog] = useState<QuickPublishLog[]>([]);
  const qpLogRef = useRef<HTMLDivElement | null>(null);

  const running = service.state === "running";
  const brokerAddr = `${service.host}:${service.port}`;
  const username = String(service.options?.username ?? overview?.username ?? "guest");
  const password = String(service.options?.password ?? "guest");
  const vhost = String(service.options?.vhost ?? overview?.vhost ?? "/");
  const amqpUrl =
    overview?.amqp_url ||
    `amqp://${username}:${password}@${brokerAddr}${vhost === "/" ? "/" : `/${vhost.replace(/^\/+/, "")}`}`;

  const inspect = useCallback(
    <T,>(action: string, params: Record<string, unknown> = {}) =>
      api.inspectService<T>(project, "rabbitmq", action, params),
    [project],
  );

  const loadAll = useCallback(async () => {
    if (!running) return;
    try {
      const [ov, exRes, qRes, bRes, cRes, actRes] = await Promise.all([
        inspect<RabbitOverview>("overview"),
        inspect<{ exchanges: ExchangeInfo[] }>("exchanges"),
        inspect<{ queues: QueueInfo[] }>("queues"),
        inspect<{ bindings: BindingInfo[] }>("bindings"),
        inspect<{ connections: ConnectionInfo[] }>("connections"),
        inspect<{ events: ActivityEvent[] }>("activity", { limit: 150 }),
      ]);
      const qList = qRes.queues || [];
      const exList = exRes.exchanges || [];
      const bList = bRes.bindings || [];
      setOverview(ov);
      setExchanges(exList);
      setQueues(qList);
      setBindings(bList);
      setConnections(cRes.connections || []);
      setActivity(actRes.events || []);

      setSelectedQueue((prev) => (prev ? qList.find((q) => q.name === prev.name) ?? null : null));
      setSelectedExchange((prev) =>
        prev ? exList.find((e) => e.name === prev.name) ?? null : null,
      );
      const suggested = pickDefaultPublishTarget(exList, qList, bList);
      if (!pubInitializedRef.current) {
        pubInitializedRef.current = true;
        setPubExchange(suggested.exchange);
        setPubRoutingKey(suggested.routingKey);
        setQpExchange(suggested.exchange);
        setQpRoutingKey(suggested.routingKey);
      } else {
        setPubExchange((prev) => (exList.some((e) => e.name === prev) ? prev : suggested.exchange));
        setQpExchange((prev) => (exList.some((e) => e.name === prev) ? prev : suggested.exchange));
      }
      setNbQueue((prev) => (prev && qList.some((q) => q.name === prev) ? prev : qList[0]?.name || ""));
      setExBindQueue((prev) =>
        prev && qList.some((q) => q.name === prev) ? prev : qList[0]?.name || "",
      );
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, onToast, running]);

  const loadPeek = useCallback(
    async (queueName: string) => {
      if (!running || !queueName) return;
      setPeekLoading(true);
      try {
        const res = await inspect<{ messages: PeekMessage[] }>("peek", {
          queue: queueName,
          limit: 30,
        });
        setPeekMessages(res.messages || []);
      } catch (err) {
        onToast(err instanceof Error ? err.message : String(err), true);
      } finally {
        setPeekLoading(false);
      }
    },
    [inspect, onToast, running],
  );

  // Initial load on project / running state change
  useEffect(() => {
    pubInitializedRef.current = false;
    setSelectedQueue(null);
    setSelectedExchange(null);
    setSelectedActivity(null);
    setPeekMessages([]);
    if (running) {
      void loadAll();
    } else {
      setOverview(null);
      setQueues([]);
      setExchanges([]);
      setBindings([]);
      setConnections([]);
      setActivity([]);
    }
  }, [project, running]); // eslint-disable-line react-hooks/exhaustive-deps

  // Auto-poll activity & overview when running
  useEffect(() => {
    if (!running) return;
    if (activeTab === "publish" && !activityStreaming) return;
    const interval = activeTab === "publish" ? 1500 : 3000;
    const id = window.setInterval(() => {
      void loadAll();
    }, interval);
    return () => window.clearInterval(id);
  }, [activeTab, activityStreaming, loadAll, running]);

  useEffect(() => {
    if (qpLogRef.current) {
      qpLogRef.current.scrollTop = qpLogRef.current.scrollHeight;
    }
  }, [qpLog, dockOpen]);

  const openQueueDrawer = (q: QueueInfo) => {
    setSelectedQueue(q);
    setSelectedPeekId(null);
    setQBindRK(q.name);
    void loadPeek(q.name);
  };

  const openExchangeDrawer = (ex: ExchangeInfo) => {
    setSelectedExchange(ex);
    setExBindRK("");
  };

  const handleSeedDemo = async () => {
    setSeeding(true);
    try {
      await inspect("seed_demo");
      pubInitializedRef.current = false;
      onToast("Seeded demo RabbitMQ exchanges, queues, bindings & messages");
      await onRefresh();
      await loadAll();
      setActiveTab("queues");
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setSeeding(false);
    }
  };

  const handleCreateQueue = async (e: React.FormEvent) => {
    e.preventDefault();
    setCreatingQueue(true);
    try {
      const params: Record<string, unknown> = {
        name: nqName.trim(),
        durable: nqDurable,
        auto_delete: nqAutoDelete,
      };
      if (nqDlx.trim()) params.dlx = nqDlx.trim();
      if (nqDlxRK.trim()) params.dlx_routing_key = nqDlxRK.trim();
      if (nqTtl.trim() && Number(nqTtl) > 0) params.message_ttl_ms = Number(nqTtl);

      const res = await inspect<{ name: string }>("declare_queue", params);
      setNewQueueOpen(false);
      setNqName("");
      setNqDlx("");
      setNqDlxRK("");
      setNqTtl("");
      onToast(`Declared queue ${res.name}`);
      await loadAll();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setCreatingQueue(false);
    }
  };

  const handleCreateExchange = async (e: React.FormEvent) => {
    e.preventDefault();
    const name = neName.trim();
    if (!name) return;
    setCreatingExchange(true);
    try {
      await inspect("declare_exchange", {
        name,
        type: neType,
        durable: neDurable,
        auto_delete: neAutoDelete,
      });
      setNewExchangeOpen(false);
      setNeName("");
      onToast(`Declared ${neType} exchange ${name}`);
      await loadAll();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setCreatingExchange(false);
    }
  };

  const handleBindQueue = async (
    exchange: string,
    queue: string,
    routingKey: string,
    args?: Record<string, unknown>,
  ) => {
    if (!exchange || !queue) {
      onToast("Select both exchange and queue", true);
      return;
    }
    try {
      await inspect("bind_queue", {
        exchange,
        queue,
        routing_key: routingKey,
        arguments: args,
      });
      onToast(`Bound ${queue} <- ${exchange} (${routingKey || "*"})`);
      await loadAll();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleCreateBindingSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setCreatingBinding(true);
    try {
      const targetEx = exchanges.find((x) => x.name === nbExchange);
      let args: Record<string, unknown> | undefined;
      if (targetEx?.type === "headers") {
        args = { "x-match": nbMatchMode };
        for (const h of nbHeaders) {
          const k = h.key.trim();
          if (k) args[k] = h.value;
        }
      }
      await handleBindQueue(nbExchange, nbQueue, nbRoutingKey, args);
      setNewBindingOpen(false);
      setNbRoutingKey("");
      setNbHeaders([]);
    } finally {
      setCreatingBinding(false);
    }
  };

  const handleUnbindQueue = async (b: BindingInfo) => {
    try {
      await inspect("unbind_queue", {
        exchange: b.exchange,
        queue: b.queue,
        routing_key: b.routing_key,
        arguments: b.arguments,
      });
      onToast(`Unbound ${b.queue} from ${b.exchange}`);
      await loadAll();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handlePurgeQueue = async (queueName: string) => {
    try {
      const res = await inspect<{ purged: number }>("purge_queue", { name: queueName });
      onToast(`Purged ${res.purged} message(s) from ${queueName}`);
      await loadAll();
      if (selectedQueue?.name === queueName) {
        await loadPeek(queueName);
      }
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleDeleteQueue = async (queueName: string) => {
    setDeletingQueue(true);
    try {
      await inspect("delete_queue", { name: queueName });
      onToast(`Deleted queue ${queueName}`);
      setConfirmDeleteQueue(null);
      if (selectedQueue?.name === queueName) {
        setSelectedQueue(null);
        setPeekMessages([]);
      }
      await loadAll();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setDeletingQueue(false);
    }
  };

  const handleDeleteExchange = async (exName: string) => {
    setDeletingExchange(true);
    try {
      await inspect("delete_exchange", { name: exName });
      onToast(`Deleted exchange ${exName}`);
      setConfirmDeleteExchange(null);
      if (selectedExchange?.name === exName) {
        setSelectedExchange(null);
      }
      await loadAll();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setDeletingExchange(false);
    }
  };

  const handlePublishSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setPublishing(true);
    try {
      const headers: Record<string, string> = {};
      for (const h of pubHeaders) {
        const k = h.key.trim();
        if (k) headers[k] = h.value;
      }
      const res = await inspect<{ routed_queues: number }>("publish", {
        exchange: pubExchange,
        routing_key: pubRoutingKey,
        payload: pubPayload,
        delivery_mode: pubDeliveryMode,
        content_type: pubContentType.trim() || "application/json",
        expiration: pubExpiration.trim(),
        headers: Object.keys(headers).length > 0 ? headers : undefined,
      });
      onToast(
        res.routed_queues > 0
          ? `Published to ${displayExchangeName(pubExchange)} -> ${res.routed_queues} queue(s)`
          : `Published to ${displayExchangeName(pubExchange)} (unrouted: 0 queues matched)`,
        res.routed_queues === 0,
      );
      await loadAll();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setPublishing(false);
    }
  };

  const handleQuickPublish = async (e: React.FormEvent) => {
    e.preventDefault();
    const payload = qpPayload.trim();
    if (!payload) return;
    try {
      const res = await inspect<{ routed_queues: number }>("publish", {
        exchange: qpExchange,
        routing_key: qpRoutingKey.trim(),
        payload,
        delivery_mode: 2,
      });
      setQpPayload("");
      setQpLog((prev) => [
        ...prev.slice(-40),
        {
          id: `${Date.now()}-${Math.random()}`,
          time: formatClock(Date.now()),
          exchange: qpExchange,
          routingKey: qpRoutingKey.trim(),
          routed: res.routed_queues,
          payload,
        },
      ]);
      onToast(
        `Published to ${displayExchangeName(qpExchange)} (${qpRoutingKey.trim() || "*"}) -> ${res.routed_queues} queue(s)`,
      );
      await loadAll();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  // Filtered tables
  const filteredQueues = useMemo(() => {
    const q = queueFilter.trim().toLowerCase();
    if (!q) return queues;
    return queues.filter(
      (item) =>
        item.name.toLowerCase().includes(q) ||
        (item.dlx && item.dlx.toLowerCase().includes(q)),
    );
  }, [queueFilter, queues]);

  const filteredExchanges = useMemo(() => {
    const q = exchangeFilter.trim().toLowerCase();
    if (!q) return exchanges;
    return exchanges.filter(
      (ex) =>
        displayExchangeName(ex.name).toLowerCase().includes(q) ||
        ex.type.toLowerCase().includes(q),
    );
  }, [exchangeFilter, exchanges]);

  const selectedQueueBindings = useMemo(
    () => (selectedQueue ? bindings.filter((b) => b.queue === selectedQueue.name) : []),
    [bindings, selectedQueue],
  );

  const selectedExchangeBindings = useMemo(
    () => (selectedExchange ? bindings.filter((b) => b.exchange === selectedExchange.name) : []),
    [bindings, selectedExchange],
  );

  // Activity channels & rows for LiveStreamDeck
  const activityChannels: BrowserItem[] = useMemo(() => {
    const counts = new Map<string, number>();
    for (const ev of activity) {
      if (ev.seq <= clearedActivitySeq) continue;
      const key = ev.exchange === "" ? "(AMQP default)" : ev.exchange;
      counts.set(key, (counts.get(key) ?? 0) + 1);
    }
    const items: BrowserItem[] = [
      {
        id: "__all__",
        label: "All Activity",
        badge: String(activity.filter((e) => e.seq > clearedActivitySeq).length),
      },
    ];
    for (const ex of exchanges) {
      const label = displayExchangeName(ex.name);
      const cnt = counts.get(label) ?? 0;
      if (cnt > 0 || !ex.built_in) {
        items.push({
          id: ex.name,
          label,
          badge: cnt > 0 ? String(cnt) : ex.type,
        });
      }
    }
    return items;
  }, [activity, clearedActivitySeq, exchanges]);

  const filteredActivity = useMemo(() => {
    const q = activityFilter.trim().toLowerCase();
    const list = activity
      .filter((ev) => ev.seq > clearedActivitySeq)
      .filter((ev) => activityChannel === "__all__" || activityChannel === null || ev.exchange === activityChannel)
      .reverse();
    if (!q) return list;
    return list.filter(
      (ev) =>
        ev.routing_key.toLowerCase().includes(q) ||
        ev.exchange.toLowerCase().includes(q) ||
        (ev.queue && ev.queue.toLowerCase().includes(q)) ||
        ev.payload.toLowerCase().includes(q) ||
        ev.event.toLowerCase().includes(q),
    );
  }, [activity, activityChannel, activityFilter, clearedActivitySeq]);

  const activityById = useMemo(() => {
    const map = new Map<string, ActivityEvent>();
    for (const ev of filteredActivity) {
      map.set(String(ev.seq), ev);
    }
    return map;
  }, [filteredActivity]);

  const streamEvents: StreamEventRow[] = useMemo(
    () =>
      filteredActivity.map((ev) => ({
        id: String(ev.seq),
        timestamp: formatClock(ev.timestamp),
        meta: `${ev.event.toUpperCase()}${ev.queue ? ` -> ${ev.queue}` : ""}`,
        source: `${displayExchangeName(ev.exchange)} / ${ev.routing_key || "*"}`,
        preview: ev.payload.replace(/\s+/g, " ").trim(),
      })),
    [filteredActivity],
  );

  // Quick Start Snippets
  const snippets: Record<SnippetLang, { label: string; code: string }> = useMemo(() => {
    const sampleQueue = queues[0]?.name || "orders.created";
    return {
      go: {
        label: "Go (rabbitmq/amqp091-go)",
        code: `package main

import (
\t"context"
\t"fmt"
\tamqp "github.com/rabbitmq/amqp091-go"
)

func main() {
\tconn, err := amqp.Dial("${amqpUrl}")
\tif err != nil {
\t\tpanic(err)
\t}
\tdefer conn.Close()

\tch, _ := conn.Channel()
\tdefer ch.Close()

\tq, _ := ch.QueueDeclare("${sampleQueue}", true, false, false, false, nil)
\t_ = ch.PublishWithContext(context.Background(), "", q.Name, false, false, amqp.Publishing{
\t\tContentType:  "application/json",
\t\tDeliveryMode: amqp.Persistent,
\t\tBody:         []byte(\`{"order_id":"ORD-1001"}\`),
\t})

\tmsgs, _ := ch.Consume(q.Name, "", false, false, false, false, nil)
\tfor d := range msgs {
\t\tfmt.Printf("received: %s\\n", d.Body)
\t\t_ = d.Ack(false)
\t\tbreak
\t}
}`,
      },
      python: {
        label: "Python (pika)",
        code: `import json, pika

params = pika.URLParameters("${amqpUrl}")
conn = pika.BlockingConnection(params)
ch = conn.channel()

ch.queue_declare(queue="${sampleQueue}", durable=True)
ch.basic_publish(
    exchange="",
    routing_key="${sampleQueue}",
    body=json.dumps({"order_id": "ORD-1001"}),
    properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
)

method, props, body = ch.basic_get("${sampleQueue}", auto_ack=False)
if method:
    print("received:", body.decode())
    ch.basic_ack(method.delivery_tag)
conn.close()`,
      },
      node: {
        label: "Node.js (amqplib)",
        code: `import amqp from "amqplib";

const conn = await amqp.connect("${amqpUrl}");
const ch = await conn.createConfirmChannel();

await ch.assertQueue("${sampleQueue}", { durable: true });
ch.sendToQueue(
  "${sampleQueue}",
  Buffer.from(JSON.stringify({ order_id: "ORD-1001" })),
  { persistent: true, contentType: "application/json" }
);
await ch.waitForConfirms();

await ch.consume("${sampleQueue}", (msg) => {
  if (!msg) return;
  console.log("received:", msg.content.toString());
  ch.ack(msg);
});`,
      },
      spring: {
        label: "Spring AMQP (application.yml)",
        code: `spring:
  rabbitmq:
    host: ${service.host}
    port: ${service.port}
    username: ${username}
    password: ${password}
    virtual-host: "${vhost}"

# Java usage:
# rabbitTemplate.convertAndSend("orders.topic", "order.created.us", payload);`,
      },
    };
  }, [amqpUrl, password, queues, service.host, service.port, username, vhost]);

  const runtimeRows = useMemo(() => {
    const rows: Array<{ key: string; value: ReactNode }> = [
      {
        key: "amqp_url",
        value: (
          <div className="flex items-center justify-between gap-2">
            <span>{amqpUrl}</span>
            <Button size="xs" variant="subtle" onClick={() => onCopy(amqpUrl)}>
              <Copy className="w-3 h-3" />
              <span>Copy</span>
            </Button>
          </div>
        ),
      },
      { key: "protocol", value: service.meta.protocol },
      { key: "engine", value: service.meta.engine },
      { key: "vhost", value: vhost },
      { key: "data_dir", value: service.data_dir || "-" },
      { key: "uptime", value: formatDuration(service.metrics.uptime_seconds || 0) },
      { key: "connections", value: String(overview?.connections ?? service.metrics.connections ?? 0) },
      { key: "consumers", value: String(overview?.consumers ?? 0) },
      { key: "published_total", value: String(overview?.published_total ?? 0) },
      { key: "delivered_total", value: String(overview?.delivered_total ?? 0) },
      { key: "acked_total", value: String(overview?.acked_total ?? 0) },
      { key: "nacked_total", value: String(overview?.nacked_total ?? 0) },
      { key: "dlx_total", value: String(overview?.dlx_total ?? 0) },
      { key: "storage_bytes", value: formatBytes(service.metrics.storage_bytes) },
    ];
    for (const [k, v] of Object.entries(service.options ?? {})) {
      rows.push({
        key: `option.${k}`,
        value: k === "password" && v ? "••••••" : String(v),
      });
    }
    return rows;
  }, [amqpUrl, onCopy, overview, service, vhost]);

  const nonDefaultExchanges = useMemo(
    () => exchanges.filter((e) => e.name !== ""),
    [exchanges],
  );

  const suggestRoutingKeyForExchange = (exchangeName: string): string => {
    if (exchangeName === "") {
      return queues[0]?.name || "";
    }
    const matchingBinding = bindings.find((b) => b.exchange === exchangeName);
    if (matchingBinding) {
      return sampleRoutingKeyForPattern(matchingBinding.routing_key);
    }
    return "";
  };

  const quickPublishForm = (compact: boolean) => (
    <form
      onSubmit={(e) => void handleQuickPublish(e)}
      className={`flex items-center gap-2 ${
        compact ? "w-full" : "px-3.5 py-2 border-t border-line bg-surface shrink-0"
      }`}
    >
      <select
        aria-label="Quick publish exchange"
        value={qpExchange}
        onChange={(e) => {
          const next = e.target.value;
          setQpExchange(next);
          setQpRoutingKey(suggestRoutingKeyForExchange(next));
        }}
        className="field-input font-mono h-6 !py-0 !px-2 text-[11.5px] max-w-[165px] shrink-0"
      >
        {exchanges.map((ex) => (
          <option key={ex.name || "__default__"} value={ex.name}>
            {displayExchangeName(ex.name)}
          </option>
        ))}
      </select>
      <input
        type="text"
        value={qpRoutingKey}
        onChange={(e) => setQpRoutingKey(e.target.value)}
        placeholder="routing.key"
        className="w-[120px] sm:w-[150px] shrink-0 border-0 bg-transparent outline-none font-mono text-[12px] text-muted placeholder:text-faint"
      />
      <span className="text-line-strong select-none">|</span>
      <input
        type="text"
        data-dock-focus={!compact ? "" : undefined}
        value={qpPayload}
        onChange={(e) => setQpPayload(e.target.value)}
        autoComplete="off"
        placeholder='{"event":"hello"} — press Enter to publish'
        className="flex-1 min-w-0 border-0 bg-transparent outline-none font-mono text-[12px] text-ink placeholder:text-faint"
      />
      <Button
        type="submit"
        variant={compact ? "default" : "primary"}
        size="xs"
        disabled={!qpPayload.trim()}
      >
        <Send className="w-3 h-3" />
        <span>Publish</span>
      </Button>
    </form>
  );

  const lastQuick = qpLog[qpLog.length - 1];

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          { id: "queues", label: "Queues", badge: running ? queues.length : undefined },
          { id: "exchanges", label: "Exchanges", badge: running ? exchanges.length : undefined },
          { id: "publish", label: "Publish" },
          { id: "quickstart", label: "Quick Start" },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          const next = id as AmqpTab;
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "quickstart"}
        actions={
          <>
            <Button
              size="sm"
              disabled={!running || seeding}
              onClick={() => void handleSeedDemo()}
              title="Seed demo exchanges, queues, bindings, and messages"
            >
              <Sparkles className="w-3.5 h-3.5" />
              <span>{seeding ? "Seeding..." : "Seed Demo"}</span>
            </Button>
            <Button size="sm" disabled={!running} onClick={() => setNewExchangeOpen(true)}>
              <Plus className="w-3.5 h-3.5" />
              <span>New Exchange</span>
            </Button>
            <Button
              size="sm"
              variant="primary"
              disabled={!running}
              onClick={() => setNewQueueOpen(true)}
            >
              <Plus className="w-3.5 h-3.5" />
              <span>New Queue</span>
            </Button>
          </>
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
        dock={{
          title: "Quick Publish",
          summary: lastQuick
            ? `${displayExchangeName(lastQuick.exchange)}/${lastQuick.routingKey || "*"} -> ${lastQuick.routed}q`
            : undefined,
          open: dockOpen,
          onToggle: () => setDockOpen((o) => !o),
          collapsedBar: quickPublishForm(true),
          children: (
            <>
              <div
                ref={qpLogRef}
                className="flex-1 overflow-y-auto px-3.5 py-2.5 font-mono text-[12px] flex flex-col gap-1.5 min-h-0"
              >
                {qpLog.length === 0 ? (
                  <div className="text-faint text-[12px]">
                    Publish quick AMQP messages below (Enter to send).
                  </div>
                ) : (
                  qpLog.map((entry) => (
                    <div key={entry.id} className="flex items-center gap-2.5 min-w-0 tnum">
                      <span className="text-faint text-[11px] shrink-0">{entry.time}</span>
                      <span className="text-ok shrink-0">
                        {displayExchangeName(entry.exchange)} / {entry.routingKey || "*"} (
                        {entry.routed}q)
                      </span>
                      <span className="text-ink truncate">{entry.payload}</span>
                    </div>
                  ))
                )}
              </div>
              {quickPublishForm(false)}
            </>
          ),
        }}
      >
        {activeTab === "queues" ? (
          queues.length === 0 ? (
            <div className="flex-1 bg-surface border border-line rounded-[10px] shadow-xs grid place-items-center">
              <EmptyState
                title="No AMQP queues declared yet"
                description="Create a durable queue, seed demo exchanges & queues with a dead-letter topology, or connect any AMQP 0-9-1 client."
                action={
                  <>
                    <Button disabled={seeding} onClick={() => void handleSeedDemo()}>
                      <Sparkles className="w-3.5 h-3.5" />
                      <span>{seeding ? "Seeding..." : "Seed Demo"}</span>
                    </Button>
                    <Button variant="primary" onClick={() => setNewQueueOpen(true)}>
                      <Plus className="w-3.5 h-3.5" />
                      <span>New Queue</span>
                    </Button>
                  </>
                }
              />
            </div>
          ) : (
            <ResourceTable
              title="Queues"
              filter={queueFilter}
              filterPlaceholder="Filter queues or DLX..."
              onFilterChange={setQueueFilter}
              summary={`${filteredQueues.length} queues · ${overview?.ready ?? 0} ready · ${overview?.unacked ?? 0} unacked`}
              actions={
                <>
                  <Button size="sm" onClick={() => setNewBindingOpen(true)}>
                    <Link2 className="w-3.5 h-3.5" />
                    <span>Add Binding</span>
                  </Button>
                  <IconButton
                    subtle
                    onClick={() => void loadAll()}
                    title="Refresh queues"
                    aria-label="Refresh queues"
                  >
                    <RefreshCw className="w-3.5 h-3.5" />
                  </IconButton>
                </>
              }
              columns={[
                {
                  key: "name",
                  header: "Queue Name",
                  render: (q) => <span className="font-semibold text-ink">{q.name}</span>,
                },
                {
                  key: "features",
                  header: "Features",
                  render: (q) => (
                    <div className="flex items-center gap-1 flex-wrap">
                      {q.durable && (
                        <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-ink">
                          D
                        </span>
                      )}
                      {q.exclusive && (
                        <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
                          EXCL
                        </span>
                      )}
                      {q.auto_delete && (
                        <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
                          AD
                        </span>
                      )}
                      {q.dlx && (
                        <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
                          DLX:{q.dlx}
                        </span>
                      )}
                      {q.message_ttl_ms ? (
                        <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
                          TTL:{q.message_ttl_ms}ms
                        </span>
                      ) : null}
                      {!q.durable && !q.exclusive && !q.auto_delete && !q.dlx && !q.message_ttl_ms && (
                        <span className="text-faint">-</span>
                      )}
                    </div>
                  ),
                },
                {
                  key: "ready",
                  header: "Ready",
                  width: "90px",
                  align: "right",
                  render: (q) => (
                    <span className={q.ready > 0 ? "font-semibold text-ink" : "text-muted"}>
                      {q.ready.toLocaleString()}
                    </span>
                  ),
                },
                {
                  key: "unacked",
                  header: "Unacked",
                  width: "96px",
                  align: "right",
                  render: (q) => (
                    <span className={q.unacked > 0 ? "text-warn font-semibold" : "text-muted"}>
                      {q.unacked.toLocaleString()}
                    </span>
                  ),
                },
                {
                  key: "consumers",
                  header: "Consumers",
                  width: "105px",
                  align: "right",
                  render: (q) =>
                    q.consumers > 0 ? (
                      <StatusPill state="running" label={String(q.consumers)} />
                    ) : (
                      <span className="text-faint">0</span>
                    ),
                },
                {
                  key: "total",
                  header: "Total",
                  width: "90px",
                  align: "right",
                  render: (q) => q.total.toLocaleString(),
                },
              ]}
              rows={filteredQueues}
              rowKey={(q) => q.name}
              selectedKey={selectedQueue?.name ?? null}
              onRowClick={openQueueDrawer}
              emptyText="No queues match the current filter."
            />
          )
        ) : activeTab === "exchanges" ? (
          <ResourceTable
            title="Exchanges"
            filter={exchangeFilter}
            filterPlaceholder="Filter exchanges or type..."
            onFilterChange={setExchangeFilter}
            summary={`${filteredExchanges.length} exchanges · ${bindings.length} bindings`}
            actions={
              <>
                <Button size="sm" onClick={() => setNewBindingOpen(true)}>
                  <Link2 className="w-3.5 h-3.5" />
                  <span>Add Binding</span>
                </Button>
                <IconButton
                  subtle
                  onClick={() => void loadAll()}
                  title="Refresh exchanges"
                  aria-label="Refresh exchanges"
                >
                  <RefreshCw className="w-3.5 h-3.5" />
                </IconButton>
              </>
            }
            columns={[
              {
                key: "name",
                header: "Exchange",
                render: (ex) => (
                  <span className="font-semibold text-ink">{displayExchangeName(ex.name)}</span>
                ),
              },
              {
                key: "type",
                header: "Type",
                width: "110px",
                render: (ex) => (
                  <span className="text-[11px] font-mono px-2 py-0.5 rounded-[5px] bg-subtle border border-line text-ink">
                    {ex.type}
                  </span>
                ),
              },
              {
                key: "flags",
                header: "Features",
                render: (ex) => (
                  <div className="flex items-center gap-1">
                    {ex.durable && (
                      <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-ink">
                        D
                      </span>
                    )}
                    {ex.auto_delete && (
                      <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
                        AD
                      </span>
                    )}
                    {ex.built_in && (
                      <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-faint">
                        built-in
                      </span>
                    )}
                  </div>
                ),
              },
              {
                key: "bindings",
                header: "Bindings",
                width: "100px",
                align: "right",
                render: (ex) =>
                  ex.name === "" ? (
                    <span className="text-faint">implicit</span>
                  ) : (
                    ex.bindings.toLocaleString()
                  ),
              },
            ]}
            rows={filteredExchanges}
            rowKey={(ex) => ex.name || "__default__"}
            selectedKey={selectedExchange ? selectedExchange.name || "__default__" : null}
            onRowClick={openExchangeDrawer}
            emptyText="No exchanges match the current filter."
          />
        ) : activeTab === "publish" ? (
          <div className="flex-1 flex flex-col gap-3 min-w-0 min-h-0 overflow-hidden">
            {/* Interactive Publish Form */}
            <form
              onSubmit={(e) => void handlePublishSubmit(e)}
              className="bg-surface border border-line rounded-[10px] p-3.5 shadow-xs flex flex-col gap-3 shrink-0"
            >
              <div className="grid grid-cols-1 md:grid-cols-4 gap-2.5">
                <label className="flex flex-col gap-1">
                  <span className="text-[11.5px] text-muted">Exchange</span>
                  <select
                    value={pubExchange}
                    onChange={(e) => {
                      const next = e.target.value;
                      setPubExchange(next);
                      setPubRoutingKey(suggestRoutingKeyForExchange(next));
                    }}
                    className="field-input font-mono text-[12px]"
                  >
                    {exchanges.map((ex) => (
                      <option key={ex.name || "__default__"} value={ex.name}>
                        {displayExchangeName(ex.name)} ({ex.type})
                      </option>
                    ))}
                  </select>
                </label>
                <label className="flex flex-col gap-1">
                  <span className="text-[11.5px] text-muted">Routing Key</span>
                  <input
                    type="text"
                    value={pubRoutingKey}
                    onChange={(e) => setPubRoutingKey(e.target.value)}
                    placeholder="order.created.us (or queue name for default)"
                    className="field-input font-mono text-[12px]"
                  />
                </label>
                <label className="flex flex-col gap-1">
                  <span className="text-[11.5px] text-muted">Delivery Mode</span>
                  <select
                    value={pubDeliveryMode}
                    onChange={(e) => setPubDeliveryMode(Number(e.target.value) as 1 | 2)}
                    className="field-input font-mono text-[12px]"
                  >
                    <option value={2}>Persistent (2)</option>
                    <option value={1}>Transient (1)</option>
                  </select>
                </label>
                <div className="grid grid-cols-2 gap-2">
                  <label className="flex flex-col gap-1">
                    <span className="text-[11.5px] text-muted">Content-Type</span>
                    <input
                      type="text"
                      value={pubContentType}
                      onChange={(e) => setPubContentType(e.target.value)}
                      className="field-input font-mono text-[12px]"
                    />
                  </label>
                  <label className="flex flex-col gap-1">
                    <span className="text-[11.5px] text-muted">TTL (ms)</span>
                    <input
                      type="text"
                      value={pubExpiration}
                      onChange={(e) => setPubExpiration(e.target.value)}
                      placeholder="optional"
                      className="field-input font-mono text-[12px]"
                    />
                  </label>
                </div>
              </div>

              <div className="grid grid-cols-1 lg:grid-cols-[1fr_290px] gap-3">
                <label className="flex flex-col gap-1">
                  <span className="text-[11.5px] text-muted">Payload</span>
                  <textarea
                    rows={3}
                    value={pubPayload}
                    onChange={(e) => setPubPayload(e.target.value)}
                    placeholder='{"event":"order.created"}'
                    className="field-input font-mono text-[12px] leading-relaxed"
                  />
                </label>

                <div className="flex flex-col gap-1.5">
                  <div className="flex items-center justify-between">
                    <span className="text-[11.5px] text-muted">Headers</span>
                    <Button
                      size="xs"
                      variant="subtle"
                      onClick={() =>
                        setPubHeaders((prev) => [...prev, { id: Date.now(), key: "", value: "" }])
                      }
                    >
                      <Plus className="w-3 h-3" />
                      <span>Header</span>
                    </Button>
                  </div>
                  <div className="flex flex-col gap-1.5 max-h-[76px] overflow-y-auto">
                    {pubHeaders.map((h) => (
                      <div key={h.id} className="grid grid-cols-[1fr_1fr_auto] gap-1 items-center">
                        <input
                          type="text"
                          placeholder="key"
                          value={h.key}
                          onChange={(e) =>
                            setPubHeaders((prev) =>
                              prev.map((x) => (x.id === h.id ? { ...x, key: e.target.value } : x)),
                            )
                          }
                          className="field-input font-mono text-[11.5px] h-7 !py-0"
                        />
                        <input
                          type="text"
                          placeholder="value"
                          value={h.value}
                          onChange={(e) =>
                            setPubHeaders((prev) =>
                              prev.map((x) => (x.id === h.id ? { ...x, value: e.target.value } : x)),
                            )
                          }
                          className="field-input font-mono text-[11.5px] h-7 !py-0"
                        />
                        <IconButton
                          subtle
                          onClick={() => setPubHeaders((prev) => prev.filter((x) => x.id !== h.id))}
                          aria-label="Remove header"
                        >
                          <Trash2 className="w-3 h-3" />
                        </IconButton>
                      </div>
                    ))}
                  </div>
                </div>
              </div>

              <div className="flex items-center justify-between gap-2">
                <span className="text-[11.5px] text-faint font-mono">
                  Publishing to {displayExchangeName(pubExchange)} · routing_key=
                  {pubRoutingKey || "(empty)"}
                </span>
                <Button type="submit" size="sm" variant="primary" disabled={publishing}>
                  <Send className="w-3.5 h-3.5" />
                  <span>{publishing ? "Publishing..." : "Publish Message"}</span>
                </Button>
              </div>
            </form>

            {/* Recent Broker Activity */}
            <LiveStreamDeck
              channelTitle="Exchanges"
              channels={activityChannels}
              selectedChannel={activityChannel}
              onSelectChannel={(id) => setActivityChannel(id)}
              streaming={activityStreaming}
              onToggleStreaming={() => setActivityStreaming((s) => !s)}
              filter={activityFilter}
              onFilterChange={setActivityFilter}
              onClear={() => {
                const maxSeq = activity.reduce((acc, ev) => Math.max(acc, ev.seq), clearedActivitySeq);
                setClearedActivitySeq(maxSeq);
                setSelectedActivity(null);
              }}
              events={streamEvents}
              selectedEventId={selectedActivity ? String(selectedActivity.seq) : null}
              onSelectEvent={(ev) => setSelectedActivity(activityById.get(ev.id) ?? null)}
              emptyText="No broker activity recorded yet. Publish a message above or click Seed Demo."
              streamActions={
                <IconButton
                  subtle
                  onClick={() => void loadAll()}
                  title="Refresh activity"
                  aria-label="Refresh activity"
                >
                  <RefreshCw className="w-3.5 h-3.5" />
                </IconButton>
              }
            />
          </div>
        ) : (
          <div className="flex-1 overflow-y-auto min-h-0">
            <div className="w-full max-w-[980px] mx-auto flex flex-col gap-4 pb-4">
              {/* Broker Metrics KPI Strip */}
              <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Exchanges / Bindings</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {overview?.exchanges ?? exchanges.length}{" "}
                    <span className="text-[12px] font-normal text-muted">
                      / {overview?.bindings ?? bindings.length}
                    </span>
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Queues</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {overview?.queues ?? queues.length}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Ready / Unacked</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {(overview?.ready ?? 0).toLocaleString()}{" "}
                    <span className="text-[12px] font-normal text-muted">
                      / {(overview?.unacked ?? 0).toLocaleString()}
                    </span>
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Connections / Consumers</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {overview?.connections ?? service.metrics.connections}{" "}
                    <span className="text-[12px] font-normal text-muted">
                      / {overview?.consumers ?? 0}
                    </span>
                  </div>
                </div>
              </div>

              {/* One-click Seed Demo Card */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
                <div>
                  <div className="text-[13.5px] font-semibold text-ink">Quick Start Demo Topology</div>
                  <div className="text-[12px] text-muted mt-0.5">
                    Seed topic/fanout/DLX exchanges (orders.topic, notifications.fanout,
                    dlx.dead-letters), bound queues, and sample JSON messages.
                  </div>
                </div>
                <Button
                  size="sm"
                  variant="primary"
                  disabled={!running || seeding}
                  onClick={() => void handleSeedDemo()}
                >
                  <Sparkles className="w-3.5 h-3.5" />
                  <span>{seeding ? "Seeding..." : "Seed Demo"}</span>
                </Button>
              </div>

              {/* Copyable Client Snippets */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
                <div className="flex items-center justify-between gap-2 flex-wrap">
                  <div>
                    <div className="text-[13.5px] font-semibold text-ink">Client Snippets</div>
                    <div className="text-[12px] text-muted mt-0.5">
                      Connect standard AMQP 0-9-1 drivers directly to{" "}
                      <span className="font-mono text-ink">{brokerAddr}</span>.
                    </div>
                  </div>
                  <SegmentedTabs
                    items={[
                      { id: "go", label: "amqp091-go" },
                      { id: "python", label: "Python (pika)" },
                      { id: "node", label: "Node (amqplib)" },
                      { id: "spring", label: "Spring AMQP" },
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

              {/* Active Connections */}
              <div className="flex flex-col gap-2">
                <div className="text-[12.5px] font-semibold text-ink">
                  Active AMQP Connections ({connections.length})
                </div>
                <StructuredTable
                  columns={[
                    { key: "id", header: "ID", width: "60px", render: (c) => `#${c.id}` },
                    { key: "addr", header: "Remote", render: (c) => c.remote_addr },
                    { key: "user", header: "User", render: (c) => c.username || "(anon)" },
                    { key: "product", header: "Client", render: (c) => c.client_product || "-" },
                    {
                      key: "ch",
                      header: "Channels",
                      width: "90px",
                      align: "right",
                      render: (c) => c.channels,
                    },
                    {
                      key: "cons",
                      header: "Consumers",
                      width: "96px",
                      align: "right",
                      render: (c) => c.consumers,
                    },
                  ]}
                  rows={connections}
                  rowKey={(c) => String(c.id)}
                  emptyText="No active AMQP client connections."
                />
              </div>

              {/* Runtime Properties */}
              <KeyValueTable
                keyHeader="Broker Runtime Property"
                valueHeader="Value"
                rows={runtimeRows}
              />
            </div>
          </div>
        )}
      </WorkbenchShell>

      {/* Queue Detail & Non-Destructive Peek SlideDrawer */}
      <SlideDrawer
        open={selectedQueue !== null}
        size="lg"
        title={selectedQueue ? selectedQueue.name : "Queue"}
        subtitle={
          selectedQueue
            ? `Ready ${selectedQueue.ready} · Unacked ${selectedQueue.unacked} · Consumers ${selectedQueue.consumers}`
            : undefined
        }
        headerActions={
          selectedQueue && (
            <>
              <Button
                size="xs"
                onClick={() => void loadPeek(selectedQueue.name)}
                disabled={peekLoading}
              >
                <RefreshCw className="w-3 h-3" />
                <span>Peek</span>
              </Button>
              <Button
                size="xs"
                onClick={() => void handlePurgeQueue(selectedQueue.name)}
                disabled={selectedQueue.ready === 0}
              >
                <Eraser className="w-3 h-3" />
                <span>Purge</span>
              </Button>
              <Button
                size="xs"
                variant="danger"
                onClick={() => setConfirmDeleteQueue(selectedQueue.name)}
              >
                <Trash2 className="w-3 h-3" />
                <span>Delete</span>
              </Button>
            </>
          )
        }
        onClose={() => setSelectedQueue(null)}
      >
        {selectedQueue && (
          <div className="flex flex-col gap-5">
            <KeyValueTable
              keyHeader="Queue Property"
              valueHeader="Value"
              rows={[
                { key: "durable", value: String(selectedQueue.durable) },
                { key: "exclusive", value: String(selectedQueue.exclusive) },
                { key: "auto_delete", value: String(selectedQueue.auto_delete) },
                { key: "ready", value: String(selectedQueue.ready) },
                { key: "unacked", value: String(selectedQueue.unacked) },
                { key: "consumers", value: String(selectedQueue.consumers) },
                ...(selectedQueue.dlx
                  ? [
                      { key: "x-dead-letter-exchange", value: selectedQueue.dlx },
                      ...(selectedQueue.dlx_routing_key
                        ? [
                            {
                              key: "x-dead-letter-routing-key",
                              value: selectedQueue.dlx_routing_key,
                            },
                          ]
                        : []),
                    ]
                  : []),
                ...(selectedQueue.message_ttl_ms
                  ? [{ key: "x-message-ttl", value: `${selectedQueue.message_ttl_ms} ms` }]
                  : []),
              ]}
            />

            {/* Bindings on this queue */}
            <div className="flex flex-col gap-2">
              <div className="text-[12px] font-semibold text-ink">
                Bindings ({selectedQueueBindings.length})
              </div>
              <StructuredTable
                columns={[
                  {
                    key: "ex",
                    header: "Exchange",
                    render: (b) => displayExchangeName(b.exchange),
                  },
                  {
                    key: "rk",
                    header: "Routing Key",
                    render: (b) => b.routing_key || "(empty)",
                  },
                  {
                    key: "act",
                    header: "",
                    width: "44px",
                    align: "right",
                    render: (b) => (
                      <IconButton
                        subtle
                        onClick={() => void handleUnbindQueue(b)}
                        title="Unbind"
                        aria-label="Unbind"
                      >
                        <Unlink className="w-3.5 h-3.5 text-err" />
                      </IconButton>
                    ),
                  },
                ]}
                rows={selectedQueueBindings}
                rowKey={(b, i) => `${b.exchange}:${b.routing_key}:${i}`}
                emptyText="No explicit bindings (still routable via default exchange using queue name)."
              />
              <form
                onSubmit={(e) => {
                  e.preventDefault();
                  void handleBindQueue(qBindExchange, selectedQueue.name, qBindRK);
                }}
                className="grid grid-cols-[1fr_1fr_auto] gap-1.5 items-center mt-1"
              >
                <select
                  value={qBindExchange}
                  onChange={(e) => setQBindExchange(e.target.value)}
                  className="field-input font-mono text-[12px] h-7 !py-0"
                >
                  {nonDefaultExchanges.map((ex) => (
                    <option key={ex.name} value={ex.name}>
                      {ex.name} ({ex.type})
                    </option>
                  ))}
                </select>
                <input
                  type="text"
                  value={qBindRK}
                  onChange={(e) => setQBindRK(e.target.value)}
                  placeholder="routing.key"
                  className="field-input font-mono text-[12px] h-7 !py-0"
                />
                <Button type="submit" size="sm">
                  <Link2 className="w-3 h-3" />
                  <span>Bind</span>
                </Button>
              </form>
            </div>

            {/* Non-destructive Peek */}
            <div className="flex flex-col gap-2">
              <div className="flex items-center justify-between">
                <span className="text-[12px] font-semibold text-ink">
                  Peek Messages ({peekMessages.length}) — non-destructive
                </span>
                {peekLoading && <span className="text-[11px] text-faint">Loading...</span>}
              </div>
              {peekMessages.length === 0 ? (
                <div className="border border-line rounded-[8px] px-4 py-6 text-center text-[12.5px] text-faint bg-surface">
                  Queue has no ready messages to peek.
                </div>
              ) : (
                <div className="flex flex-col gap-2">
                  {peekMessages.map((msg) => {
                    const expanded = selectedPeekId === msg.id || peekMessages.length === 1;
                    return (
                      <div
                        key={msg.id}
                        className="border border-line rounded-[8px] bg-surface overflow-hidden"
                      >
                        <button
                          type="button"
                          onClick={() =>
                            setSelectedPeekId((prev) => (prev === msg.id ? null : msg.id))
                          }
                          className="w-full px-3 py-2 bg-subtle border-b border-line/70 flex items-center justify-between gap-2 text-left cursor-pointer hover:bg-hover transition-colors font-mono text-[11.5px] tnum"
                        >
                          <div className="flex items-center gap-2 min-w-0">
                            <span className="text-faint">#{msg.id}</span>
                            <span className="text-ink truncate">
                              {displayExchangeName(msg.exchange)} / {msg.routing_key || "*"}
                            </span>
                            {msg.redelivered && (
                              <span className="text-[10px] px-1.5 py-0.5 rounded bg-err-soft text-err">
                                redelivered
                              </span>
                            )}
                          </div>
                          <span className="text-faint shrink-0">
                            {formatBytes(msg.size)} · {formatClock(msg.enqueued_at)}
                          </span>
                        </button>
                        {expanded && (
                          <div className="p-3 flex flex-col gap-2.5">
                            <JsonCodeBlock
                              label={msg.properties.content_type || "PAYLOAD"}
                              value={msg.payload}
                              onCopy={onCopy}
                              maxHeight="max-h-[220px]"
                            />
                            {msg.properties.headers &&
                              Object.keys(msg.properties.headers).length > 0 && (
                                <KeyValueTable
                                  keyHeader="Header"
                                  valueHeader="Value"
                                  rows={Object.entries(msg.properties.headers).map(([k, v]) => ({
                                    key: k,
                                    value: typeof v === "object" ? JSON.stringify(v) : String(v),
                                  }))}
                                />
                              )}
                          </div>
                        )}
                      </div>
                    );
                  })}
                </div>
              )}
            </div>
          </div>
        )}
      </SlideDrawer>

      {/* Exchange Detail SlideDrawer */}
      <SlideDrawer
        open={selectedExchange !== null}
        size="lg"
        title={selectedExchange ? displayExchangeName(selectedExchange.name) : "Exchange"}
        subtitle={
          selectedExchange
            ? `Type: ${selectedExchange.type} · Bindings: ${selectedExchangeBindings.length}`
            : undefined
        }
        headerActions={
          selectedExchange &&
          !selectedExchange.built_in && (
            <Button
              size="xs"
              variant="danger"
              onClick={() => setConfirmDeleteExchange(selectedExchange.name)}
            >
              <Trash2 className="w-3 h-3" />
              <span>Delete</span>
            </Button>
          )
        }
        onClose={() => setSelectedExchange(null)}
      >
        {selectedExchange && (
          <div className="flex flex-col gap-5">
            <KeyValueTable
              keyHeader="Exchange Property"
              valueHeader="Value"
              rows={[
                { key: "name", value: displayExchangeName(selectedExchange.name) },
                { key: "type", value: selectedExchange.type },
                { key: "durable", value: String(selectedExchange.durable) },
                { key: "auto_delete", value: String(selectedExchange.auto_delete) },
                { key: "built_in", value: String(selectedExchange.built_in) },
              ]}
            />

            <div className="flex flex-col gap-2">
              <div className="text-[12px] font-semibold text-ink">
                Bindings ({selectedExchangeBindings.length})
              </div>
              <StructuredTable
                columns={[
                  { key: "q", header: "Queue", render: (b) => b.queue },
                  {
                    key: "rk",
                    header: "Routing Key",
                    render: (b) => b.routing_key || "(empty)",
                  },
                  {
                    key: "args",
                    header: "Arguments",
                    render: (b) =>
                      b.arguments && Object.keys(b.arguments).length > 0
                        ? JSON.stringify(b.arguments)
                        : "-",
                  },
                  {
                    key: "act",
                    header: "",
                    width: "44px",
                    align: "right",
                    render: (b) => (
                      <IconButton
                        subtle
                        onClick={() => void handleUnbindQueue(b)}
                        title="Unbind"
                        aria-label="Unbind"
                      >
                        <Unlink className="w-3.5 h-3.5 text-err" />
                      </IconButton>
                    ),
                  },
                ]}
                rows={selectedExchangeBindings}
                rowKey={(b, i) => `${b.queue}:${b.routing_key}:${i}`}
                emptyText={
                  selectedExchange.name === ""
                    ? "The default direct exchange implicitly routes every routing key to the queue with the same name."
                    : "No queues bound to this exchange yet."
                }
              />

              {selectedExchange.name !== "" && queues.length > 0 && (
                <form
                  onSubmit={(e) => {
                    e.preventDefault();
                    void handleBindQueue(selectedExchange.name, exBindQueue, exBindRK);
                    setExBindRK("");
                  }}
                  className="grid grid-cols-[1fr_1fr_auto] gap-1.5 items-center mt-1"
                >
                  <select
                    value={exBindQueue}
                    onChange={(e) => setExBindQueue(e.target.value)}
                    className="field-input font-mono text-[12px] h-7 !py-0"
                  >
                    {queues.map((q) => (
                      <option key={q.name} value={q.name}>
                        {q.name}
                      </option>
                    ))}
                  </select>
                  <input
                    type="text"
                    value={exBindRK}
                    onChange={(e) => setExBindRK(e.target.value)}
                    placeholder="routing.key"
                    className="field-input font-mono text-[12px] h-7 !py-0"
                  />
                  <Button type="submit" size="sm">
                    <Link2 className="w-3 h-3" />
                    <span>Bind</span>
                  </Button>
                </form>
              )}
            </div>
          </div>
        )}
      </SlideDrawer>

      {/* Activity Event Detail SlideDrawer */}
      <SlideDrawer
        open={selectedActivity !== null}
        size="lg"
        title={
          selectedActivity
            ? `${selectedActivity.event.toUpperCase()} · ${displayExchangeName(selectedActivity.exchange)}`
            : "Broker Event"
        }
        subtitle={
          selectedActivity ? new Date(selectedActivity.timestamp).toISOString() : undefined
        }
        headerActions={
          selectedActivity && (
            <Button size="xs" onClick={() => onCopy(selectedActivity.payload)}>
              <Copy className="w-3 h-3" />
              <span>Copy Payload</span>
            </Button>
          )
        }
        onClose={() => setSelectedActivity(null)}
      >
        {selectedActivity && (
          <div className="flex flex-col gap-4">
            <KeyValueTable
              keyHeader="Event Field"
              valueHeader="Value"
              rows={[
                { key: "event", value: selectedActivity.event },
                { key: "exchange", value: displayExchangeName(selectedActivity.exchange) },
                { key: "routing_key", value: selectedActivity.routing_key || "(empty)" },
                { key: "routed_queue", value: selectedActivity.queue || "(unrouted)" },
                { key: "delivery_mode", value: String(selectedActivity.delivery_mode || 1) },
                { key: "content_type", value: selectedActivity.content_type || "-" },
                { key: "size", value: formatBytes(selectedActivity.size) },
                { key: "client", value: selectedActivity.client || "-" },
              ]}
            />
            {selectedActivity.headers && Object.keys(selectedActivity.headers).length > 0 && (
              <KeyValueTable
                keyHeader="Header"
                valueHeader="Value"
                rows={Object.entries(selectedActivity.headers).map(([k, v]) => ({
                  key: k,
                  value: typeof v === "object" ? JSON.stringify(v) : String(v),
                }))}
              />
            )}
            <JsonCodeBlock label="Payload" value={selectedActivity.payload} onCopy={onCopy} />
          </div>
        )}
      </SlideDrawer>

      {/* Create Queue SlideDrawer */}
      <SlideDrawer
        open={newQueueOpen}
        size="sm"
        title="New Queue"
        subtitle={brokerAddr}
        onClose={() => setNewQueueOpen(false)}
        footer={
          <>
            <Button onClick={() => setNewQueueOpen(false)}>Cancel</Button>
            <Button
              type="submit"
              form="rabbitmq-new-queue-form"
              variant="primary"
              disabled={creatingQueue}
            >
              {creatingQueue ? "Declaring..." : "Declare Queue"}
            </Button>
          </>
        }
      >
        <form
          id="rabbitmq-new-queue-form"
          onSubmit={(e) => void handleCreateQueue(e)}
          className="flex flex-col gap-3.5"
        >
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">
              Queue Name (blank to auto-generate)
            </span>
            <input
              autoFocus
              type="text"
              placeholder="orders.processing"
              value={nqName}
              onChange={(e) => setNqName(e.target.value)}
              className="field-input font-mono"
            />
          </label>

          <div className="flex items-center gap-4">
            <label className="inline-flex items-center gap-2 text-[12.5px] text-ink cursor-pointer">
              <input
                type="checkbox"
                checked={nqDurable}
                onChange={(e) => setNqDurable(e.target.checked)}
              />
              <span>Durable</span>
            </label>
            <label className="inline-flex items-center gap-2 text-[12.5px] text-ink cursor-pointer">
              <input
                type="checkbox"
                checked={nqAutoDelete}
                onChange={(e) => setNqAutoDelete(e.target.checked)}
              />
              <span>Auto-Delete</span>
            </label>
          </div>

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">
              x-dead-letter-exchange (optional)
            </span>
            <input
              type="text"
              placeholder="dlx.dead-letters"
              value={nqDlx}
              onChange={(e) => setNqDlx(e.target.value)}
              className="field-input font-mono"
            />
          </label>

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">
              x-dead-letter-routing-key (optional)
            </span>
            <input
              type="text"
              placeholder="orders.dead"
              value={nqDlxRK}
              onChange={(e) => setNqDlxRK(e.target.value)}
              className="field-input font-mono"
            />
          </label>

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">
              x-message-ttl ms (optional)
            </span>
            <input
              type="number"
              min={0}
              placeholder="60000"
              value={nqTtl}
              onChange={(e) => setNqTtl(e.target.value)}
              className="field-input font-mono"
            />
          </label>
        </form>
      </SlideDrawer>

      {/* Create Exchange SlideDrawer */}
      <SlideDrawer
        open={newExchangeOpen}
        size="sm"
        title="New Exchange"
        subtitle={brokerAddr}
        onClose={() => setNewExchangeOpen(false)}
        footer={
          <>
            <Button onClick={() => setNewExchangeOpen(false)}>Cancel</Button>
            <Button
              type="submit"
              form="rabbitmq-new-exchange-form"
              variant="primary"
              disabled={creatingExchange}
            >
              {creatingExchange ? "Declaring..." : "Declare Exchange"}
            </Button>
          </>
        }
      >
        <form
          id="rabbitmq-new-exchange-form"
          onSubmit={(e) => void handleCreateExchange(e)}
          className="flex flex-col gap-3.5"
        >
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Exchange Name</span>
            <input
              autoFocus
              type="text"
              required
              placeholder="events.topic"
              value={neName}
              onChange={(e) => setNeName(e.target.value)}
              className="field-input font-mono"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Type</span>
            <select
              value={neType}
              onChange={(e) =>
                setNeType(e.target.value as "direct" | "fanout" | "topic" | "headers")
              }
              className="field-input font-mono"
            >
              <option value="direct">direct</option>
              <option value="fanout">fanout</option>
              <option value="topic">topic</option>
              <option value="headers">headers</option>
            </select>
          </label>
          <div className="flex items-center gap-4">
            <label className="inline-flex items-center gap-2 text-[12.5px] text-ink cursor-pointer">
              <input
                type="checkbox"
                checked={neDurable}
                onChange={(e) => setNeDurable(e.target.checked)}
              />
              <span>Durable</span>
            </label>
            <label className="inline-flex items-center gap-2 text-[12.5px] text-ink cursor-pointer">
              <input
                type="checkbox"
                checked={neAutoDelete}
                onChange={(e) => setNeAutoDelete(e.target.checked)}
              />
              <span>Auto-Delete</span>
            </label>
          </div>
        </form>
      </SlideDrawer>

      {/* Add Binding SlideDrawer */}
      <SlideDrawer
        open={newBindingOpen}
        size="md"
        title="Add Binding"
        subtitle="Route messages from an exchange to a queue"
        onClose={() => setNewBindingOpen(false)}
        footer={
          <>
            <Button onClick={() => setNewBindingOpen(false)}>Cancel</Button>
            <Button
              type="submit"
              form="rabbitmq-new-binding-form"
              variant="primary"
              disabled={creatingBinding || !nbExchange || !nbQueue}
            >
              <Link2 className="w-3.5 h-3.5" />
              <span>{creatingBinding ? "Binding..." : "Bind Queue"}</span>
            </Button>
          </>
        }
      >
        <form
          id="rabbitmq-new-binding-form"
          onSubmit={(e) => void handleCreateBindingSubmit(e)}
          className="flex flex-col gap-3.5"
        >
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Exchange</span>
            <select
              value={nbExchange}
              onChange={(e) => setNbExchange(e.target.value)}
              className="field-input font-mono"
            >
              {nonDefaultExchanges.map((ex) => (
                <option key={ex.name} value={ex.name}>
                  {ex.name} ({ex.type})
                </option>
              ))}
            </select>
          </label>

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Destination Queue</span>
            <select
              value={nbQueue}
              onChange={(e) => setNbQueue(e.target.value)}
              className="field-input font-mono"
            >
              {queues.length === 0 ? (
                <option value="">No queues declared</option>
              ) : (
                queues.map((q) => (
                  <option key={q.name} value={q.name}>
                    {q.name}
                  </option>
                ))
              )}
            </select>
          </label>

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Routing Key Pattern</span>
            <input
              type="text"
              placeholder="order.created.* or order.#"
              value={nbRoutingKey}
              onChange={(e) => setNbRoutingKey(e.target.value)}
              className="field-input font-mono"
            />
          </label>

          {exchanges.find((x) => x.name === nbExchange)?.type === "headers" && (
            <div className="flex flex-col gap-2 border border-line rounded-[8px] p-3 bg-subtle">
              <div className="flex items-center justify-between">
                <span className="text-[12px] font-medium text-ink">Headers Matching</span>
                <select
                  value={nbMatchMode}
                  onChange={(e) => setNbMatchMode(e.target.value as "all" | "any")}
                  className="field-input font-mono text-[11.5px] h-7 !py-0 w-[100px]"
                >
                  <option value="all">x-match: all</option>
                  <option value="any">x-match: any</option>
                </select>
              </div>
              {nbHeaders.map((h) => (
                <div key={h.id} className="grid grid-cols-[1fr_1fr_auto] gap-1.5 items-center">
                  <input
                    type="text"
                    placeholder="header-key"
                    value={h.key}
                    onChange={(e) =>
                      setNbHeaders((prev) =>
                        prev.map((x) => (x.id === h.id ? { ...x, key: e.target.value } : x)),
                      )
                    }
                    className="field-input font-mono text-[12px]"
                  />
                  <input
                    type="text"
                    placeholder="value"
                    value={h.value}
                    onChange={(e) =>
                      setNbHeaders((prev) =>
                        prev.map((x) => (x.id === h.id ? { ...x, value: e.target.value } : x)),
                      )
                    }
                    className="field-input font-mono text-[12px]"
                  />
                  <IconButton
                    subtle
                    onClick={() => setNbHeaders((prev) => prev.filter((x) => x.id !== h.id))}
                    aria-label="Remove header predicate"
                  >
                    <Trash2 className="w-3.5 h-3.5" />
                  </IconButton>
                </div>
              ))}
              <Button
                size="xs"
                onClick={() =>
                  setNbHeaders((prev) => [...prev, { id: Date.now(), key: "", value: "" }])
                }
              >
                <Plus className="w-3 h-3" />
                <span>Add Header Predicate</span>
              </Button>
            </div>
          )}
        </form>
      </SlideDrawer>

      {/* Delete Queue Confirmation Modal */}
      <Modal
        open={confirmDeleteQueue !== null}
        title="Delete Queue"
        onClose={() => !deletingQueue && setConfirmDeleteQueue(null)}
      >
        <div className="px-[18px] py-4 flex flex-col gap-4">
          <p className="m-0 text-[13px] text-muted leading-relaxed">
            Permanently delete queue{" "}
            <strong className="font-mono text-ink">{confirmDeleteQueue}</strong>, its bindings, and
            all queued messages?
          </p>
          <div className="flex items-center justify-end gap-2">
            <Button disabled={deletingQueue} onClick={() => setConfirmDeleteQueue(null)}>
              Cancel
            </Button>
            <Button
              variant="danger"
              disabled={deletingQueue}
              onClick={() => confirmDeleteQueue && void handleDeleteQueue(confirmDeleteQueue)}
            >
              <Trash2 className="w-3.5 h-3.5" />
              <span>{deletingQueue ? "Deleting..." : "Delete Queue"}</span>
            </Button>
          </div>
        </div>
      </Modal>

      {/* Delete Exchange Confirmation Modal */}
      <Modal
        open={confirmDeleteExchange !== null}
        title="Delete Exchange"
        onClose={() => !deletingExchange && setConfirmDeleteExchange(null)}
      >
        <div className="px-[18px] py-4 flex flex-col gap-4">
          <p className="m-0 text-[13px] text-muted leading-relaxed">
            Permanently delete exchange{" "}
            <strong className="font-mono text-ink">{confirmDeleteExchange}</strong> and all of its
            bindings?
          </p>
          <div className="flex items-center justify-end gap-2">
            <Button disabled={deletingExchange} onClick={() => setConfirmDeleteExchange(null)}>
              Cancel
            </Button>
            <Button
              variant="danger"
              disabled={deletingExchange}
              onClick={() =>
                confirmDeleteExchange && void handleDeleteExchange(confirmDeleteExchange)
              }
            >
              <Trash2 className="w-3.5 h-3.5" />
              <span>{deletingExchange ? "Deleting..." : "Delete Exchange"}</span>
            </Button>
          </div>
        </div>
      </Modal>
    </>
  );
}
