import { useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import {
  ArrowLeftRight,
  Copy,
  Layers,
  PlugZap,
  Plus,
  RefreshCw,
  Repeat2,
  Send,
  Sparkles,
  Trash2,
  UserX,
  X,
} from "lucide-react";
import { api, formatBytes } from "@/api/client";
import {
  Button,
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

interface NatsHistoryMessage {
  seq: number;
  ts: string;
  subject: string;
  reply_to?: string;
  headers?: Record<string, string>;
  status?: string;
  payload: string;
  payload_b64: string;
  size: number;
  is_binary: boolean;
  client_id?: number;
  client_name: string;
}

interface NatsMessagesResponse {
  messages: NatsHistoryMessage[];
  last_seq: number;
  total_in_ring: number;
  subject_filter: string;
}

interface NatsSubjectSummary {
  subject: string;
  msg_count: number;
  last_ts: string;
  last_size: number;
  subscribers: number;
}

interface NatsSubjectsResponse {
  subjects: NatsSubjectSummary[];
  total: number;
}

interface NatsSubscriptionView {
  subject: string;
  queue_group: string;
  sid: string;
  client_id: number;
  client_name: string;
  delivered_count: number;
  max_msgs?: number;
}

interface NatsSubscriptionsResponse {
  subscriptions: NatsSubscriptionView[];
  total: number;
}

interface NatsClientView {
  id: number;
  name: string;
  lang: string;
  version: string;
  remote_addr: string;
  headers: boolean;
  echo: boolean;
  no_responders: boolean;
  verbose: boolean;
  pedantic: boolean;
  subs: number;
  in_msgs: number;
  out_msgs: number;
  in_bytes: number;
  out_bytes: number;
  connected_at: string;
  connected_seconds: number;
  subscriptions: NatsSubscriptionView[];
}

interface NatsClientsResponse {
  clients: NatsClientView[];
  connected: number;
  total: number;
}

interface NatsPublishResponse {
  status: string;
  seq: number;
  subject: string;
  reply_to?: string;
  size: number;
  headers_count: number;
  matched_subscribers: number;
}

interface NatsRequestResponse {
  status: "ok" | "no_responders" | "timeout";
  subject: string;
  reply_subject: string;
  headers?: Record<string, string>;
  header_status?: string;
  payload: string;
  payload_b64: string;
  size: number;
  is_binary: boolean;
  latency_ms: number;
  error?: string;
}

interface NatsSeedResponse {
  status: string;
  published: number;
  ring_size: number;
}

interface HeaderPair {
  id: number;
  key: string;
  value: string;
}

interface PublishHistoryEntry {
  id: number;
  ts: string;
  subject: string;
  replyTo?: string;
  headersCount: number;
  payload: string;
  matched: number;
}

type WorkbenchTab = "stream" | "subscriptions" | "clients" | "quickstart";
type SnippetLang = "cli" | "go" | "python" | "js";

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

function formatLocalTimestamp(iso?: string): string {
  if (!iso) return "-";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString(undefined, {
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  });
}

function formatHexDump(b64: string, fallbackText: string): string {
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
  if (bytes.length === 0) return "(empty payload · 0 bytes)";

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

function compactPreview(payload: string, isBinary: boolean, size: number): string {
  if (isBinary) return `<binary ${formatBytes(size)}>`;
  const clean = payload.replace(/\s+/g, " ").trim();
  if (!clean) return "(empty)";
  return clean.length > 140 ? `${clean.slice(0, 140)}…` : clean;
}

function pairsToHeaderMap(pairs: HeaderPair[]): Record<string, string> | undefined {
  const out: Record<string, string> = {};
  let count = 0;
  for (const p of pairs) {
    const k = p.key.trim();
    if (!k) continue;
    out[k] = p.value;
    count++;
  }
  return count > 0 ? out : undefined;
}

function headerMapToPairs(headers?: Record<string, string>): HeaderPair[] {
  if (!headers) return [];
  return Object.entries(headers).map(([key, value], idx) => ({
    id: Date.now() + idx,
    key,
    value,
  }));
}

export default function NatsWorkbench({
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
  const resolveTab = (t?: string): WorkbenchTab => {
    if (t === "subscriptions" || t === "subs") return "subscriptions";
    if (t === "clients") return "clients";
    if (t === "quickstart" || t === "runtime") return "quickstart";
    return "stream";
  };

  const [activeTab, setActiveTab] = useState<WorkbenchTab>(() => resolveTab(initialTab));
  const running = service.state === "running";

  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);

  // Live Stream state
  const [subjectFilter, setSubjectFilter] = useState(">");
  const [subjectFilterInput, setSubjectFilterInput] = useState(">");
  const [searchQuery, setSearchQuery] = useState("");
  const [streaming, setStreaming] = useState(true);
  const [messages, setMessages] = useState<NatsHistoryMessage[]>([]);
  const [totalInRing, setTotalInRing] = useState(0);
  const [subjects, setSubjects] = useState<NatsSubjectSummary[]>([]);
  const [selectedMessage, setSelectedMessage] = useState<NatsHistoryMessage | null>(null);
  const [payloadViewMode, setPayloadViewMode] = useState<"formatted" | "hex">("formatted");
  const lastSeqRef = useRef<number>(0);
  const pollEpochRef = useRef<number>(0);

  // Subscriptions tab state
  const [subscriptions, setSubscriptions] = useState<NatsSubscriptionView[]>([]);
  const [subFilter, setSubFilter] = useState("");
  const [selectedSub, setSelectedSub] = useState<NatsSubscriptionView | null>(null);

  // Clients tab state
  const [clients, setClients] = useState<NatsClientView[]>([]);
  const [connectedCount, setConnectedCount] = useState(0);
  const [clientFilter, setClientFilter] = useState("");
  const [selectedClient, setSelectedClient] = useState<NatsClientView | null>(null);

  // Publish Drawer state
  const [publishOpen, setPublishOpen] = useState(false);
  const [pubSubject, setPubSubject] = useState("orders.created");
  const [pubReplyTo, setPubReplyTo] = useState("");
  const [pubHeaders, setPubHeaders] = useState<HeaderPair[]>([
    { id: 1, key: "Content-Type", value: "application/json" },
  ]);
  const [pubPayload, setPubPayload] = useState('{\n  "order_id": "ORD-10999",\n  "amount_cents": 4900\n}');
  const [publishing, setPublishing] = useState(false);

  // Request-Reply Tester Drawer state
  const [requestOpen, setRequestOpen] = useState(false);
  const [reqSubject, setReqSubject] = useState("rpc.pricing.quote");
  const [reqTimeoutMs, setReqTimeoutMs] = useState("2000");
  const [reqHeaders, setReqHeaders] = useState<HeaderPair[]>([
    { id: 1, key: "X-Caller", value: "midbox-console" },
  ]);
  const [reqPayload, setReqPayload] = useState('{\n  "sku": "MIDBOX-PRO-01",\n  "qty": 2\n}');
  const [requesting, setRequesting] = useState(false);
  const [reqResult, setReqResult] = useState<NatsRequestResponse | null>(null);

  // Quick Publish Bottom Dock (⌘J) state
  const [dockOpen, setDockOpen] = useState(false);
  const [quickSubject, setQuickSubject] = useState("orders.created");
  const [quickPayload, setQuickPayload] = useState('{"order_id":"ORD-10501","status":"new"}');
  const [publishHistory, setPublishHistory] = useState<PublishHistoryEntry[]>([]);
  const dockLogRef = useRef<HTMLDivElement | null>(null);

  // Quick Start state
  const [snippetLang, setSnippetLang] = useState<SnippetLang>("cli");
  const [seeding, setSeeding] = useState(false);
  const [confirmClearOpen, setConfirmClearOpen] = useState(false);
  const [clearingHistory, setClearingHistory] = useState(false);

  const inspect = useCallback(
    <T,>(action: string, params: Record<string, unknown> = {}) =>
      api.inspectService<T>(project, service.meta.type, action, params),
    [project, service.meta.type],
  );

  const loadSubjects = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<NatsSubjectsResponse>("subjects");
      setSubjects(res.subjects || []);
    } catch {
      // background poll errors are non-fatal
    }
  }, [inspect, running]);

  const loadSubscriptions = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<NatsSubscriptionsResponse>("subscriptions");
      setSubscriptions(res.subscriptions || []);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, onToast, running]);

  const loadClients = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<NatsClientsResponse>("clients");
      setClients(res.clients || []);
      setConnectedCount(res.connected || 0);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, onToast, running]);

  const pollMessages = useCallback(
    async (reset = false, filterOverride?: string, qOverride?: string) => {
      if (!running) return;
      const activeFilter = (filterOverride ?? subjectFilter).trim() || ">";
      const activeQ = (qOverride ?? searchQuery).trim();
      const epoch = reset ? ++pollEpochRef.current : pollEpochRef.current;
      const since = reset ? 0 : lastSeqRef.current;
      try {
        const res = await inspect<NatsMessagesResponse>("messages", {
          since_seq: since,
          subject: activeFilter,
          q: activeQ,
          limit: 300,
        });
        if (epoch !== pollEpochRef.current) return;
        if (typeof res.total_in_ring === "number") {
          setTotalInRing(res.total_in_ring);
        }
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
    [inspect, running, subjectFilter, searchQuery],
  );

  // Reset state on project / running state transitions
  useEffect(() => {
    pollEpochRef.current += 1;
    lastSeqRef.current = 0;
    setSelectedMessage(null);
    setSelectedSub(null);
    setSelectedClient(null);
    if (!running) {
      setMessages([]);
      setTotalInRing(0);
      setSubjects([]);
      setSubscriptions([]);
      setClients([]);
      setConnectedCount(0);
      return;
    }
    void loadSubjects();
    void loadSubscriptions();
    void loadClients();
  }, [project, running]); // eslint-disable-line react-hooks/exhaustive-deps

  // Reload ring when subjectFilter or searchQuery changes
  useEffect(() => {
    if (!running) return;
    lastSeqRef.current = 0;
    void pollMessages(true, subjectFilter, searchQuery);
  }, [project, subjectFilter, searchQuery, running, pollMessages]);

  // Live polling loop
  useEffect(() => {
    if (!running || !streaming) return;
    const id = window.setInterval(() => {
      void pollMessages(false);
      void loadSubjects();
      if (activeTab === "subscriptions") {
        void loadSubscriptions();
      } else if (activeTab === "clients") {
        void loadClients();
      }
    }, 1200);
    return () => window.clearInterval(id);
  }, [running, streaming, activeTab, pollMessages, loadSubjects, loadSubscriptions, loadClients]);

  // Refresh secondary tabs on tab switch
  useEffect(() => {
    if (!running) return;
    if (activeTab === "subscriptions") void loadSubscriptions();
    if (activeTab === "clients") void loadClients();
    if (activeTab === "stream") void loadSubjects();
  }, [activeTab, running, loadSubscriptions, loadClients, loadSubjects]);

  useEffect(() => {
    if (dockLogRef.current) {
      dockLogRef.current.scrollTop = dockLogRef.current.scrollHeight;
    }
  }, [publishHistory, dockOpen]);

  const publishMessage = async (
    subject: string,
    payload: string,
    replyTo?: string,
    headers?: Record<string, string>,
    payloadB64?: string,
  ): Promise<boolean> => {
    const cleanSubject = subject.trim();
    if (!cleanSubject) {
      onToast("Subject is required", true);
      return false;
    }
    if (cleanSubject.includes("*") || cleanSubject.includes(">") || /\s/.test(cleanSubject)) {
      onToast("Publish subject cannot contain wildcards (* or >) or whitespace", true);
      return false;
    }
    try {
      const params: Record<string, unknown> = {
        subject: cleanSubject,
      };
      if (replyTo && replyTo.trim()) {
        params.reply_to = replyTo.trim();
      }
      if (headers && Object.keys(headers).length > 0) {
        params.headers = headers;
      }
      if (payloadB64) {
        params.payload_b64 = payloadB64;
      } else {
        params.payload = payload;
      }
      const res = await inspect<NatsPublishResponse>("publish", params);
      setPublishHistory((prev) => [
        ...prev.slice(-40),
        {
          id: Date.now() + Math.random(),
          ts: formatClock(new Date().toISOString()),
          subject: cleanSubject,
          replyTo: replyTo?.trim() || undefined,
          headersCount: res.headers_count ?? 0,
          payload: payloadB64 ? `<binary ${formatBytes(res.size ?? 0)}>` : payload,
          matched: res.matched_subscribers ?? 0,
        },
      ]);
      onToast(
        `Published to ${cleanSubject} (${res.matched_subscribers ?? 0} sub${res.matched_subscribers === 1 ? "" : "s"})`,
      );
      void pollMessages(false);
      void loadSubjects();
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
      const ok = await publishMessage(
        pubSubject,
        pubPayload,
        pubReplyTo,
        pairsToHeaderMap(pubHeaders),
      );
      if (ok) setPublishOpen(false);
    } finally {
      setPublishing(false);
    }
  };

  const handleRequestSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const cleanSubject = reqSubject.trim();
    if (!cleanSubject) {
      onToast("Subject is required", true);
      return;
    }
    setRequesting(true);
    setReqResult(null);
    try {
      const timeoutMs = Math.max(50, Math.min(30000, Number(reqTimeoutMs) || 2000));
      const res = await inspect<NatsRequestResponse>("request", {
        subject: cleanSubject,
        payload: reqPayload,
        headers: pairsToHeaderMap(reqHeaders),
        timeout_ms: timeoutMs,
      });
      setReqResult(res);
      if (res.status === "ok") {
        onToast(`Reply received in ${res.latency_ms}ms`);
      } else if (res.status === "no_responders") {
        onToast("503 No Responders on subject", true);
      } else {
        onToast(res.error || "Request timed out", true);
      }
      void pollMessages(false);
      void loadSubjects();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setRequesting(false);
    }
  };

  const handleQuickPublishSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    await publishMessage(quickSubject, quickPayload);
  };

  const openPublishDrawerWith = (preset?: {
    subject: string;
    replyTo?: string;
    headers?: Record<string, string>;
    payload: string;
  }) => {
    if (preset) {
      setPubSubject(preset.subject);
      setPubReplyTo(preset.replyTo || "");
      setPubHeaders(headerMapToPairs(preset.headers));
      setPubPayload(preset.payload);
    }
    setPublishOpen(true);
  };

  const handleClearHistory = async () => {
    setClearingHistory(true);
    try {
      await inspect("clear_history");
      setConfirmClearOpen(false);
      lastSeqRef.current = 0;
      setMessages([]);
      setTotalInRing(0);
      setSubjects([]);
      setSelectedMessage(null);
      onToast("Cleared NATS message history");
      void onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setClearingHistory(false);
    }
  };

  const handleKickClient = async (clientId: number, clientName: string) => {
    try {
      await inspect("kick_client", { client_id: clientId });
      onToast(`Kicked client ${clientName} (#${clientId})`);
      if (selectedClient?.id === clientId) {
        setSelectedClient(null);
      }
      await Promise.all([loadClients(), loadSubscriptions(), onRefresh()]);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleSeedDemo = async () => {
    setSeeding(true);
    try {
      const res = await inspect<NatsSeedResponse>("seed_demo");
      if (typeof res.ring_size === "number") {
        setTotalInRing(res.ring_size);
      }
      onToast(`Seeded ${res.published} demo NATS messages`);
      lastSeqRef.current = 0;
      await Promise.all([
        pollMessages(true, subjectFilter, searchQuery),
        loadSubjects(),
        onRefresh(),
      ]);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setSeeding(false);
    }
  };

  const applySubjectFilter = (next: string) => {
    const clean = next.trim() || ">";
    setSubjectFilter(clean);
    setSubjectFilterInput(clean);
  };

  // Build subject & wildcard prefix channel tree for LiveStreamDeck left rail
  const channelItems = useMemo<BrowserItem[]>(() => {
    const totalMsgs = subjects.reduce((acc, s) => acc + s.msg_count, 0);
    const items: BrowserItem[] = [
      {
        id: ">",
        label: "> (All Subjects)",
        badge: totalMsgs > 0 ? String(totalMsgs) : undefined,
      },
    ];

    const prefixCounts = new Map<string, number>();
    for (const s of subjects) {
      const dot = s.subject.indexOf(".");
      if (dot > 0) {
        const prefix = `${s.subject.slice(0, dot)}.>`;
        prefixCounts.set(prefix, (prefixCounts.get(prefix) || 0) + Math.max(1, s.msg_count));
      }
    }

    const sortedPrefixes = Array.from(prefixCounts.entries()).sort(([a], [b]) =>
      a.localeCompare(b),
    );
    for (const [prefix, count] of sortedPrefixes) {
      items.push({
        id: prefix,
        label: prefix,
        badge: String(count),
      });
    }

    for (const s of subjects) {
      items.push({
        id: s.subject,
        label: s.subject,
        badge: s.subscribers > 0 ? `${s.subscribers} sub · ${s.msg_count}` : String(s.msg_count),
      });
    }

    if (subjectFilter && !items.some((it) => it.id === subjectFilter)) {
      items.splice(1, 0, {
        id: subjectFilter,
        label: subjectFilter,
        badge: "filter",
      });
    }

    return items;
  }, [subjects, subjectFilter]);

  const streamEvents = useMemo<StreamEventRow[]>(() => {
    return messages.map((m) => {
      const hdrCount = m.headers ? Object.keys(m.headers).length : 0;
      const metaParts: string[] = [];
      if (hdrCount > 0) metaParts.push(`H:${hdrCount}`);
      if (m.reply_to) metaParts.push("REQ");
      if (m.status) metaParts.push(m.status);
      metaParts.push(formatBytes(m.size));
      return {
        id: String(m.seq),
        timestamp: formatClock(m.ts),
        source: m.subject,
        meta: metaParts.join(" · "),
        preview: compactPreview(m.payload, m.is_binary, m.size),
      };
    });
  }, [messages]);

  const messageById = useMemo(() => {
    const map = new Map<string, NatsHistoryMessage>();
    for (const m of messages) map.set(String(m.seq), m);
    return map;
  }, [messages]);

  const filteredSubs = useMemo(() => {
    const q = subFilter.trim().toLowerCase();
    if (!q) return subscriptions;
    return subscriptions.filter(
      (s) =>
        s.subject.toLowerCase().includes(q) ||
        s.queue_group.toLowerCase().includes(q) ||
        s.client_name.toLowerCase().includes(q) ||
        String(s.client_id).includes(q),
    );
  }, [subscriptions, subFilter]);

  const filteredClients = useMemo(() => {
    const q = clientFilter.trim().toLowerCase();
    if (!q) return clients;
    return clients.filter(
      (c) =>
        c.name.toLowerCase().includes(q) ||
        String(c.id).includes(q) ||
        c.lang.toLowerCase().includes(q) ||
        c.remote_addr.toLowerCase().includes(q) ||
        c.subscriptions.some((s) => s.subject.toLowerCase().includes(q)),
    );
  }, [clients, clientFilter]);

  const configuredToken = String(service.options?.auth_token ?? "");
  const configuredUser = String(service.options?.username ?? "");

  const snippetCode = useMemo(() => {
    const host = service.host || "127.0.0.1";
    const port = service.port || 4222;
    const url = configuredToken
      ? `nats://${configuredToken}@${host}:${port}`
      : configuredUser
        ? `nats://${configuredUser}:<password>@${host}:${port}`
        : `nats://${host}:${port}`;

    switch (snippetLang) {
      case "cli":
        return `# Subscribe to all orders events (wildcards * and >)
nats -s "${url}" sub "orders.>"

# Publish a JSON event with NATS headers
nats -s "${url}" pub orders.created '{"order_id":"ORD-10482","amount_cents":14900}' \\
  -H "X-Trace-Id:trc-001" -H "Content-Type:application/json"

# Queue group worker pool & Request-Reply
nats -s "${url}" reply --queue workers rpc.pricing.quote '{"price":42,"currency":"USD"}'
nats -s "${url}" req rpc.pricing.quote '{"sku":"MIDBOX-PRO-01","qty":1}'`;

      case "go":
        return `package main

import (
\t"fmt"
\t"time"
\t"github.com/nats-io/nats.go"
)

func main() {
\tnc, err := nats.Connect("${url}", nats.Name("go-worker"))
\tif err != nil {
\t\tpanic(err)
\t}
\tdefer nc.Close()

\t// Queue group responder
\t_, _ = nc.QueueSubscribe("rpc.pricing.quote", "workers", func(m *nats.Msg) {
\t\t_ = m.Respond([]byte(\`{"price":42,"currency":"USD"}\`))
\t})
\t_ = nc.Flush()

\t// Request with headers (returns nats.ErrNoResponders instantly if no subscriber)
\tmsg := nats.NewMsg("rpc.pricing.quote")
\tmsg.Header.Set("X-Trace-Id", "trc-go-1")
\tmsg.Data = []byte(\`{"sku":"MIDBOX-PRO-01","qty":2}\`)
\treply, err := nc.RequestMsg(msg, 2*time.Second)
\tif err != nil {
\t\tpanic(err)
\t}
\tfmt.Printf("Reply: %s\\n", reply.Data)
}`;

      case "python":
        return `import asyncio
import nats

async def main():
    nc = await nats.connect("${url}", name="py-service")

    async def on_quote(msg):
        print("Received:", msg.subject, msg.headers, msg.data.decode())
        await msg.respond(b'{"price":42,"currency":"USD"}')

    await nc.subscribe("rpc.pricing.quote", queue="workers", cb=on_quote)
    await nc.flush()

    resp = await nc.request(
        "rpc.pricing.quote",
        b'{"sku":"MIDBOX-PRO-01","qty":1}',
        headers={"X-Caller": "py-service"},
        timeout=2.0,
    )
    print("Reply:", resp.data.decode())
    await nc.drain()

asyncio.run(main())`;

      case "js":
        return `import { connect, headers, StringCodec } from "nats";

const sc = StringCodec();
const nc = await connect({ servers: "${url}", name: "node-service" });

const sub = nc.subscribe("orders.>");
(async () => {
  for await (const m of sub) {
    console.log(m.subject, sc.decode(m.data), m.headers?.get("X-Trace-Id"));
  }
})();

const h = headers();
h.set("X-Trace-Id", "trc-js-1");
nc.publish("orders.created", sc.encode(JSON.stringify({ order_id: "ORD-10502" })), { headers: h });
await nc.flush();`;
    }
  }, [service.host, service.port, configuredToken, configuredUser, snippetLang]);

  const natsUrl = `nats://${service.host || "127.0.0.1"}:${service.port || 4222}`;

  const runtimeRows = useMemo(() => {
    const extra = (service.metrics.extra ?? {}) as Record<string, unknown>;
    const maxPayloadKB = Number(
      extra.max_payload_kb ?? service.options?.max_payload_kb ?? 1024,
    );
    const maxRing = Number(
      extra.max_message_ring ?? service.options?.max_message_ring ?? 1000,
    );
    const ringCount = Number(extra.ring_messages ?? service.metrics.item_count ?? 0);
    const persistHistory = Boolean(
      extra.persist_history ?? service.options?.persist_history ?? true,
    );
    const inMsgs = Number(extra.in_msgs ?? 0);
    const outMsgs = Number(extra.out_msgs ?? 0);
    const inBytes = Number(extra.in_bytes ?? 0);
    const outBytes = Number(extra.out_bytes ?? 0);
    const subsCount = Number(extra.subscriptions ?? subscriptions.length);
    const subjectsCount = Number(extra.subjects_count ?? subjects.length);

    const authLabel = configuredToken
      ? "Auth Token required (configured)"
      : configuredUser
        ? `Username / Password (user: ${configuredUser})`
        : "Anonymous allowed";

    const rows: Array<{ key: string; value: ReactNode }> = [
      {
        key: "NATS URL",
        value: (
          <div className="flex items-center justify-between gap-2">
            <span>{natsUrl}</span>
            <Button size="xs" variant="subtle" onClick={() => onCopy(natsUrl)}>
              <Copy className="w-3 h-3" />
              <span>Copy</span>
            </Button>
          </div>
        ),
      },
      { key: "Authentication", value: authLabel },
      { key: "Protocol", value: service.meta.protocol },
      { key: "Engine", value: service.meta.engine },
      { key: "Server ID", value: String(extra.server_id || "-") },
      { key: "Max Payload", value: `${maxPayloadKB.toLocaleString()} KB` },
      {
        key: "History Ring",
        value: `${ringCount.toLocaleString()} / ${maxRing.toLocaleString()} messages`,
      },
      {
        key: "Persistence",
        value: persistHistory ? "Enabled (history.jsonl)" : "In-memory only",
      },
      {
        key: "Traffic (In / Out)",
        value: `${inMsgs.toLocaleString()} msgs (${formatBytes(inBytes)}) in · ${outMsgs.toLocaleString()} msgs (${formatBytes(outBytes)}) out`,
      },
      {
        key: "Subscriptions / Subjects",
        value: `${subsCount.toLocaleString()} active · ${subjectsCount.toLocaleString()} seen`,
      },
      { key: "Data Directory", value: service.data_dir || "-" },
      { key: "Uptime", value: formatDuration(service.metrics.uptime_seconds || 0) },
    ];
    return rows;
  }, [
    configuredToken,
    configuredUser,
    natsUrl,
    onCopy,
    service,
    subjects.length,
    subscriptions.length,
  ]);

  const lastPub = publishHistory[publishHistory.length - 1];

  const renderHeaderEditor = (
    pairs: HeaderPair[],
    setPairs: React.Dispatch<React.SetStateAction<HeaderPair[]>>,
  ) => (
    <div className="flex flex-col gap-1.5">
      <div className="flex items-center justify-between">
        <span className="text-[12px] font-medium text-muted">Headers (NATS/1.0)</span>
        <Button
          type="button"
          size="xs"
          variant="subtle"
          onClick={() =>
            setPairs((prev) => [...prev, { id: Date.now() + Math.random(), key: "", value: "" }])
          }
        >
          <Plus className="w-3 h-3" />
          <span>Add Header</span>
        </Button>
      </div>
      {pairs.length === 0 ? (
        <div className="text-[11.5px] text-faint font-mono px-2.5 py-2 border border-dashed border-line rounded-[7px]">
          No headers (sends plain PUB)
        </div>
      ) : (
        <div className="flex flex-col gap-1.5">
          {pairs.map((pair) => (
            <div key={pair.id} className="flex items-center gap-1.5">
              <input
                type="text"
                value={pair.key}
                onChange={(e) =>
                  setPairs((prev) =>
                    prev.map((p) => (p.id === pair.id ? { ...p, key: e.target.value } : p)),
                  )
                }
                placeholder="Header-Key"
                className="field-input font-mono w-[42%] h-7 !py-0 !px-2 text-[12px]"
              />
              <input
                type="text"
                value={pair.value}
                onChange={(e) =>
                  setPairs((prev) =>
                    prev.map((p) => (p.id === pair.id ? { ...p, value: e.target.value } : p)),
                  )
                }
                placeholder="Value"
                className="field-input font-mono flex-1 h-7 !py-0 !px-2 text-[12px]"
              />
              <IconButton
                type="button"
                subtle
                onClick={() => setPairs((prev) => prev.filter((p) => p.id !== pair.id))}
                title="Remove header"
                aria-label="Remove header"
              >
                <X className="w-3.5 h-3.5" />
              </IconButton>
            </div>
          ))}
        </div>
      )}
    </div>
  );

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
        value={quickSubject}
        onChange={(e) => setQuickSubject(e.target.value)}
        placeholder="orders.created"
        aria-label="Quick publish subject"
        className="field-input font-mono w-[170px] sm:w-[215px] h-6 !py-0 !px-2 text-[11.5px] shrink-0"
      />
      <input
        type="text"
        data-dock-focus={!compact ? "" : undefined}
        value={quickPayload}
        onChange={(e) => setQuickPayload(e.target.value)}
        placeholder='{"order_id":"ORD-10501"} or text payload'
        aria-label="Quick publish payload"
        className="flex-1 min-w-0 border-0 bg-transparent outline-none font-mono text-[12px] text-ink placeholder:text-faint"
      />
      <Button type="submit" variant={compact ? "default" : "primary"} size="xs">
        <Send className="w-3 h-3" />
        <span>Send</span>
      </Button>
    </form>
  );

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          { id: "stream", label: "Live Stream", badge: running ? totalInRing : undefined },
          {
            id: "subscriptions",
            label: "Subscriptions",
            badge: running ? subscriptions.length : undefined,
          },
          { id: "clients", label: "Clients", badge: running ? connectedCount : undefined },
          { id: "quickstart", label: "Quick Start" },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          const next = id as WorkbenchTab;
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "quickstart"}
        contextSlot={
          activeTab === "stream" ? (
            <form
              onSubmit={(e) => {
                e.preventDefault();
                applySubjectFilter(subjectFilterInput);
              }}
              className="flex items-center gap-1.5"
            >
              <input
                type="text"
                value={subjectFilterInput}
                onChange={(e) => setSubjectFilterInput(e.target.value)}
                onBlur={() => {
                  if (subjectFilterInput.trim() !== subjectFilter) {
                    applySubjectFilter(subjectFilterInput);
                  }
                }}
                placeholder="Subject filter (>, orders.*, telemetry.>)"
                aria-label="NATS subject wildcard filter"
                className="field-input font-mono h-7 w-[175px] sm:w-[225px] !py-0 !px-2 text-[12px] shadow-xs"
              />
            </form>
          ) : undefined
        }
        actions={
          <>
            <Button
              size="sm"
              disabled={!running}
              onClick={() => {
                setReqResult(null);
                setRequestOpen(true);
              }}
            >
              <ArrowLeftRight className="w-3.5 h-3.5" />
              <span>Request</span>
            </Button>
            <Button
              size="sm"
              variant="primary"
              disabled={!running}
              onClick={() => openPublishDrawerWith()}
            >
              <Send className="w-3.5 h-3.5" />
              <span>Publish</span>
            </Button>
          </>
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
        dock={{
          title: "Quick Publish",
          summary: lastPub
            ? `${lastPub.subject} · ${lastPub.matched} sub${lastPub.matched === 1 ? "" : "s"}`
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
                  <div className="text-faint text-[12px]">
                    Enter a NATS subject and payload below, then press Enter to publish directly to
                    the server.
                  </div>
                ) : (
                  publishHistory.map((entry) => (
                    <div key={entry.id} className="flex items-center gap-2 text-[11.5px]">
                      <span className="text-faint shrink-0">{entry.ts}</span>
                      {entry.headersCount > 0 && (
                        <span className="px-1.5 py-0.5 rounded-[4px] bg-subtle border border-line text-muted text-[10px] shrink-0">
                          H:{entry.headersCount}
                        </span>
                      )}
                      <span className="text-ink font-medium shrink-0">{entry.subject}</span>
                      <span className="text-muted truncate flex-1">{entry.payload}</span>
                      <span className="text-faint text-[10.5px] shrink-0">
                        {entry.matched} sub{entry.matched === 1 ? "" : "s"}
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
            channelTitle="Subjects & Wildcards"
            channels={channelItems}
            selectedChannel={subjectFilter}
            onSelectChannel={(id) => applySubjectFilter(id)}
            streaming={streaming}
            onToggleStreaming={() => setStreaming((s) => !s)}
            filter={searchQuery}
            onFilterChange={setSearchQuery}
            onClear={() => {
              if (totalInRing === 0 && messages.length === 0) return;
              setConfirmClearOpen(true);
            }}
            events={streamEvents}
            summary={
              subjectFilter !== ">" || searchQuery.trim() !== ""
                ? `${messages.length} of ${totalInRing}`
                : `${totalInRing} in ring`
            }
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
                <Button
                  size="sm"
                  variant="subtle"
                  disabled={seeding}
                  onClick={() => void handleSeedDemo()}
                >
                  <Sparkles className="w-3 h-3" />
                  <span>Seed Demo</span>
                </Button>
                <IconButton
                  subtle
                  onClick={() => {
                    lastSeqRef.current = 0;
                    void pollMessages(true);
                    void loadSubjects();
                  }}
                  title="Reload history ring"
                  aria-label="Reload history ring"
                >
                  <RefreshCw className="w-3.5 h-3.5" />
                </IconButton>
              </>
            }
            emptyText={
              messages.length === 0
                ? 'No NATS messages matching this subject filter yet. Click "Seed Demo" or publish below (⌘J).'
                : "No messages match the current search query."
            }
          />
        )}

        {activeTab === "subscriptions" && (
          <ResourceTable
            title="Active Subscriptions & Queue Groups"
            filter={subFilter}
            filterPlaceholder="Filter subject, queue group, or client..."
            onFilterChange={setSubFilter}
            summary={`${filteredSubs.length} of ${subscriptions.length} subscriptions`}
            actions={
              <IconButton
                subtle
                onClick={() => void loadSubscriptions()}
                title="Refresh subscriptions"
                aria-label="Refresh subscriptions"
              >
                <RefreshCw className="w-3.5 h-3.5" />
              </IconButton>
            }
            columns={[
              {
                key: "subject",
                header: "Subject",
                render: (row) => (
                  <span className="text-ink font-medium inline-flex items-center gap-1.5">
                    <Layers className="w-3 h-3 text-muted shrink-0" />
                    <span className="break-all">{row.subject}</span>
                  </span>
                ),
              },
              {
                key: "queue_group",
                header: "Queue Group",
                width: "150px",
                render: (row) =>
                  row.queue_group ? (
                    <span className="text-[11px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-ink">
                      {row.queue_group}
                    </span>
                  ) : (
                    <span className="text-faint">-</span>
                  ),
              },
              {
                key: "client",
                header: "Client",
                width: "180px",
                render: (row) => (
                  <span className="text-muted">
                    {row.client_name}{" "}
                    <span className="text-faint">#{row.client_id}</span>
                  </span>
                ),
              },
              {
                key: "sid",
                header: "SID",
                width: "80px",
                render: (row) => <span className="text-faint">{row.sid}</span>,
              },
              {
                key: "delivered",
                header: "Delivered",
                width: "100px",
                align: "right",
                render: (row) => (
                  <span className="text-ink font-medium">
                    {row.delivered_count.toLocaleString()}
                  </span>
                ),
              },
              {
                key: "max_msgs",
                header: "Auto-Unsub",
                width: "100px",
                align: "right",
                render: (row) => (
                  <span className="text-faint">
                    {row.max_msgs && row.max_msgs > 0 ? `max ${row.max_msgs}` : "∞"}
                  </span>
                ),
              },
            ]}
            rows={filteredSubs}
            rowKey={(row) => `${row.client_id}:${row.sid}`}
            selectedKey={selectedSub ? `${selectedSub.client_id}:${selectedSub.sid}` : null}
            onRowClick={(row) => setSelectedSub(row)}
            emptyText={`No active subscriptions. Subscribe via nats -s nats://${service.host}:${service.port} sub ">" to see live subjects and queue groups.`}
          />
        )}

        {activeTab === "clients" && (
          <ResourceTable
            title="Connected NATS Clients"
            filter={clientFilter}
            filterPlaceholder="Filter client name, ID, lang, IP, or subject..."
            onFilterChange={setClientFilter}
            summary={`${connectedCount} online`}
            actions={
              <IconButton
                subtle
                onClick={() => void loadClients()}
                title="Refresh clients"
                aria-label="Refresh clients"
              >
                <RefreshCw className="w-3.5 h-3.5" />
              </IconButton>
            }
            columns={[
              {
                key: "id",
                header: "ID",
                width: "70px",
                render: (row) => <span className="text-faint">#{row.id}</span>,
              },
              {
                key: "name",
                header: "Name",
                render: (row) => <span className="text-ink font-medium">{row.name}</span>,
              },
              {
                key: "lang",
                header: "Client SDK",
                width: "140px",
                render: (row) => (
                  <span className="text-[11px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
                    {row.lang || "raw"}
                    {row.version ? ` ${row.version}` : ""}
                  </span>
                ),
              },
              {
                key: "remote",
                header: "Remote Addr",
                width: "155px",
                render: (row) => <span className="text-muted">{row.remote_addr || "-"}</span>,
              },
              {
                key: "subs",
                header: "Subs",
                width: "68px",
                align: "right",
                render: (row) => <span className="text-ink font-medium">{row.subs}</span>,
              },
              {
                key: "in_msgs",
                header: "In Msgs",
                width: "88px",
                align: "right",
                render: (row) => <span className="text-muted">{row.in_msgs.toLocaleString()}</span>,
              },
              {
                key: "out_msgs",
                header: "Out Msgs",
                width: "88px",
                align: "right",
                render: (row) => (
                  <span className="text-muted">{row.out_msgs.toLocaleString()}</span>
                ),
              },
              {
                key: "uptime",
                header: "Connected",
                width: "88px",
                align: "right",
                render: (row) => (
                  <span className="text-faint">{formatDuration(row.connected_seconds)}</span>
                ),
              },
              {
                key: "actions",
                header: "",
                width: "76px",
                align: "right",
                render: (row) => (
                  <Button
                    size="xs"
                    variant="danger"
                    onClick={(e) => {
                      e.stopPropagation();
                      void handleKickClient(row.id, row.name);
                    }}
                  >
                    <UserX className="w-3 h-3" />
                    <span>Kick</span>
                  </Button>
                ),
              },
            ]}
            rows={filteredClients}
            rowKey={(row) => String(row.id)}
            selectedKey={selectedClient ? String(selectedClient.id) : null}
            onRowClick={(row) => setSelectedClient(row)}
            emptyText={`No NATS clients connected yet. Connect to nats://${service.host}:${service.port}.`}
          />
        )}

        {activeTab === "quickstart" && (
          <div className="flex-1 overflow-y-auto min-h-0">
            <div className="w-full max-w-[980px] mx-auto flex flex-col gap-4 pb-4">
              {/* Live Metrics */}
              <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Connected Clients</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {service.metrics.connections.toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Throughput</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {Math.round(service.metrics.ops_per_sec).toLocaleString()}{" "}
                    <span className="text-[11.5px] font-normal text-muted">ops/s</span>
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">History Ring</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {service.metrics.item_count.toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">History Storage</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {formatBytes(service.metrics.storage_bytes)}
                  </div>
                </div>
              </div>

              {/* Quick Actions */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
                <div>
                  <div className="text-[13.5px] font-semibold text-ink">
                    Quick Start &amp; Demo Data
                  </div>
                  <div className="text-[12px] text-muted mt-0.5">
                    Seed sample orders, inventory, telemetry, and RPC subjects with NATS/1.0 headers
                    persisted to history.jsonl.
                  </div>
                </div>
                <div className="flex items-center gap-2 flex-wrap">
                  <Button
                    size="sm"
                    variant="primary"
                    disabled={!running || seeding}
                    onClick={() => void handleSeedDemo()}
                  >
                    <Sparkles className="w-3.5 h-3.5" />
                    <span>{seeding ? "Seeding..." : "Seed Demo"}</span>
                  </Button>
                  <Button size="sm" disabled={!running} onClick={() => openPublishDrawerWith()}>
                    <Send className="w-3.5 h-3.5" />
                    <span>Publish</span>
                  </Button>
                  <Button
                    size="sm"
                    disabled={!running}
                    onClick={() => {
                      setReqResult(null);
                      setRequestOpen(true);
                    }}
                  >
                    <ArrowLeftRight className="w-3.5 h-3.5" />
                    <span>Request-Reply</span>
                  </Button>
                </div>
              </div>

              {/* Client SDK & CLI Snippets */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
                <div className="flex items-center justify-between gap-2 flex-wrap">
                  <div className="flex items-center gap-2">
                    <PlugZap className="w-4 h-4 text-muted" />
                    <span className="text-[13.5px] font-semibold text-ink">
                      Connect Official NATS Clients
                    </span>
                  </div>
                  <SegmentedTabs
                    items={[
                      { id: "cli", label: "nats CLI" },
                      { id: "go", label: "nats.go" },
                      { id: "python", label: "nats.py" },
                      { id: "js", label: "nats.js" },
                    ]}
                    value={snippetLang}
                    onChange={(id) => setSnippetLang(id as SnippetLang)}
                  />
                </div>
                <JsonCodeBlock
                  label={
                    snippetLang === "cli"
                      ? "SHELL"
                      : snippetLang === "go"
                        ? "GO"
                        : snippetLang === "python"
                          ? "PYTHON"
                          : "TYPESCRIPT / NODE"
                  }
                  value={snippetCode}
                  onCopy={onCopy}
                />
              </div>

              <KeyValueTable
                keyHeader="Runtime Property"
                valueHeader="Value"
                rows={runtimeRows}
              />
            </div>
          </div>
        )}
      </WorkbenchShell>

      {/* SlideDrawer 1: Live Stream Message Inspector */}
      <SlideDrawer
        open={selectedMessage !== null}
        title={selectedMessage ? selectedMessage.subject : "Message"}
        subtitle={
          selectedMessage
            ? `seq #${selectedMessage.seq} · ${formatBytes(selectedMessage.size)}${selectedMessage.reply_to ? ` · reply-to ${selectedMessage.reply_to}` : ""}`
            : undefined
        }
        size="lg"
        onClose={() => setSelectedMessage(null)}
        headerActions={
          selectedMessage && (
            <IconButton
              subtle
              onClick={() => onCopy(selectedMessage.subject)}
              title="Copy subject"
              aria-label="Copy subject"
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
                      subject: m.subject,
                      replyTo: m.reply_to,
                      headers: m.headers,
                      payload: m.payload,
                    });
                  }}
                >
                  Edit &amp; Republish
                </Button>
              )}
              <Button
                variant="primary"
                onClick={() => {
                  void publishMessage(
                    selectedMessage.subject,
                    selectedMessage.payload,
                    selectedMessage.reply_to,
                    selectedMessage.headers,
                    selectedMessage.is_binary ? selectedMessage.payload_b64 : undefined,
                  );
                }}
              >
                <Repeat2 className="w-3.5 h-3.5" />
                <span>{selectedMessage.is_binary ? "Republish Binary" : "Republish"}</span>
              </Button>
            </>
          )
        }
      >
        {selectedMessage && (
          <div className="flex flex-col gap-4">
            <KeyValueTable
              keyHeader="Envelope"
              valueHeader="Value"
              rows={[
                { key: "subject", value: selectedMessage.subject },
                { key: "reply_to", value: selectedMessage.reply_to || "-" },
                { key: "client_name", value: selectedMessage.client_name || "-" },
                { key: "size", value: formatBytes(selectedMessage.size) },
                { key: "timestamp", value: formatLocalTimestamp(selectedMessage.ts) },
                ...(selectedMessage.status
                  ? [{ key: "status", value: selectedMessage.status }]
                  : []),
              ]}
            />

            {selectedMessage.headers && Object.keys(selectedMessage.headers).length > 0 && (
              <div className="flex flex-col gap-2">
                <span className="text-[12px] font-semibold text-ink">
                  Headers ({Object.keys(selectedMessage.headers).length})
                </span>
                <KeyValueTable
                  keyHeader="Header"
                  valueHeader="Value"
                  rows={Object.entries(selectedMessage.headers).map(([k, v]) => ({
                    key: k,
                    value: v,
                  }))}
                />
              </div>
            )}

            <div className="flex items-center justify-between gap-2">
              <span className="text-[12px] font-semibold text-ink">Payload</span>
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
                value={formatHexDump(selectedMessage.payload_b64, selectedMessage.payload)}
                onCopy={onCopy}
                maxHeight="max-h-[340px]"
              />
            )}
          </div>
        )}
      </SlideDrawer>

      {/* SlideDrawer 2: Subscription Inspector */}
      <SlideDrawer
        open={selectedSub !== null}
        title={selectedSub ? selectedSub.subject : "Subscription"}
        subtitle={
          selectedSub
            ? `SID ${selectedSub.sid} · ${selectedSub.client_name} (#${selectedSub.client_id})`
            : undefined
        }
        size="md"
        onClose={() => setSelectedSub(null)}
        footer={
          selectedSub && (
            <>
              <Button
                onClick={() => {
                  const subj = selectedSub.subject;
                  setSelectedSub(null);
                  applySubjectFilter(subj);
                  setActiveTab("stream");
                  onTabNavigate?.("stream");
                }}
              >
                Filter in Live Stream
              </Button>
              {!selectedSub.subject.includes("*") && !selectedSub.subject.includes(">") && (
                <Button
                  variant="primary"
                  onClick={() => {
                    const subj = selectedSub.subject;
                    setSelectedSub(null);
                    openPublishDrawerWith({ subject: subj, payload: '{"ping":true}' });
                  }}
                >
                  <Send className="w-3.5 h-3.5" />
                  <span>Publish to Subject</span>
                </Button>
              )}
            </>
          )
        }
      >
        {selectedSub && (
          <KeyValueTable
            keyHeader="Subscription Field"
            valueHeader="Value"
            rows={[
              { key: "subject", value: selectedSub.subject },
              { key: "queue_group", value: selectedSub.queue_group || "(none · broadcast)" },
              { key: "sid", value: selectedSub.sid },
              { key: "client_id", value: `#${selectedSub.client_id}` },
              { key: "client_name", value: selectedSub.client_name },
              { key: "delivered_count", value: selectedSub.delivered_count.toLocaleString() },
              {
                key: "max_msgs",
                value: selectedSub.max_msgs && selectedSub.max_msgs > 0
                  ? String(selectedSub.max_msgs)
                  : "unlimited",
              },
            ]}
          />
        )}
      </SlideDrawer>

      {/* SlideDrawer 3: Client Inspector */}
      <SlideDrawer
        open={selectedClient !== null}
        title={selectedClient ? selectedClient.name : "Client"}
        subtitle={
          selectedClient
            ? `Client #${selectedClient.id} · ${selectedClient.lang || "raw"}${selectedClient.version ? ` ${selectedClient.version}` : ""}`
            : undefined
        }
        size="md"
        onClose={() => setSelectedClient(null)}
        footer={
          selectedClient && (
            <>
              <Button onClick={() => setSelectedClient(null)}>Close</Button>
              <Button
                variant="danger"
                onClick={() => void handleKickClient(selectedClient.id, selectedClient.name)}
              >
                <UserX className="w-3.5 h-3.5" />
                <span>Kick Client</span>
              </Button>
            </>
          )
        }
      >
        {selectedClient && (
          <div className="flex flex-col gap-4">
            <KeyValueTable
              keyHeader="Client Property"
              valueHeader="Value"
              rows={[
                { key: "id", value: `#${selectedClient.id}` },
                { key: "name", value: selectedClient.name },
                {
                  key: "sdk",
                  value: `${selectedClient.lang || "-"} ${selectedClient.version || ""}`.trim(),
                },
                { key: "remote_addr", value: selectedClient.remote_addr || "-" },
                {
                  key: "capabilities",
                  value: [
                    selectedClient.headers ? "headers" : "no-headers",
                    selectedClient.no_responders ? "no_responders" : "",
                    selectedClient.echo ? "echo" : "no-echo",
                    selectedClient.pedantic ? "pedantic" : "",
                  ]
                    .filter(Boolean)
                    .join(" · "),
                },
                {
                  key: "in_msgs / bytes",
                  value: `${selectedClient.in_msgs.toLocaleString()} (${formatBytes(selectedClient.in_bytes)})`,
                },
                {
                  key: "out_msgs / bytes",
                  value: `${selectedClient.out_msgs.toLocaleString()} (${formatBytes(selectedClient.out_bytes)})`,
                },
                { key: "connected_at", value: formatLocalTimestamp(selectedClient.connected_at) },
              ]}
            />

            <div className="flex flex-col gap-2">
              <span className="text-[12px] font-semibold text-ink">
                Active Subscriptions ({selectedClient.subscriptions.length})
              </span>
              <StructuredTable
                columns={[
                  {
                    key: "subject",
                    header: "Subject",
                    render: (s) => <span className="text-ink break-all">{s.subject}</span>,
                  },
                  {
                    key: "queue",
                    header: "Queue",
                    width: "110px",
                    render: (s) => <span className="text-muted">{s.queue_group || "-"}</span>,
                  },
                  {
                    key: "delivered",
                    header: "Delivered",
                    width: "84px",
                    align: "right",
                    render: (s) => <span className="text-muted">{s.delivered_count}</span>,
                  },
                ]}
                rows={selectedClient.subscriptions}
                rowKey={(s) => s.sid}
                emptyText="No active subscriptions on this connection."
              />
            </div>
          </div>
        )}
      </SlideDrawer>

      {/* SlideDrawer 4: Publish Message Form */}
      <SlideDrawer
        open={publishOpen}
        title="Publish Message"
        subtitle={`nats://${service.host}:${service.port}`}
        onClose={() => setPublishOpen(false)}
        footer={
          <>
            <Button onClick={() => setPublishOpen(false)}>Cancel</Button>
            <Button
              type="submit"
              form="nats-publish-form"
              variant="primary"
              disabled={publishing}
            >
              <Send className="w-3.5 h-3.5" />
              <span>{publishing ? "Publishing..." : "Publish"}</span>
            </Button>
          </>
        }
      >
        <form
          id="nats-publish-form"
          noValidate
          onSubmit={(e) => void handlePublishDrawerSubmit(e)}
          className="flex flex-col gap-4"
        >
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Subject</span>
            <input
              autoFocus
              type="text"
              required
              placeholder="orders.created"
              value={pubSubject}
              onChange={(e) => setPubSubject(e.target.value)}
              className="field-input font-mono"
            />
          </label>

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Reply-To (optional)</span>
            <input
              type="text"
              placeholder="_INBOX.reply.1"
              value={pubReplyTo}
              onChange={(e) => setPubReplyTo(e.target.value)}
              className="field-input font-mono"
            />
          </label>

          {renderHeaderEditor(pubHeaders, setPubHeaders)}

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">
              Payload (JSON or plain text)
            </span>
            <textarea
              rows={8}
              placeholder='{"order_id":"ORD-10482"}'
              value={pubPayload}
              onChange={(e) => setPubPayload(e.target.value)}
              className="field-input font-mono leading-relaxed"
            />
          </label>
        </form>
      </SlideDrawer>

      {/* SlideDrawer 5: Request-Reply Tester */}
      <SlideDrawer
        open={requestOpen}
        title="Request-Reply Tester"
        subtitle={`nats://${service.host}:${service.port}`}
        size="lg"
        onClose={() => setRequestOpen(false)}
        footer={
          <>
            {reqResult && (
              <Button variant="subtle" onClick={() => setReqResult(null)}>
                <Trash2 className="w-3.5 h-3.5" />
                <span>Clear Result</span>
              </Button>
            )}
            <Button onClick={() => setRequestOpen(false)}>Close</Button>
            <Button
              type="submit"
              form="nats-request-form"
              variant="primary"
              disabled={requesting}
            >
              <ArrowLeftRight className="w-3.5 h-3.5" />
              <span>{requesting ? "Waiting for Reply..." : "Send Request"}</span>
            </Button>
          </>
        }
      >
        <div className="flex flex-col gap-4">
          <form
            id="nats-request-form"
            noValidate
            onSubmit={(e) => void handleRequestSubmit(e)}
            className="flex flex-col gap-3.5"
          >
            <div className="grid grid-cols-1 sm:grid-cols-[1fr_120px] gap-3">
              <label className="flex flex-col gap-1">
                <span className="text-[12px] font-medium text-muted">Target Subject</span>
                <input
                  autoFocus
                  type="text"
                  required
                  placeholder="rpc.pricing.quote"
                  value={reqSubject}
                  onChange={(e) => setReqSubject(e.target.value)}
                  className="field-input font-mono"
                />
              </label>
              <label className="flex flex-col gap-1">
                <span className="text-[12px] font-medium text-muted">Timeout (ms)</span>
                <input
                  type="number"
                  min={50}
                  max={30000}
                  value={reqTimeoutMs}
                  onChange={(e) => setReqTimeoutMs(e.target.value)}
                  className="field-input font-mono tnum"
                />
              </label>
            </div>

            {renderHeaderEditor(reqHeaders, setReqHeaders)}

            <label className="flex flex-col gap-1">
              <span className="text-[12px] font-medium text-muted">Request Payload</span>
              <textarea
                rows={5}
                placeholder='{"sku":"MIDBOX-PRO-01","qty":1}'
                value={reqPayload}
                onChange={(e) => setReqPayload(e.target.value)}
                className="field-input font-mono leading-relaxed"
              />
            </label>
          </form>

          {reqResult && (
            <div className="border-t border-line pt-4 flex flex-col gap-3">
              <div className="flex items-center justify-between gap-2 flex-wrap">
                <div className="flex items-center gap-2">
                  <span className="text-[12.5px] font-semibold text-ink">Response</span>
                  <StatusPill
                    state={reqResult.status === "ok" ? "running" : "error"}
                    label={
                      reqResult.status === "ok"
                        ? `200 OK · ${reqResult.latency_ms}ms`
                        : reqResult.status === "no_responders"
                          ? `503 No Responders · ${reqResult.latency_ms}ms`
                          : `Timeout · ${reqResult.latency_ms}ms`
                    }
                  />
                </div>
                {reqResult.status === "ok" && (
                  <span className="text-[11.5px] font-mono text-faint tnum">
                    {formatBytes(reqResult.size)}
                  </span>
                )}
              </div>

              {reqResult.error ? (
                <div className="text-[12px] text-err bg-err-soft px-3 py-2.5 rounded-[8px] font-mono break-words">
                  {reqResult.error}
                </div>
              ) : (
                <>
                  {reqResult.headers && Object.keys(reqResult.headers).length > 0 && (
                    <KeyValueTable
                      keyHeader="Reply Header"
                      valueHeader="Value"
                      rows={Object.entries(reqResult.headers).map(([k, v]) => ({
                        key: k,
                        value: v,
                      }))}
                    />
                  )}
                  <JsonCodeBlock
                    value={
                      reqResult.is_binary
                        ? formatHexDump(reqResult.payload_b64, reqResult.payload)
                        : reqResult.payload
                    }
                    label={reqResult.is_binary ? "BINARY HEX" : undefined}
                    onCopy={onCopy}
                    maxHeight="max-h-[260px]"
                  />
                </>
              )}
            </div>
          )}
        </div>
      </SlideDrawer>

      {/* Clear Message History Confirmation Modal */}
      <Modal
        open={confirmClearOpen}
        title="Clear Message History"
        onClose={() => setConfirmClearOpen(false)}
      >
        <div className="px-[18px] py-4 flex flex-col gap-4">
          <p className="m-0 text-[13px] text-muted leading-relaxed">
            Delete all <strong className="text-ink font-mono">{totalInRing.toLocaleString()}</strong>{" "}
            persisted {totalInRing === 1 ? "message" : "messages"} from the NATS history ring? This
            action cannot be undone.
          </p>
          <div className="flex items-center justify-end gap-2">
            <Button onClick={() => setConfirmClearOpen(false)} disabled={clearingHistory}>
              Cancel
            </Button>
            <Button
              variant="danger"
              disabled={clearingHistory}
              onClick={() => void handleClearHistory()}
            >
              <Trash2 className="w-3.5 h-3.5" />
              <span>{clearingHistory ? "Clearing..." : "Clear All"}</span>
            </Button>
          </div>
        </div>
      </Modal>
    </>
  );
}
