import { useCallback, useEffect, useRef, useState } from "react";
import { Send, Sparkles } from "lucide-react";
import { api, formatBytes } from "@/api/client";
import { Button } from "@/components/ui";
import { WorkbenchShell } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mqttMessages } from "@/i18n/workbenches/mqtt";
import type { WorkbenchProps } from "@/workbenches/registry";
import { MqttClientsTab } from "./MqttClientsTab";
import {
  MqttClientDrawer,
  MqttMessageDrawer,
  MqttRetainedDrawer,
} from "./MqttInspectDrawers";
import {
  MqttPublishDrawer,
  MqttQuickPublishBar,
  MqttQuickPublishHistory,
} from "./MqttPublishComponents";
import { MqttRetainedTab } from "./MqttRetainedTab";
import { MqttRuntimeTab } from "./MqttRuntimeTab";
import { MqttStreamTab } from "./MqttStreamTab";
import type {
  MqttClientInfo,
  MqttClientsResponse,
  MqttMessagesResponse,
  MqttPublishResponse,
  MqttRetainedItem,
  MqttRetainedResponse,
  MqttSeedResponse,
  MqttStreamMessage,
  MqttTopicsResponse,
  MqttTopicSummary,
  PublishHistoryEntry,
  PublishPreset,
  WorkbenchTab,
} from "./types";
import { formatClock } from "./utils";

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
  const resolveTab = (tab?: string): WorkbenchTab => {
    if (tab === "retained") return "retained";
    if (tab === "clients") return "clients";
    if (tab === "runtime" || tab === "quickstart") return "runtime";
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
  const [selectedRetained, setSelectedRetained] = useState<MqttRetainedItem | null>(null);
  const [retainedViewMode, setRetainedViewMode] = useState<"formatted" | "hex">("formatted");

  // Clients tab state
  const [clients, setClients] = useState<MqttClientInfo[]>([]);
  const [connectedCount, setConnectedCount] = useState(0);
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

  const openPublishDrawerWith = (preset?: PublishPreset) => {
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

  const lastPub = publishHistory[publishHistory.length - 1];

  const renderQuickPublishBar = (compact: boolean) => (
    <MqttQuickPublishBar
      compact={compact}
      topic={quickTopic}
      payload={quickPayload}
      qos={quickQoS}
      retain={quickRetain}
      onTopicChange={setQuickTopic}
      onPayloadChange={setQuickPayload}
      onQosChange={setQuickQoS}
      onRetainChange={setQuickRetain}
      onSubmit={(e) => void handleQuickPublishSubmit(e)}
    />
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
          activeTab !== "runtime" ? (
            <>
              <Button size="sm" disabled={!running || seeding} onClick={() => void handleSeedDemo()}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{t("common.seedDemo")}</span>
              </Button>
              <Button
                size="sm"
                variant="primary"
                disabled={!running}
                onClick={() => openPublishDrawerWith()}
              >
                <Send className="w-3.5 h-3.5" />
                <span>{wt("btn.publish")}</span>
              </Button>
            </>
          ) : undefined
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
          collapsedBar: renderQuickPublishBar(true),
          children: (
            <>
              <MqttQuickPublishHistory publishHistory={publishHistory} dockOpen={dockOpen} />
              {renderQuickPublishBar(false)}
            </>
          ),
        }}
      >
        {activeTab === "stream" && (
          <MqttStreamTab
            topics={topics}
            topicFilter={topicFilter}
            onSelectTopicFilter={applyTopicFilter}
            streaming={streaming}
            onToggleStreaming={() => setStreaming((s) => !s)}
            payloadFilter={payloadFilter}
            onPayloadFilterChange={setPayloadFilter}
            messages={messages}
            onClearMessages={() => setMessages([])}
            selectedMessage={selectedMessage}
            onSelectMessage={(found) => {
              setPayloadViewMode(found.is_binary ? "hex" : "formatted");
              setSelectedMessage(found);
            }}
            onReloadRing={() => {
              lastSeqRef.current = 0;
              void pollMessages(true);
              void loadTopics();
            }}
          />
        )}

        {activeTab === "retained" && (
          <MqttRetainedTab
            retained={retained}
            selectedRetainedTopic={selectedRetained?.topic ?? null}
            onSelectRetained={(row) => {
              setRetainedViewMode(row.is_binary ? "hex" : "formatted");
              setSelectedRetained(row);
            }}
            onDeleteRetained={(topic) => void handleDeleteRetained(topic)}
            onRefresh={() => void loadRetained()}
          />
        )}

        {activeTab === "clients" && (
          <MqttClientsTab
            clients={clients}
            connectedCount={connectedCount}
            selectedClientId={selectedClient?.client_id ?? null}
            brokerAddr={`${service.host}:${service.port}`}
            onSelectClient={(row) => setSelectedClient(row)}
            onRefresh={() => void loadClients()}
          />
        )}

        {activeTab === "runtime" && (
          <MqttRuntimeTab
            service={service}
            running={running}
            seeding={seeding}
            onSeedDemo={() => void handleSeedDemo()}
            onOpenPublish={() => openPublishDrawerWith()}
            onCopy={onCopy}
          />
        )}
      </WorkbenchShell>

      <MqttMessageDrawer
        message={selectedMessage}
        viewMode={payloadViewMode}
        onViewModeChange={setPayloadViewMode}
        onClose={() => setSelectedMessage(null)}
        onCopy={onCopy}
        onEditRepublish={(preset) => openPublishDrawerWith(preset)}
        onRepublish={(msg) =>
          void publishMessage(
            msg.topic,
            msg.payload,
            msg.qos,
            msg.retain,
            msg.is_binary ? msg.payload_b64 : undefined,
          )
        }
      />

      <MqttRetainedDrawer
        retained={selectedRetained}
        viewMode={retainedViewMode}
        onViewModeChange={setRetainedViewMode}
        onClose={() => setSelectedRetained(null)}
        onCopy={onCopy}
        onDelete={(topic) => void handleDeleteRetained(topic)}
        onRepublishBinary={(item) =>
          void publishMessage(item.topic, item.payload, item.qos, true, item.payload_b64)
        }
        onUpdateRepublish={(preset) => openPublishDrawerWith(preset)}
      />

      <MqttClientDrawer
        client={selectedClient}
        onClose={() => setSelectedClient(null)}
        onDisconnect={(clientId) => void handleDisconnectClient(clientId)}
      />

      <MqttPublishDrawer
        open={publishOpen}
        brokerSubtitle={`mqtt://${service.host}:${service.port}`}
        topic={pubTopic}
        payload={pubPayload}
        qos={pubQoS}
        retain={pubRetain}
        publishing={publishing}
        onTopicChange={setPubTopic}
        onPayloadChange={setPubPayload}
        onQosChange={setPubQoS}
        onRetainChange={setPubRetain}
        onClose={() => setPublishOpen(false)}
        onSubmit={(e) => void handlePublishDrawerSubmit(e)}
      />
    </>
  );
}
