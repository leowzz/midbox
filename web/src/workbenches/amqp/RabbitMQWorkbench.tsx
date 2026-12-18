import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Plus, Sparkles } from "lucide-react";
import { api } from "@/api/client";
import { Button } from "@/components/ui";
import { WorkbenchShell } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { rabbitmqMessages } from "@/i18n/workbenches/rabbitmq";
import type { WorkbenchProps } from "@/workbenches/registry";
import {
  ActivityDetailDrawer,
  ExchangeDetailDrawer,
  QueueDetailDrawer,
} from "./DetailDrawers";
import { ExchangesTab } from "./ExchangesTab";
import { PublishTab } from "./PublishTab";
import { QuickPublishForm, QuickPublishLogView } from "./QuickPublishDock";
import { QuickStartTab } from "./QuickStartTab";
import { QueuesTab } from "./QueuesTab";
import {
  CreateBindingDrawer,
  CreateExchangeDrawer,
  CreateQueueDrawer,
  DeleteResourceModals,
  type CreateExchangePayload,
  type CreateQueuePayload,
} from "./ResourceModals";
import type {
  ActivityEvent,
  AmqpTab,
  BindingInfo,
  ConnectionInfo,
  ExchangeInfo,
  HeaderDraft,
  PeekMessage,
  QueueInfo,
  QuickPublishLog,
  RabbitOverview,
  SnippetLang,
} from "./types";
import {
  formatClock,
  formatExchangeName,
  pickDefaultPublishTarget,
  suggestRoutingKeyForExchange,
} from "./utils";

function resolveTab(tab?: string): AmqpTab {
  if (tab === "exchanges") return "exchanges";
  if (tab === "publish") return "publish";
  if (tab === "quickstart" || tab === "runtime") return "quickstart";
  return "queues";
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
  const { t } = useI18n();
  const wt = useScopedT(rabbitmqMessages);
  const displayExchangeName = useCallback(
    (name: string) => formatExchangeName(name, wt("display.defaultExchange")),
    [wt],
  );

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

  // Selected resources & peek
  const [selectedQueue, setSelectedQueue] = useState<QueueInfo | null>(null);
  const [peekMessages, setPeekMessages] = useState<PeekMessage[]>([]);
  const [peekLoading, setPeekLoading] = useState(false);
  const [confirmDeleteQueue, setConfirmDeleteQueue] = useState<string | null>(null);
  const [deletingQueue, setDeletingQueue] = useState(false);

  const [selectedExchange, setSelectedExchange] = useState<ExchangeInfo | null>(null);
  const [confirmDeleteExchange, setConfirmDeleteExchange] = useState<string | null>(null);
  const [deletingExchange, setDeletingExchange] = useState(false);

  // Create drawers
  const [newQueueOpen, setNewQueueOpen] = useState(false);
  const [newExchangeOpen, setNewExchangeOpen] = useState(false);
  const [newBindingOpen, setNewBindingOpen] = useState(false);

  // Publish Tab + Activity LiveStreamDeck
  const [pubExchange, setPubExchange] = useState("");
  const [pubRoutingKey, setPubRoutingKey] = useState("");
  const pubInitializedRef = useRef(false);
  const [pubDeliveryMode, setPubDeliveryMode] = useState<1 | 2>(2);
  const [pubContentType, setPubContentType] = useState("application/json");
  const [pubExpiration, setPubExpiration] = useState("");
  const [pubPayload, setPubPayload] = useState(
    '{\n  "event": "order.created",\n  "amount": 99.50\n}',
  );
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

  const running = service.state === "running";
  const brokerAddr = `${service.host}:${service.port}`;
  const vhost = String(service.options?.vhost ?? overview?.vhost ?? "/");
  const amqpUrl =
    overview?.amqp_url ||
    `amqp://${brokerAddr}${vhost === "/" ? "/" : `/${vhost.replace(/^\/+/, "")}`}`;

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

  const openQueueDrawer = (q: QueueInfo) => {
    setSelectedQueue(q);
    void loadPeek(q.name);
  };

  const handleSeedDemo = async () => {
    setSeeding(true);
    try {
      await inspect("seed_demo");
      pubInitializedRef.current = false;
      onToast(wt("toast.demoSeeded"));
      await onRefresh();
      await loadAll();
      setActiveTab("queues");
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setSeeding(false);
    }
  };

  const handleCreateQueue = async (payload: CreateQueuePayload): Promise<boolean> => {
    try {
      const res = await inspect<{ name: string }>(
        "declare_queue",
        payload as unknown as Record<string, unknown>,
      );
      setNewQueueOpen(false);
      onToast(wt("toast.queueDeclared", { name: res.name }));
      await loadAll();
      await onRefresh();
      return true;
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
      return false;
    }
  };

  const handleCreateExchange = async (payload: CreateExchangePayload): Promise<boolean> => {
    try {
      await inspect("declare_exchange", payload as unknown as Record<string, unknown>);
      setNewExchangeOpen(false);
      onToast(wt("toast.exchangeDeclared", { type: payload.type, name: payload.name }));
      await loadAll();
      await onRefresh();
      return true;
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
      return false;
    }
  };

  const handleBindQueue = async (
    exchange: string,
    queue: string,
    routingKey: string,
    args?: Record<string, unknown>,
  ) => {
    if (!exchange || !queue) {
      onToast(wt("toast.selectExchangeAndQueue"), true);
      return;
    }
    try {
      await inspect("bind_queue", {
        exchange,
        queue,
        routing_key: routingKey,
        arguments: args,
      });
      onToast(wt("toast.bound", { queue, exchange, rk: routingKey || "*" }));
      await loadAll();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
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
      onToast(wt("toast.unbound", { queue: b.queue, exchange: b.exchange }));
      await loadAll();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handlePurgeQueue = async (queueName: string) => {
    try {
      const res = await inspect<{ purged: number }>("purge_queue", { name: queueName });
      onToast(wt("toast.purged", { count: res.purged, queue: queueName }));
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
      onToast(wt("toast.queueDeleted", { name: queueName }));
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
      onToast(wt("toast.exchangeDeleted", { name: exName }));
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
          ? wt("toast.publishedRouted", {
              exchange: displayExchangeName(pubExchange),
              count: res.routed_queues,
            })
          : wt("toast.publishedUnrouted", {
              exchange: displayExchangeName(pubExchange),
            }),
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
        wt("toast.quickPublished", {
          exchange: displayExchangeName(qpExchange),
          rk: qpRoutingKey.trim() || "*",
          count: res.routed_queues,
        }),
      );
      await loadAll();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const nonDefaultExchanges = useMemo(
    () => exchanges.filter((e) => e.name !== ""),
    [exchanges],
  );

  const suggestRoutingKey = useCallback(
    (exchangeName: string) => suggestRoutingKeyForExchange(exchangeName, queues, bindings),
    [queues, bindings],
  );

  const lastQuick = qpLog[qpLog.length - 1];

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          { id: "queues", label: wt("tab.queues"), badge: running ? queues.length : undefined },
          {
            id: "exchanges",
            label: wt("tab.exchanges"),
            badge: running ? exchanges.length : undefined,
          },
          { id: "publish", label: wt("tab.publish") },
          { id: "quickstart", label: t("common.quickStart") },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          const next = id as AmqpTab;
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "quickstart"}
        actions={
          activeTab !== "quickstart" ? (
            <>
              <Button
                size="sm"
                disabled={!running || seeding}
                onClick={() => void handleSeedDemo()}
                title={wt("action.seedDemoTitle")}
              >
                <Sparkles className="w-3.5 h-3.5" />
                <span>{seeding ? wt("btn.seeding") : t("common.seedDemo")}</span>
              </Button>
              <Button size="sm" disabled={!running} onClick={() => setNewExchangeOpen(true)}>
                <Plus className="w-3.5 h-3.5" />
                <span>{wt("btn.newExchange")}</span>
              </Button>
              <Button
                size="sm"
                variant="primary"
                disabled={!running}
                onClick={() => setNewQueueOpen(true)}
              >
                <Plus className="w-3.5 h-3.5" />
                <span>{wt("btn.newQueue")}</span>
              </Button>
            </>
          ) : undefined
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
        dock={{
          title: wt("dock.title"),
          summary: lastQuick
            ? `${displayExchangeName(lastQuick.exchange)}/${lastQuick.routingKey || "*"} -> ${lastQuick.routed}q`
            : undefined,
          open: dockOpen,
          onToggle: () => setDockOpen((o) => !o),
          collapsedBar: (
            <QuickPublishForm
              compact
              exchanges={exchanges}
              displayExchangeName={displayExchangeName}
              suggestRoutingKey={suggestRoutingKey}
              qpExchange={qpExchange}
              onQpExchangeChange={setQpExchange}
              qpRoutingKey={qpRoutingKey}
              onQpRoutingKeyChange={setQpRoutingKey}
              qpPayload={qpPayload}
              onQpPayloadChange={setQpPayload}
              onSubmit={(e) => void handleQuickPublish(e)}
            />
          ),
          children: (
            <>
              <QuickPublishLogView
                logs={qpLog}
                dockOpen={dockOpen}
                displayExchangeName={displayExchangeName}
              />
              <QuickPublishForm
                compact={false}
                exchanges={exchanges}
                displayExchangeName={displayExchangeName}
                suggestRoutingKey={suggestRoutingKey}
                qpExchange={qpExchange}
                onQpExchangeChange={setQpExchange}
                qpRoutingKey={qpRoutingKey}
                onQpRoutingKeyChange={setQpRoutingKey}
                qpPayload={qpPayload}
                onQpPayloadChange={setQpPayload}
                onSubmit={(e) => void handleQuickPublish(e)}
              />
            </>
          ),
        }}
      >
        {activeTab === "queues" ? (
          <QueuesTab
            queues={queues}
            overview={overview}
            queueFilter={queueFilter}
            onQueueFilterChange={setQueueFilter}
            selectedQueueName={selectedQueue?.name ?? null}
            seeding={seeding}
            onSeedDemo={() => void handleSeedDemo()}
            onOpenNewQueue={() => setNewQueueOpen(true)}
            onOpenNewBinding={() => setNewBindingOpen(true)}
            onRefresh={() => void loadAll()}
            onSelectQueue={openQueueDrawer}
          />
        ) : activeTab === "exchanges" ? (
          <ExchangesTab
            exchanges={exchanges}
            bindings={bindings}
            exchangeFilter={exchangeFilter}
            onExchangeFilterChange={setExchangeFilter}
            selectedExchange={selectedExchange}
            displayExchangeName={displayExchangeName}
            onOpenNewBinding={() => setNewBindingOpen(true)}
            onRefresh={() => void loadAll()}
            onSelectExchange={setSelectedExchange}
          />
        ) : activeTab === "publish" ? (
          <PublishTab
            exchanges={exchanges}
            activity={activity}
            displayExchangeName={displayExchangeName}
            suggestRoutingKey={suggestRoutingKey}
            pubExchange={pubExchange}
            onPubExchangeChange={setPubExchange}
            pubRoutingKey={pubRoutingKey}
            onPubRoutingKeyChange={setPubRoutingKey}
            pubDeliveryMode={pubDeliveryMode}
            onPubDeliveryModeChange={setPubDeliveryMode}
            pubContentType={pubContentType}
            onPubContentTypeChange={setPubContentType}
            pubExpiration={pubExpiration}
            onPubExpirationChange={setPubExpiration}
            pubPayload={pubPayload}
            onPubPayloadChange={setPubPayload}
            pubHeaders={pubHeaders}
            onPubHeadersChange={setPubHeaders}
            publishing={publishing}
            onPublishSubmit={(e) => void handlePublishSubmit(e)}
            activityChannel={activityChannel}
            onActivityChannelChange={setActivityChannel}
            activityStreaming={activityStreaming}
            onToggleActivityStreaming={() => setActivityStreaming((s) => !s)}
            activityFilter={activityFilter}
            onActivityFilterChange={setActivityFilter}
            clearedActivitySeq={clearedActivitySeq}
            onClearActivity={(maxSeq) => {
              setClearedActivitySeq(maxSeq);
              setSelectedActivity(null);
            }}
            selectedActivity={selectedActivity}
            onSelectActivity={setSelectedActivity}
            onRefresh={() => void loadAll()}
          />
        ) : (
          <QuickStartTab
            service={service}
            overview={overview}
            exchanges={exchanges}
            queues={queues}
            bindings={bindings}
            connections={connections}
            brokerAddr={brokerAddr}
            vhost={vhost}
            amqpUrl={amqpUrl}
            running={running}
            seeding={seeding}
            snippetLang={snippetLang}
            onSnippetLangChange={setSnippetLang}
            onSeedDemo={() => void handleSeedDemo()}
            onCopy={onCopy}
          />
        )}
      </WorkbenchShell>

      <QueueDetailDrawer
        selectedQueue={selectedQueue}
        bindings={bindings}
        nonDefaultExchanges={nonDefaultExchanges}
        peekMessages={peekMessages}
        peekLoading={peekLoading}
        displayExchangeName={displayExchangeName}
        onClose={() => setSelectedQueue(null)}
        onRefreshPeek={(name) => void loadPeek(name)}
        onPurgeQueue={(name) => void handlePurgeQueue(name)}
        onRequestDeleteQueue={setConfirmDeleteQueue}
        onBindQueue={(ex, q, rk) => void handleBindQueue(ex, q, rk)}
        onUnbindQueue={(b) => void handleUnbindQueue(b)}
        onCopy={onCopy}
      />

      <ExchangeDetailDrawer
        selectedExchange={selectedExchange}
        queues={queues}
        bindings={bindings}
        displayExchangeName={displayExchangeName}
        onClose={() => setSelectedExchange(null)}
        onRequestDeleteExchange={setConfirmDeleteExchange}
        onBindQueue={(ex, q, rk) => void handleBindQueue(ex, q, rk)}
        onUnbindQueue={(b) => void handleUnbindQueue(b)}
      />

      <ActivityDetailDrawer
        selectedActivity={selectedActivity}
        displayExchangeName={displayExchangeName}
        onClose={() => setSelectedActivity(null)}
        onCopy={onCopy}
      />

      <CreateQueueDrawer
        open={newQueueOpen}
        brokerAddr={brokerAddr}
        onClose={() => setNewQueueOpen(false)}
        onSubmit={handleCreateQueue}
      />

      <CreateExchangeDrawer
        open={newExchangeOpen}
        brokerAddr={brokerAddr}
        onClose={() => setNewExchangeOpen(false)}
        onSubmit={handleCreateExchange}
      />

      <CreateBindingDrawer
        open={newBindingOpen}
        exchanges={exchanges}
        nonDefaultExchanges={nonDefaultExchanges}
        queues={queues}
        onClose={() => setNewBindingOpen(false)}
        onBindQueue={handleBindQueue}
      />

      <DeleteResourceModals
        confirmDeleteQueue={confirmDeleteQueue}
        deletingQueue={deletingQueue}
        onCancelDeleteQueue={() => setConfirmDeleteQueue(null)}
        onConfirmDeleteQueue={(name) => void handleDeleteQueue(name)}
        confirmDeleteExchange={confirmDeleteExchange}
        deletingExchange={deletingExchange}
        onCancelDeleteExchange={() => setConfirmDeleteExchange(null)}
        onConfirmDeleteExchange={(name) => void handleDeleteExchange(name)}
      />
    </>
  );
}
