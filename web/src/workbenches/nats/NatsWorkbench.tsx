import { useCallback, useEffect, useRef, useState, type FormEvent } from "react";
import { ArrowLeftRight, Send, Sparkles } from "lucide-react";
import { api, formatBytes } from "@/api/client";
import { Button } from "@/components/ui";
import { WorkbenchShell } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { natsMessages } from "@/i18n/workbenches/nats";
import type { WorkbenchProps } from "@/workbenches/registry";
import { ClientInspectorDrawer, ClientsTab } from "./ClientsTab";
import { MessageInspectorDrawer } from "./MessageInspectorDrawer";
import { PublishDrawer } from "./PublishDrawer";
import { QuickPublishBar, QuickPublishDockBody } from "./QuickPublishDock";
import { QuickStartTab } from "./QuickStartTab";
import { RequestReplyDrawer } from "./RequestReplyDrawer";
import { ClearHistoryModal, StreamTab } from "./StreamTab";
import { SubscriptionInspectorDrawer, SubscriptionsTab } from "./SubscriptionsTab";
import type {
  NatsClientsResponse,
  NatsClientView,
  NatsHistoryMessage,
  NatsMessagesResponse,
  NatsPublishResponse,
  NatsSeedResponse,
  NatsSubjectsResponse,
  NatsSubjectSummary,
  NatsSubscriptionsResponse,
  NatsSubscriptionView,
  PublishHistoryEntry,
  PublishPreset,
  PublishPresetEvent,
  SnippetLang,
  WorkbenchTab,
} from "./types";
import { formatClock, resolveNatsTab } from "./utils";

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
  const { t } = useI18n();
  const wt = useScopedT(natsMessages);

  const [activeTab, setActiveTab] = useState<WorkbenchTab>(() => resolveNatsTab(initialTab));
  const running = service.state === "running";

  useEffect(() => {
    setActiveTab(resolveNatsTab(initialTab));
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

  // Publish & Request-Reply Drawer state
  const [publishOpen, setPublishOpen] = useState(false);
  const [publishPresetEvent, setPublishPresetEvent] = useState<PublishPresetEvent | null>(null);
  const publishPresetSeqRef = useRef(0);
  const [requestOpen, setRequestOpen] = useState(false);

  // Quick Publish Bottom Dock (⌘J) state
  const [dockOpen, setDockOpen] = useState(false);
  const [quickSubject, setQuickSubject] = useState("orders.created");
  const [quickPayload, setQuickPayload] = useState('{"order_id":"ORD-10501","status":"new"}');
  const [publishHistory, setPublishHistory] = useState<PublishHistoryEntry[]>([]);

  // Quick Start & History clear state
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

  const publishMessage = async (
    subject: string,
    payload: string,
    replyTo?: string,
    headers?: Record<string, string>,
    payloadB64?: string,
  ): Promise<boolean> => {
    const cleanSubject = subject.trim();
    if (!cleanSubject) {
      onToast(wt("toast.subjectRequired"), true);
      return false;
    }
    if (cleanSubject.includes("*") || cleanSubject.includes(">") || /\s/.test(cleanSubject)) {
      onToast(wt("toast.invalidSubject"), true);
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
      const matched = res.matched_subscribers ?? 0;
      setPublishHistory((prev) => [
        ...prev.slice(-40),
        {
          id: Date.now() + Math.random(),
          ts: formatClock(new Date().toISOString()),
          subject: cleanSubject,
          replyTo: replyTo?.trim() || undefined,
          headersCount: res.headers_count ?? 0,
          payload: payloadB64 ? wt("preview.binary", { size: formatBytes(res.size ?? 0) }) : payload,
          matched,
        },
      ]);
      onToast(
        wt(matched === 1 ? "toast.publishedOne" : "toast.publishedMany", {
          subject: cleanSubject,
          count: matched,
        }),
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

  const handleQuickPublishSubmit = async (e: FormEvent) => {
    e.preventDefault();
    await publishMessage(quickSubject, quickPayload);
  };

  const openPublishDrawerWith = (preset?: PublishPreset) => {
    if (preset) {
      publishPresetSeqRef.current += 1;
      setPublishPresetEvent({ seq: publishPresetSeqRef.current, preset });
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
      onToast(wt("toast.historyCleared"));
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
      onToast(wt("toast.clientKicked", { name: clientName, id: clientId }));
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
      onToast(wt("toast.demoSeeded", { count: res.published }));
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

  const serviceAddr = `${service.host}:${service.port}`;
  const lastPub = publishHistory[publishHistory.length - 1];

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          { id: "stream", label: wt("tab.stream"), badge: running ? totalInRing : undefined },
          {
            id: "subscriptions",
            label: wt("tab.subscriptions"),
            badge: running ? subscriptions.length : undefined,
          },
          { id: "clients", label: wt("tab.clients"), badge: running ? connectedCount : undefined },
          { id: "quickstart", label: t("common.quickStart") },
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
                placeholder={wt("stream.subjectFilterPlaceholder")}
                aria-label={wt("stream.subjectFilterAria")}
                className="field-input font-mono h-7 w-[175px] sm:w-[225px] !py-0 !px-2 text-[12px] shadow-xs"
              />
            </form>
          ) : undefined
        }
        actions={
          activeTab !== "quickstart" ? (
            <>
              <Button size="sm" disabled={!running || seeding} onClick={() => void handleSeedDemo()}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{t("common.seedDemo")}</span>
              </Button>
              <Button size="sm" disabled={!running} onClick={() => setRequestOpen(true)}>
                <ArrowLeftRight className="w-3.5 h-3.5" />
                <span>{wt("btn.request")}</span>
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
            ? wt(lastPub.matched === 1 ? "dock.summaryOne" : "dock.summaryMany", {
                subject: lastPub.subject,
                count: lastPub.matched,
              })
            : undefined,
          open: dockOpen,
          onToggle: () => setDockOpen((o) => !o),
          collapsedBar: (
            <QuickPublishBar
              compact
              subject={quickSubject}
              payload={quickPayload}
              onSubjectChange={setQuickSubject}
              onPayloadChange={setQuickPayload}
              onSubmit={(e) => void handleQuickPublishSubmit(e)}
            />
          ),
          children: (
            <QuickPublishDockBody
              dockOpen={dockOpen}
              publishHistory={publishHistory}
              subject={quickSubject}
              payload={quickPayload}
              onSubjectChange={setQuickSubject}
              onPayloadChange={setQuickPayload}
              onSubmit={(e) => void handleQuickPublishSubmit(e)}
            />
          ),
        }}
      >
        {activeTab === "stream" && (
          <StreamTab
            subjects={subjects}
            subjectFilter={subjectFilter}
            onSelectSubjectFilter={applySubjectFilter}
            streaming={streaming}
            onToggleStreaming={() => setStreaming((s) => !s)}
            searchQuery={searchQuery}
            onSearchQueryChange={setSearchQuery}
            messages={messages}
            totalInRing={totalInRing}
            selectedMessage={selectedMessage}
            onSelectMessage={setSelectedMessage}
            onReloadRing={() => {
              lastSeqRef.current = 0;
              void pollMessages(true);
              void loadSubjects();
            }}
            onRequestClear={() => {
              if (totalInRing === 0 && messages.length === 0) return;
              setConfirmClearOpen(true);
            }}
          />
        )}

        {activeTab === "subscriptions" && (
          <SubscriptionsTab
            subscriptions={subscriptions}
            filter={subFilter}
            onFilterChange={setSubFilter}
            selectedSub={selectedSub}
            onSelectSub={setSelectedSub}
            onRefresh={() => void loadSubscriptions()}
            serviceAddr={serviceAddr}
          />
        )}

        {activeTab === "clients" && (
          <ClientsTab
            clients={clients}
            connectedCount={connectedCount}
            filter={clientFilter}
            onFilterChange={setClientFilter}
            selectedClient={selectedClient}
            onSelectClient={setSelectedClient}
            onRefresh={() => void loadClients()}
            onKickClient={(id, name) => void handleKickClient(id, name)}
            serviceAddr={serviceAddr}
          />
        )}

        {activeTab === "quickstart" && (
          <QuickStartTab
            service={service}
            running={running}
            seeding={seeding}
            snippetLang={snippetLang}
            onSnippetLangChange={setSnippetLang}
            subscriptionsCount={subscriptions.length}
            subjectsCount={subjects.length}
            onCopy={onCopy}
            onSeedDemo={() => void handleSeedDemo()}
            onOpenPublish={() => openPublishDrawerWith()}
            onOpenRequest={() => setRequestOpen(true)}
          />
        )}
      </WorkbenchShell>

      <MessageInspectorDrawer
        message={selectedMessage}
        onClose={() => setSelectedMessage(null)}
        onCopy={onCopy}
        onEditRepublish={(preset) => openPublishDrawerWith(preset)}
        onRepublish={(msg) => {
          void publishMessage(
            msg.subject,
            msg.payload,
            msg.reply_to,
            msg.headers,
            msg.is_binary ? msg.payload_b64 : undefined,
          );
        }}
      />

      <SubscriptionInspectorDrawer
        subscription={selectedSub}
        onClose={() => setSelectedSub(null)}
        onFilterInStream={(subj) => {
          applySubjectFilter(subj);
          setActiveTab("stream");
          onTabNavigate?.("stream");
        }}
        onPublishToSubject={(subj) =>
          openPublishDrawerWith({ subject: subj, payload: '{"ping":true}' })
        }
      />

      <ClientInspectorDrawer
        client={selectedClient}
        onClose={() => setSelectedClient(null)}
        onKickClient={(id, name) => void handleKickClient(id, name)}
      />

      <PublishDrawer
        open={publishOpen}
        serviceAddr={serviceAddr}
        presetEvent={publishPresetEvent}
        onClose={() => setPublishOpen(false)}
        onPublish={(subject, payload, replyTo, headers) =>
          publishMessage(subject, payload, replyTo, headers)
        }
      />

      <RequestReplyDrawer
        open={requestOpen}
        serviceAddr={serviceAddr}
        inspect={inspect}
        onClose={() => setRequestOpen(false)}
        onCopy={onCopy}
        onToast={onToast}
        onAfterRequest={() => {
          void pollMessages(false);
          void loadSubjects();
        }}
      />

      <ClearHistoryModal
        open={confirmClearOpen}
        totalInRing={totalInRing}
        clearing={clearingHistory}
        onClose={() => setConfirmClearOpen(false)}
        onConfirm={() => void handleClearHistory()}
      />
    </>
  );
}
