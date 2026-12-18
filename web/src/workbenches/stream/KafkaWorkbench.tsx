import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Plus, Send, Sparkles } from "lucide-react";
import { api } from "@/api/client";
import { Button } from "@/components/ui";
import {
  WorkbenchShell,
  type BrowserItem,
  type StreamEventRow,
} from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { kafkaMessages } from "@/i18n/workbenches/kafka";
import type { WorkbenchProps } from "@/workbenches/registry";
import {
  KafkaDeleteTopicModal,
  KafkaMessageDrawer,
  KafkaNewTopicDrawer,
  KafkaProduceDrawer,
  type ProduceMessagePayload,
} from "./KafkaDrawers";
import { KafkaGroupDrawer, KafkaGroupsTab, type ResetOffsetParams } from "./KafkaGroupsTab";
import { KafkaRuntimeTab } from "./KafkaRuntimeTab";
import {
  KafkaQuickProduceForm,
  KafkaQuickProduceLog,
  KafkaStreamTab,
} from "./KafkaStreamTab";
import type {
  KafkaGroupInfo,
  KafkaGroupsResult,
  KafkaMessage,
  KafkaMessagesResult,
  KafkaProduceResult,
  KafkaTopicInfo,
  KafkaTopicsResult,
  QuickProduceLogEntry,
  SeekMode,
  StreamTab,
} from "./types";
import { formatClock, msgRowId } from "./utils";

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

  const [newTopicOpen, setNewTopicOpen] = useState(false);
  const [produceOpen, setProduceOpen] = useState(false);

  // Bottom dock Quick Produce
  const [dockOpen, setDockOpen] = useState(false);
  const [qpTopic, setQpTopic] = useState("");
  const [qpKey, setQpKey] = useState("");
  const [qpValue, setQpValue] = useState("");
  const [qpLog, setQpLog] = useState<QuickProduceLogEntry[]>([]);
  const qpLogRef = useRef<HTMLDivElement | null>(null);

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
        if (prev && list.some((item) => item.name === prev)) return prev;
        return list.length > 0 ? list[0].name : null;
      });
      setQpTopic((prev) => {
        if (prev && list.some((item) => item.name === prev)) return prev;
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
    () => topics.find((item) => item.name === selectedTopic) ?? null,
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

  const handleCreateTopic = async (name: string, partitions: number): Promise<boolean> => {
    try {
      await inspect("create_topic", { name, partitions });
      onToast(wt("toast.topicCreated", { name }));
      await loadTopics();
      setSelectedTopic(name);
      setSelectedPartition(-1);
      await onRefresh();
      return true;
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
      return false;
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

  const handleProduceSubmit = async (payload: ProduceMessagePayload): Promise<boolean> => {
    try {
      const res = await inspect<KafkaProduceResult>("produce", {
        topic: payload.topic,
        partition: payload.partition,
        key: payload.key,
        value: payload.value,
        headers: payload.headers,
      });
      onToast(
        wt("toast.produced", {
          topic: res.topic,
          partition: res.partition,
          offset: res.offset,
        }),
      );
      await loadTopics();
      setSelectedTopic(payload.topic);
      await loadMessages(payload.topic);
      await onRefresh();
      return true;
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
      return false;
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

  const handleResetOffset = async (params: ResetOffsetParams) => {
    try {
      const updated = await inspect<KafkaGroupInfo>("reset_offset", {
        group_id: params.groupId,
        topic: params.topic,
        partition: params.partition,
        mode: params.mode,
        offset: params.offset,
      });
      setSelectedGroup(updated);
      onToast(wt("toast.offsetReset", { groupId: params.groupId, topic: params.topic }));
      await loadGroups();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const topicChannels: BrowserItem[] = useMemo(
    () =>
      topics.map((item) => ({
        id: item.name,
        label: item.name,
        badge: `${item.num_partitions}P · ${item.message_count}`,
      })),
    [topics],
  );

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
        g.topics.some((topic) => topic.toLowerCase().includes(q)),
    );
  }, [groupFilter, groups]);

  const lastQuick = qpLog[qpLog.length - 1];
  const defaultProduceTopic = selectedTopic || topics[0]?.name || "orders.events";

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
          activeTab !== "runtime" ? (
            <>
              <Button size="sm" disabled={!running || seeding} onClick={() => void handleSeedDemo()}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{seeding ? wt("btn.seeding") : t("common.seedDemo")}</span>
              </Button>
              <Button size="sm" disabled={!running} onClick={() => setNewTopicOpen(true)}>
                <Plus className="w-3.5 h-3.5" />
                <span>{wt("btn.newTopic")}</span>
              </Button>
              <Button
                size="sm"
                variant="primary"
                disabled={!running}
                onClick={() => setProduceOpen(true)}
              >
                <Send className="w-3.5 h-3.5" />
                <span>{wt("btn.produce")}</span>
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
            ? `${lastQuick.topic}[P${lastQuick.partition}] #${lastQuick.offset}`
            : undefined,
          open: dockOpen,
          onToggle: () => setDockOpen((o) => !o),
          collapsedBar: (
            <KafkaQuickProduceForm
              compact
              topics={topics}
              topic={qpTopic}
              onTopicChange={setQpTopic}
              msgKey={qpKey}
              onMsgKeyChange={setQpKey}
              msgValue={qpValue}
              onMsgValueChange={setQpValue}
              onSubmit={(e) => void handleQuickProduce(e)}
            />
          ),
          children: (
            <>
              <KafkaQuickProduceLog logRef={qpLogRef} entries={qpLog} />
              <KafkaQuickProduceForm
                compact={false}
                topics={topics}
                topic={qpTopic}
                onTopicChange={setQpTopic}
                msgKey={qpKey}
                onMsgKeyChange={setQpKey}
                msgValue={qpValue}
                onMsgValueChange={setQpValue}
                onSubmit={(e) => void handleQuickProduce(e)}
              />
            </>
          ),
        }}
      >
        {activeTab === "stream" ? (
          <KafkaStreamTab
            topics={topics}
            topicChannels={topicChannels}
            selectedTopic={selectedTopic}
            onSelectTopic={(name) => {
              setSelectedTopic(name);
              setSelectedPartition(-1);
              setSelectedMsg(null);
            }}
            streaming={streaming}
            onToggleStreaming={() => setStreaming((s) => !s)}
            streamFilter={streamFilter}
            onStreamFilterChange={setStreamFilter}
            onClearStream={() => {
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
            streamEvents={streamEvents}
            selectedMsg={selectedMsg}
            onSelectEvent={(ev) => {
              const found = messageById.get(ev.id) ?? null;
              setSelectedMsg(found);
            }}
            seekMode={seekMode}
            onSeekModeChange={(mode) => {
              setClearedOffsets({});
              setSeekMode(mode);
            }}
            seekOffset={seekOffset}
            onSeekOffsetChange={(value) => {
              setClearedOffsets({});
              setSeekOffset(value);
            }}
            onRefreshStream={() => {
              void loadTopics();
              void loadMessages();
            }}
            onRequestDeleteTopic={setConfirmDeleteTopic}
            seeding={seeding}
            onSeedDemo={() => void handleSeedDemo()}
            onOpenNewTopic={() => setNewTopicOpen(true)}
          />
        ) : activeTab === "groups" ? (
          <KafkaGroupsTab
            groups={filteredGroups}
            filter={groupFilter}
            onFilterChange={setGroupFilter}
            selectedGroupId={selectedGroup?.group_id ?? null}
            onSelectGroup={setSelectedGroup}
            onRefresh={() => void loadGroups()}
          />
        ) : (
          <KafkaRuntimeTab
            service={service}
            brokerAddr={brokerAddr}
            running={running}
            topicCount={topics.length}
            totalMessages={totalMessages}
            selectedTopic={selectedTopic}
            seeding={seeding}
            onSeedDemo={() => void handleSeedDemo()}
            onCopy={onCopy}
          />
        )}
      </WorkbenchShell>

      <KafkaMessageDrawer
        message={selectedMsg}
        onCopy={onCopy}
        onClose={() => setSelectedMsg(null)}
      />

      <KafkaGroupDrawer
        group={selectedGroup}
        topics={topics}
        onResetOffset={handleResetOffset}
        onClose={() => setSelectedGroup(null)}
      />

      <KafkaNewTopicDrawer
        open={newTopicOpen}
        brokerAddr={brokerAddr}
        onCreate={handleCreateTopic}
        onClose={() => setNewTopicOpen(false)}
      />

      <KafkaProduceDrawer
        open={produceOpen}
        brokerAddr={brokerAddr}
        topics={topics}
        defaultTopic={defaultProduceTopic}
        onProduce={handleProduceSubmit}
        onClose={() => setProduceOpen(false)}
      />

      <KafkaDeleteTopicModal
        topicName={confirmDeleteTopic}
        deleting={deletingTopic}
        onConfirm={(name) => void handleDeleteTopic(name)}
        onClose={() => setConfirmDeleteTopic(null)}
      />
    </>
  );
}
