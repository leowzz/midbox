import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { RefreshCw, Send, Sparkles, Trash2 } from "lucide-react";
import { api, formatBytes } from "@/api/client";
import { Button, IconButton } from "@/components/ui";
import { SplitBrowser, WorkbenchShell, type BrowserItem } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { webhookMessages } from "@/i18n/workbenches/webhook";
import type { WorkbenchProps } from "@/workbenches/registry";
import { WebhookDetailBody, WebhookDetailHeader } from "./WebhookDetailPane";
import {
  ClearRequestsModal,
  ReplayWebhookDrawer,
  SendTestWebhookDrawer,
  type ReplayPayload,
  type SendTestWebhookPayload,
} from "./WebhookDialogs";
import { WebhookQuickStartTab } from "./WebhookQuickStartTab";
import { WebhookRulesTab } from "./WebhookRulesTab";
import type {
  DetailSubTab,
  SignatureCheck,
  WebhookRequestDetail,
  WebhookRequestsResult,
  WebhookRequestSummary,
  WebhookRule,
  WebhookRulesResult,
  WebhookStats,
  WebhookTab,
} from "./types";
import { formatShortTime, statusBadgeClass } from "./utils";

export default function WebhookWorkbench({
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
  const wt = useScopedT(webhookMessages);
  const resolveTab = (tab?: string): WebhookTab => {
    if (tab === "rules") return "rules";
    if (tab === "quickstart" || tab === "runtime") return "quickstart";
    return "requests";
  };

  const [activeTab, setActiveTab] = useState<WebhookTab>(() => resolveTab(initialTab));
  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);

  const running = service.state === "running";

  const [filterText, setFilterText] = useState("");
  const [appliedQuery, setAppliedQuery] = useState("");
  const [methodFilter, setMethodFilter] = useState("");
  const [autoRefresh, setAutoRefresh] = useState(true);

  const [requests, setRequests] = useState<WebhookRequestSummary[]>([]);
  const [totalCount, setTotalCount] = useState(0);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [detail, setDetail] = useState<WebhookRequestDetail | null>(null);
  const [loadingDetail, setLoadingDetail] = useState(false);
  const [detailTab, setDetailTab] = useState<DetailSubTab>("body");

  const [rules, setRules] = useState<WebhookRule[]>([]);
  const [stats, setStats] = useState<WebhookStats | null>(null);

  const [sendOpen, setSendOpen] = useState(false);
  const [replayOpen, setReplayOpen] = useState(false);
  const [confirmClearOpen, setConfirmClearOpen] = useState(false);
  const [clearingAll, setClearingAll] = useState(false);

  // Quick Send Dock state
  const [dockOpen, setDockOpen] = useState(false);
  const [dockMethod, setDockMethod] = useState("POST");
  const [dockPath, setDockPath] = useState("/hooks/quick");
  const [dockBody, setDockBody] = useState(`{"event":"ping","ok":true}`);
  const [dockSending, setDockSending] = useState(false);

  const selectSeqRef = useRef(0);
  const listSeqRef = useRef(0);
  const selectedIdRef = useRef<string | null>(null);
  selectedIdRef.current = selectedId;

  const inspect = useCallback(
    <T,>(action: string, params: Record<string, unknown> = {}) =>
      api.inspectService<T>(project, "webhook", action, params),
    [project],
  );

  const loadStats = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<WebhookStats>("stats");
      setStats(res);
    } catch {
      // fallback to service snapshot
    }
  }, [inspect, running]);

  const loadRules = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<WebhookRulesResult>("rules");
      setRules(res.rules || []);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, onToast, running]);

  const selectRequest = useCallback(
    async (id: string) => {
      const seq = ++selectSeqRef.current;
      setSelectedId(id);
      setLoadingDetail(true);
      try {
        const res = await inspect<WebhookRequestDetail>("get", { id });
        if (seq !== selectSeqRef.current) return;
        setDetail(res);
      } catch (err) {
        if (seq !== selectSeqRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
      } finally {
        if (seq === selectSeqRef.current) setLoadingDetail(false);
      }
    },
    [inspect, onToast],
  );

  const loadRequests = useCallback(
    async (queryOverride?: string, methodOverride?: string) => {
      if (!running) return;
      const seq = ++listSeqRef.current;
      const q = queryOverride !== undefined ? queryOverride : appliedQuery;
      const m = methodOverride !== undefined ? methodOverride : methodFilter;
      try {
        const res = await inspect<WebhookRequestsResult>("requests", {
          q,
          method: m,
          limit: 200,
          offset: 0,
        });
        if (seq !== listSeqRef.current) return;
        const list = res.requests || [];
        setRequests(list);
        setTotalCount(res.total ?? 0);
        if (list.length === 0) {
          if (selectedIdRef.current !== null) {
            setSelectedId(null);
            setDetail(null);
          }
        } else if (
          selectedIdRef.current === null ||
          !list.some((r) => r.id === selectedIdRef.current)
        ) {
          void selectRequest(list[0].id);
        }
      } catch (err) {
        if (seq !== listSeqRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [appliedQuery, inspect, methodFilter, onToast, running, selectRequest],
  );

  // Reset state on workspace change or stop
  useEffect(() => {
    selectSeqRef.current++;
    listSeqRef.current++;
    setSelectedId(null);
    setDetail(null);
    if (running) {
      void loadRequests(appliedQuery, methodFilter);
      void loadRules();
      void loadStats();
    } else {
      setRequests([]);
      setTotalCount(0);
      setRules([]);
      setStats(null);
    }
  }, [project, running]); // eslint-disable-line react-hooks/exhaustive-deps

  // Debounced live text filter
  useEffect(() => {
    if (!running || filterText === appliedQuery) return;
    const timer = window.setTimeout(() => {
      setAppliedQuery(filterText);
      void loadRequests(filterText, methodFilter);
    }, 180);
    return () => window.clearTimeout(timer);
  }, [appliedQuery, filterText, loadRequests, methodFilter, running]);

  // Method filter change
  useEffect(() => {
    if (!running) return;
    void loadRequests(appliedQuery, methodFilter);
  }, [methodFilter]); // eslint-disable-line react-hooks/exhaustive-deps

  // Periodic background polling when auto-refresh is enabled
  useEffect(() => {
    if (!running || !autoRefresh || activeTab !== "requests") return;
    const timer = window.setInterval(() => {
      void loadRequests();
      void loadStats();
    }, 2500);
    return () => window.clearInterval(timer);
  }, [activeTab, autoRefresh, loadRequests, loadStats, running]);

  const handleSeedDemo = async () => {
    try {
      const res = await inspect<{ count: number }>("seed_demo");
      onToast(wt("toast.seeded", { count: res.count }));
      await onRefresh();
      await Promise.all([loadRequests(), loadRules(), loadStats()]);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleSendTest = async (payload: SendTestWebhookPayload) => {
    const res = await inspect<{ id: string; status_code: number }>("send_test", {
      method: payload.method,
      path: payload.path,
      content_type: payload.content_type,
      headers: payload.headers,
      body: payload.body,
    });
    onToast(wt("toast.sent", { method: payload.method, path: payload.path, status: res.status_code }));
    await Promise.all([loadRequests(), loadRules(), loadStats()]);
    if (res.id) void selectRequest(res.id);
  };

  const handleDockSend = async () => {
    if (!running || dockSending) return;
    setDockSending(true);
    try {
      await handleSendTest({
        method: dockMethod,
        path: dockPath.trim() || "/hooks/quick",
        content_type: "application/json",
        headers: {},
        body: dockBody,
      });
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setDockSending(false);
    }
  };

  const handleReplay = async (payload: ReplayPayload) => {
    const res = await inspect<{
      replay: { status_code: number; duration_ms: number; error?: string };
      request: WebhookRequestDetail;
    }>("replay", {
      id: payload.id,
      target_url: payload.target_url,
      method: payload.method,
      headers: payload.headers,
      body: payload.body,
    });
    if (res.replay.error) {
      onToast(wt("toast.replayErr", { err: res.replay.error }), true);
    } else {
      onToast(wt("toast.replayed", { status: res.replay.status_code, ms: res.replay.duration_ms }));
    }
    setDetail(res.request);
    setDetailTab("replays");
    await loadRequests();
  };

  const handleDeleteRequest = async () => {
    if (!detail) return;
    try {
      await inspect("delete", { id: detail.id });
      onToast(wt("toast.deleted"));
      setSelectedId(null);
      setDetail(null);
      await Promise.all([onRefresh(), loadRequests(), loadStats()]);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleClearAll = async () => {
    setClearingAll(true);
    try {
      const res = await inspect<{ deleted: number }>("clear");
      onToast(wt("toast.cleared", { count: res.deleted }));
      setConfirmClearOpen(false);
      setSelectedId(null);
      setDetail(null);
      await Promise.all([onRefresh(), loadRequests(), loadStats()]);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setClearingAll(false);
    }
  };

  const handleSaveRule = async (rule: Partial<WebhookRule>) => {
    await inspect("save_rule", rule as Record<string, unknown>);
    onToast(wt("toast.ruleSaved"));
    await Promise.all([loadRules(), loadStats()]);
  };

  const handleDeleteRule = async (id: string) => {
    try {
      await inspect("delete_rule", { id });
      onToast(wt("toast.ruleDeleted"));
      await Promise.all([loadRules(), loadStats()]);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleResetHits = async (id: string) => {
    try {
      await inspect("reset_rule", { id });
      onToast(wt("toast.ruleReset"));
      await loadRules();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleVerifySignature = async (
    id: string,
    secret: string,
    scheme: string,
  ): Promise<SignatureCheck | null> => {
    try {
      const res = await inspect<{ signature: SignatureCheck }>("verify_signature", {
        id,
        secret,
        scheme,
      });
      return res.signature;
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
      return null;
    }
  };

  const browserItems: BrowserItem[] = useMemo(
    () =>
      requests.map((r) => ({
        id: r.id,
        label: `${r.method} ${r.path}${r.raw_query ? `?${r.raw_query}` : ""}`,
        sublabel: `${formatShortTime(r.received_at)} · ${formatBytes(r.body_size)} · ${r.duration_ms}ms${r.rule_name ? ` · ${r.rule_name}` : ""}`,
        badge: String(r.status_code),
        badgeClass: statusBadgeClass(r.status_code),
      })),
    [requests],
  );

  const host = stats?.host || service.host || "127.0.0.1";
  const port = stats?.port || service.port || 9789;
  const baseUrl = `http://${host === "0.0.0.0" ? "127.0.0.1" : host}:${port}`;

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          { id: "requests", label: wt("tab.requests"), badge: running ? totalCount : undefined },
          { id: "rules", label: wt("tab.rules"), badge: running ? rules.length : undefined },
          { id: "quickstart", label: t("common.quickStart") },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          const next = id as WebhookTab;
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "quickstart"}
        contextSlot={
          activeTab === "requests" ? (
            <div className="flex items-center gap-2">
              <select
                value={methodFilter}
                onChange={(e) => setMethodFilter(e.target.value)}
                className="field-input h-7 !py-0 text-[12px] font-mono w-[124px]"
              >
                <option value="">{wt("filter.allMethods")}</option>
                <option value="POST">POST</option>
                <option value="GET">GET</option>
                <option value="PUT">PUT</option>
                <option value="PATCH">PATCH</option>
                <option value="DELETE">DELETE</option>
              </select>
              <label className="flex items-center gap-1.5 text-[12px] text-muted cursor-pointer select-none">
                <input
                  type="checkbox"
                  checked={autoRefresh}
                  onChange={(e) => setAutoRefresh(e.target.checked)}
                />
                <span>{wt("btn.autoRefresh")}</span>
              </label>
            </div>
          ) : undefined
        }
        actions={
          activeTab !== "quickstart" ? (
            <>
              <Button size="sm" disabled={!running} onClick={() => void handleSeedDemo()} title={wt("btn.seedDemoTitle")}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{t("common.seedDemo")}</span>
              </Button>
              <Button size="sm" variant="primary" disabled={!running} onClick={() => setSendOpen(true)}>
                <Send className="w-3.5 h-3.5" />
                <span>{wt("btn.sendTest")}</span>
              </Button>
            </>
          ) : undefined
        }
        dock={
          running && activeTab === "requests"
            ? {
                title: wt("dock.title"),
                open: dockOpen,
                onToggle: () => setDockOpen((v) => !v),
                defaultHeight: 168,
                children: (
                  <div className="flex flex-col gap-2 p-3 h-full">
                    <div className="flex items-center gap-2">
                      <select
                        value={dockMethod}
                        onChange={(e) => setDockMethod(e.target.value)}
                        className="field-input h-7 !py-0 text-[12px] font-mono w-[96px]"
                      >
                        <option value="POST">POST</option>
                        <option value="PUT">PUT</option>
                        <option value="PATCH">PATCH</option>
                        <option value="GET">GET</option>
                        <option value="DELETE">DELETE</option>
                      </select>
                      <input
                        type="text"
                        value={dockPath}
                        onChange={(e) => setDockPath(e.target.value)}
                        className="field-input h-7 !py-0 text-[12px] font-mono flex-1"
                        placeholder="/hooks/quick"
                      />
                      <Button size="xs" variant="primary" disabled={dockSending} onClick={() => void handleDockSend()}>
                        <Send className="w-3 h-3" />
                        <span>{wt("dock.send")}</span>
                      </Button>
                    </div>
                    <textarea
                      value={dockBody}
                      onChange={(e) => setDockBody(e.target.value)}
                      className="field-input font-mono text-[12px] flex-1 resize-none"
                      placeholder='{"event":"ping"}'
                    />
                  </div>
                ),
              }
            : undefined
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
      >
        {activeTab === "requests" ? (
          <SplitBrowser
            filter={filterText}
            filterPlaceholder={wt("filter.placeholder")}
            filterResetValue=""
            liveFilter
            onFilterChange={setFilterText}
            onFilterSubmit={(override) => {
              const next = override !== undefined ? override : filterText;
              setAppliedQuery(next);
              void loadRequests(next, methodFilter);
            }}
            countLabel={
              appliedQuery || methodFilter
                ? wt("filter.matchedCount", { matched: requests.length, total: totalCount })
                : wt("filter.totalCount", { total: totalCount })
            }
            toolbarExtra={
              <>
                <IconButton
                  subtle
                  onClick={() => {
                    void loadRequests();
                    void loadStats();
                  }}
                  title={wt("btn.refresh")}
                  aria-label={wt("btn.refresh")}
                >
                  <RefreshCw className="w-3.5 h-3.5" />
                </IconButton>
                {totalCount > 0 && (
                  <IconButton
                    subtle
                    onClick={() => setConfirmClearOpen(true)}
                    title={wt("btn.clearAllTitle")}
                    aria-label={wt("btn.clearAllTitle")}
                  >
                    <Trash2 className="w-3.5 h-3.5 text-err" />
                  </IconButton>
                )}
              </>
            }
            items={browserItems}
            selectedId={selectedId}
            emptyText={appliedQuery || methodFilter ? wt("filter.searchEmpty") : wt("filter.empty")}
            onSelect={(id) => void selectRequest(id)}
            defaultLeftWidth={360}
            detailHeader={
              <WebhookDetailHeader
                detail={detail}
                baseUrl={baseUrl}
                onReplay={() => setReplayOpen(true)}
                onCopyCurl={(cmd) => {
                  onCopy(cmd);
                  onToast(wt("toast.curlCopied"));
                }}
                onDelete={() => void handleDeleteRequest()}
              />
            }
            detailBody={
              <WebhookDetailBody
                detail={detail}
                loading={loadingDetail}
                totalCount={totalCount}
                baseUrl={baseUrl}
                detailTab={detailTab}
                onDetailTabChange={setDetailTab}
                onVerifySignature={handleVerifySignature}
                onSeedDemo={() => void handleSeedDemo()}
                onOpenSend={() => setSendOpen(true)}
                onCopy={onCopy}
              />
            }
          />
        ) : activeTab === "rules" ? (
          <WebhookRulesTab
            rules={rules}
            onSaveRule={handleSaveRule}
            onDeleteRule={handleDeleteRule}
            onResetHits={handleResetHits}
          />
        ) : (
          <WebhookQuickStartTab
            service={service}
            stats={stats}
            running={running}
            baseUrl={baseUrl}
            onOpenSend={() => setSendOpen(true)}
            onSeedDemo={() => void handleSeedDemo()}
            onCopy={onCopy}
          />
        )}
      </WorkbenchShell>

      <SendTestWebhookDrawer
        open={sendOpen}
        baseUrl={baseUrl}
        onSend={handleSendTest}
        onClose={() => setSendOpen(false)}
      />

      <ReplayWebhookDrawer
        open={replayOpen}
        detail={detail}
        onReplay={handleReplay}
        onClose={() => setReplayOpen(false)}
      />

      <ClearRequestsModal
        open={confirmClearOpen}
        totalCount={totalCount}
        clearing={clearingAll}
        onConfirm={() => void handleClearAll()}
        onClose={() => setConfirmClearOpen(false)}
      />
    </>
  );
}
