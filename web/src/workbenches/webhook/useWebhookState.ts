import { useCallback, useEffect, useRef, useState } from "react";
import { api } from "@/api/client";
import { useScopedT } from "@/i18n";
import { webhookMessages } from "@/i18n/workbenches/webhook";
import type { ReplayPayload, SendTestWebhookPayload } from "./WebhookDialogs";
import type {
  DetailSubTab,
  ReplayRecord,
  SignatureCheck,
  WebhookRequestDetail,
  WebhookRequestsResult,
  WebhookRequestSummary,
  WebhookRule,
  WebhookRulesResult,
  WebhookStats,
  WebhookTab,
  WebhookTarget,
  WebhookTargetsResult,
} from "./types";

interface UseWebhookStateArgs {
  project: string;
  running: boolean;
  activeTab: WebhookTab;
  onToast: (msg: string, isError?: boolean) => void;
  onRefresh: () => Promise<void>;
}

export function useWebhookState({
  project,
  running,
  activeTab,
  onToast,
  onRefresh,
}: UseWebhookStateArgs) {
  const wt = useScopedT(webhookMessages);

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
  const [targets, setTargets] = useState<WebhookTarget[]>([]);
  const [stats, setStats] = useState<WebhookStats | null>(null);
  const [replaying, setReplaying] = useState(false);
  const [clearingAll, setClearingAll] = useState(false);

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
      setStats(await inspect<WebhookStats>("stats"));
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

  const loadTargets = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<WebhookTargetsResult>("targets");
      setTargets(res.targets || []);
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

  useEffect(() => {
    selectSeqRef.current++;
    listSeqRef.current++;
    setSelectedId(null);
    setDetail(null);
    if (running) {
      void loadRequests(appliedQuery, methodFilter);
      void loadTargets();
      void loadRules();
      void loadStats();
    } else {
      setRequests([]);
      setTotalCount(0);
      setTargets([]);
      setRules([]);
      setStats(null);
    }
  }, [project, running]); // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => {
    if (!running || filterText === appliedQuery) return;
    const timer = window.setTimeout(() => {
      setAppliedQuery(filterText);
      void loadRequests(filterText, methodFilter);
    }, 180);
    return () => window.clearTimeout(timer);
  }, [appliedQuery, filterText, loadRequests, methodFilter, running]);

  useEffect(() => {
    if (!running) return;
    void loadRequests(appliedQuery, methodFilter);
  }, [methodFilter]); // eslint-disable-line react-hooks/exhaustive-deps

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
      await Promise.all([loadRequests(), loadTargets(), loadRules(), loadStats()]);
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

  const executeReplay = async (params: Record<string, unknown>, switchToReplaysTab: boolean) => {
    setReplaying(true);
    try {
      const res = await inspect<{
        replay: { status_code: number; duration_ms: number; error?: string };
        request: WebhookRequestDetail;
      }>("replay", params);
      if (res.replay.error) {
        onToast(wt("toast.replayErr", { err: res.replay.error }), true);
      } else {
        onToast(wt("toast.replayed", { status: res.replay.status_code, ms: res.replay.duration_ms }));
      }
      setDetail(res.request);
      if (switchToReplaysTab) setDetailTab("replays");
      await Promise.all([loadRequests(), loadTargets()]);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setReplaying(false);
    }
  };

  const handleQuickReplay = async (opts?: { targetId?: string; targetUrl?: string }) => {
    if (!detail) return;
    const params: Record<string, unknown> = { id: detail.id };
    if (opts?.targetId) params.target_id = opts.targetId;
    if (opts?.targetUrl) params.target_url = opts.targetUrl;
    await executeReplay(params, false);
  };

  const handleReplayRecordAgain = async (rep: ReplayRecord) => {
    if (!detail) return;
    const params: Record<string, unknown> = {
      id: detail.id,
      target_url: rep.target_url,
      method: rep.method,
    };
    if (rep.target_id) params.target_id = rep.target_id;
    await executeReplay(params, true);
  };

  const handleReplay = async (payload: ReplayPayload) => {
    let savedTargetId = payload.target_id;
    if (payload.save_as_target) {
      try {
        const u = new URL(payload.target_url);
        const saved = await inspect<{ target: WebhookTarget }>("save_target", {
          name: payload.save_target_name || u.host,
          base_url: `${u.protocol}//${u.host}`,
          path_prefix: detail?.path || "",
        });
        savedTargetId = saved.target.id;
        onToast(wt("toast.targetSaved"));
      } catch {
        // non-fatal
      }
    }
    await executeReplay(
      {
        id: payload.id,
        target_id: savedTargetId,
        target_url: payload.target_url,
        method: payload.method,
        headers: payload.headers,
        body: payload.body,
      },
      true,
    );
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

  const handleClearAll = async (onDone: () => void) => {
    setClearingAll(true);
    try {
      const res = await inspect<{ deleted: number }>("clear");
      onToast(wt("toast.cleared", { count: res.deleted }));
      onDone();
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

  const handleSaveTarget = async (target: Partial<WebhookTarget>) => {
    await inspect("save_target", target as Record<string, unknown>);
    onToast(wt("toast.targetSaved"));
    await Promise.all([loadTargets(), loadRequests(), loadStats()]);
    if (selectedIdRef.current) void selectRequest(selectedIdRef.current);
  };

  const handleDeleteTarget = async (id: string) => {
    try {
      await inspect("delete_target", { id });
      onToast(wt("toast.targetDeleted"));
      await Promise.all([loadTargets(), loadRequests(), loadStats()]);
      if (selectedIdRef.current) void selectRequest(selectedIdRef.current);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleSetDefaultTarget = async (id: string) => {
    try {
      const res = await inspect<{ target: WebhookTarget }>("set_default_target", { id });
      onToast(wt("toast.targetDefault", { name: res.target.name }));
      await loadTargets();
      if (selectedIdRef.current) void selectRequest(selectedIdRef.current);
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

  return {
    filterText,
    setFilterText,
    appliedQuery,
    setAppliedQuery,
    methodFilter,
    setMethodFilter,
    autoRefresh,
    setAutoRefresh,
    requests,
    totalCount,
    selectedId,
    detail,
    loadingDetail,
    detailTab,
    setDetailTab,
    rules,
    targets,
    stats,
    replaying,
    clearingAll,
    loadRequests,
    loadStats,
    selectRequest,
    handleSeedDemo,
    handleSendTest,
    handleQuickReplay,
    handleReplayRecordAgain,
    handleReplay,
    handleDeleteRequest,
    handleClearAll,
    handleSaveRule,
    handleDeleteRule,
    handleResetHits,
    handleSaveTarget,
    handleDeleteTarget,
    handleSetDefaultTarget,
    handleVerifySignature,
  };
}
