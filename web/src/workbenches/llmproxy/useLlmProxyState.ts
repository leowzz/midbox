import { useCallback, useEffect, useRef, useState } from "react";
import { api } from "@/api/client";
import { useScopedT } from "@/i18n";
import { llmproxyMessages } from "@/i18n/workbenches/llmproxy";
import type {
  CassetteDetail,
  CassetteSummary,
  LlmProxyOverview,
  LlmProxyTab,
  ProxyMode,
  SendTestResult,
} from "./types";

interface UseLlmProxyStateArgs {
  project: string;
  running: boolean;
  activeTab: LlmProxyTab;
  onToast: (msg: string, isError?: boolean) => void;
  onRefresh: () => Promise<void>;
}

export function useLlmProxyState({
  project,
  running,
  activeTab,
  onToast,
  onRefresh,
}: UseLlmProxyStateArgs) {
  const lt = useScopedT(llmproxyMessages);
  const [overview, setOverview] = useState<LlmProxyOverview | null>(null);
  const [cassettes, setCassettes] = useState<CassetteSummary[]>([]);
  const [totalCount, setTotalCount] = useState(0);
  const [selectedKey, setSelectedKey] = useState<string | null>(null);
  const [detail, setDetail] = useState<CassetteDetail | null>(null);
  const [search, setSearch] = useState("");
  const [loading, setLoading] = useState(false);
  const [detailLoading, setDetailLoading] = useState(false);
  const reqIdRef = useRef(0);

  const inspect = useCallback(
    <T,>(action: string, params?: Record<string, unknown>) =>
      api.inspectService<T>(project, "llmproxy", action, params),
    [project],
  );

  // Reset instance-generation state on project switch.
  useEffect(() => {
    reqIdRef.current += 1;
    setOverview(null);
    setCassettes([]);
    setTotalCount(0);
    setSelectedKey(null);
    setDetail(null);
  }, [project]);

  const loadList = useCallback(
    async (silent = false) => {
      if (!running) return;
      const rid = ++reqIdRef.current;
      if (!silent) setLoading(true);
      try {
        const [ov, list] = await Promise.all([
          inspect<LlmProxyOverview>("overview"),
          inspect<{ cassettes: CassetteSummary[]; total: number }>("cassettes", {
            q: search.trim(),
            limit: 200,
          }),
        ]);
        if (rid !== reqIdRef.current) return;
        setOverview(ov);
        const items = list.cassettes || [];
        setCassettes(items);
        setTotalCount(list.total ?? items.length);
        setSelectedKey((prev) => {
          if (prev && items.some((i) => i.key === prev)) return prev;
          return items[0]?.key ?? null;
        });
      } catch (err) {
        if (!silent) {
          onToast(err instanceof Error ? err.message : String(err), true);
        }
      } finally {
        if (!silent && rid === reqIdRef.current) setLoading(false);
      }
    },
    [running, inspect, search, onToast],
  );

  useEffect(() => {
    if (!running) {
      setOverview(null);
      setCassettes([]);
      setDetail(null);
      return;
    }
    void loadList(false);
  }, [running, activeTab, loadList]);

  useEffect(() => {
    if (!running || !selectedKey) {
      setDetail(null);
      return;
    }
    let cancelled = false;
    setDetailLoading(true);
    void inspect<CassetteDetail>("get", { key: selectedKey })
      .then((d) => {
        if (!cancelled) setDetail(d);
      })
      .catch(() => {
        if (!cancelled) setDetail(null);
      })
      .finally(() => {
        if (!cancelled) setDetailLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [running, selectedKey, inspect]);

  const handleSetMode = async (mode: ProxyMode) => {
    try {
      await inspect("set_mode", { mode });
      onToast(lt("mode.switched", { mode }));
      await loadList(true);
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleDelete = async (key: string) => {
    try {
      await inspect("delete", { key });
      onToast(lt("detail.deleted", { key: key.slice(0, 12) }));
      await loadList(true);
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleClearAll = async () => {
    try {
      const res = await inspect<{ deleted: number }>("clear");
      onToast(lt("detail.cleared", { count: res.deleted ?? 0 }));
      setSelectedKey(null);
      setDetail(null);
      await loadList(true);
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleSeedDemo = async () => {
    try {
      const res = await inspect<{ seeded: number }>("seed_demo");
      onToast(lt("detail.seeded", { count: res.seeded ?? 2 }));
      await loadList(true);
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleSendTest = async (payload: {
    method: string;
    path: string;
    headers: Record<string, string>;
    body: string;
  }): Promise<SendTestResult> => {
    const res = await inspect<SendTestResult>("send_test", payload);
    onToast(
      lt("send.result", {
        status: res.status_code,
        state: res.proxy_state || "done",
        ms: res.duration_ms,
      }),
      res.status_code >= 400,
    );
    await loadList(true);
    if (res.cassette_key) {
      setSelectedKey(res.cassette_key);
    }
    await onRefresh();
    return res;
  };

  return {
    overview,
    cassettes,
    totalCount,
    selectedKey,
    setSelectedKey,
    detail,
    detailLoading,
    search,
    setSearch,
    loading,
    loadList,
    handleSetMode,
    handleDelete,
    handleClearAll,
    handleSeedDemo,
    handleSendTest,
  };
}
