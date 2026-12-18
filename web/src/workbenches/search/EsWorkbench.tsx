import { useCallback, useEffect, useRef, useState } from "react";
import type { FormEvent } from "react";
import { FilePlus2, FolderPlus, Search, Sparkles } from "lucide-react";
import { api, formatBytes } from "@/api/client";
import { Button } from "@/components/ui";
import { WorkbenchShell } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { esMessages } from "@/i18n/workbenches/es";
import type { WorkbenchProps } from "@/workbenches/registry";
import {
  EsCreateIndexDrawer,
  EsDeleteIndexModal,
  EsIndexDocDrawer,
} from "./EsActionDrawers";
import { EsConsoleTab } from "./EsConsoleTab";
import { EsIndexDetailDrawer } from "./EsIndexDetailDrawer";
import { EsIndicesTab } from "./EsIndicesTab";
import { EsQuickSearchDockBody, EsQuickSearchForm } from "./EsQuickSearchDock";
import { EsRuntimeTab } from "./EsRuntimeTab";
import type {
  ConsoleResultTab,
  DrawerDetailTab,
  EsCompactResult,
  EsIndexDetail,
  EsIndexSummary,
  EsIndicesResult,
  EsRequestResult,
  EsSearchResponse,
  EsSeedResult,
  EsWorkbenchTab,
  HttpMethod,
  QueryPreset,
  SnippetLang,
} from "./types";
import { QUERY_PRESETS, extractHitsMeta, resolveEsTab } from "./utils";

export default function EsWorkbench({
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
  const wt = useScopedT(esMessages);

  const [activeTab, setActiveTab] = useState<EsWorkbenchTab>(() => resolveEsTab(initialTab));

  useEffect(() => {
    setActiveTab(resolveEsTab(initialTab));
  }, [initialTab]);

  const [indices, setIndices] = useState<EsIndexSummary[]>([]);
  const [selectedIndexScope, setSelectedIndexScope] = useState<string>("");
  const [indexFilter, setIndexFilter] = useState("");

  // Dev Console state
  const [method, setMethod] = useState<HttpMethod>("POST");
  const [reqPath, setReqPath] = useState("/_search");
  const [reqBody, setReqBody] = useState(QUERY_PRESETS[0].body);
  const [consoleRunning, setConsoleRunning] = useState(false);
  const [consoleResult, setConsoleResult] = useState<EsRequestResult | null>(null);
  const [resultTab, setResultTab] = useState<ConsoleResultTab>("table");

  // Index Detail SlideDrawer state
  const [detailOpen, setDetailOpen] = useState(false);
  const [detailLoading, setDetailLoading] = useState(false);
  const [indexDetail, setIndexDetail] = useState<EsIndexDetail | null>(null);
  const [detailTab, setDetailTab] = useState<DrawerDetailTab>("docs");
  const detailReqIdRef = useRef(0);

  // Delete Index confirmation modal state
  const [deleteConfirmIndex, setDeleteConfirmIndex] = useState<string | null>(null);
  const [deletingIndex, setDeletingIndex] = useState(false);

  // New Index SlideDrawer state
  const [newIndexOpen, setNewIndexOpen] = useState(false);
  const [newIndexName, setNewIndexName] = useState("");
  const [newIndexMapping, setNewIndexMapping] = useState("");
  const [creatingIndex, setCreatingIndex] = useState(false);

  // Index Document SlideDrawer state
  const [indexDocOpen, setIndexDocOpen] = useState(false);
  const [docTargetIndex, setDocTargetIndex] = useState("");
  const [docIdInput, setDocIdInput] = useState("");
  const [docBodyInput, setDocBodyInput] = useState(() =>
    JSON.stringify(
      {
        title: "Sample Document",
        category: "general",
        price: 49.9,
        created_at: new Date().toISOString(),
      },
      null,
      2,
    ),
  );
  const [indexingDoc, setIndexingDoc] = useState(false);

  // Quick Start snippet language
  const [snippetLang, setSnippetLang] = useState<SnippetLang>("curl");

  // Collapsible Bottom Dock (⌘J) Quick Full-Text Search
  const [dockOpen, setDockOpen] = useState(false);
  const [quickQuery, setQuickQuery] = useState("");
  const [quickSearching, setQuickSearching] = useState(false);
  const [quickResult, setQuickResult] = useState<EsSearchResponse | null>(null);
  const [quickLastQuery, setQuickLastQuery] = useState("");

  const running = service.state === "running";
  const endpoint = `http://${service.host}:${service.port}`;

  const inspect = useCallback(
    <T,>(action: string, params: Record<string, unknown> = {}) =>
      api.inspectService<T>(project, "es", action, params),
    [project],
  );

  const loadIndices = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<EsIndicesResult>("indices");
      setIndices(res.indices || []);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, onToast, running]);

  useEffect(() => {
    if (running) {
      void loadIndices();
    } else {
      setIndices([]);
      setConsoleResult(null);
      setQuickResult(null);
    }
  }, [project, running, loadIndices]);

  const executeConsoleRequest = useCallback(
    async (override?: { method: HttpMethod; path: string; body: string }) => {
      if (!running) return;
      const m = override?.method ?? method;
      const p = (override?.path ?? reqPath).trim() || "/";
      const b = override?.body ?? reqBody;
      setConsoleRunning(true);
      try {
        const res = await inspect<EsRequestResult>("request", {
          method: m,
          path: p,
          body: b,
        });
        setConsoleResult(res);
        // Auto-select Table when hits or array results exist, otherwise JSON.
        const hitsInfo = extractHitsMeta(res.body_json);
        if (hitsInfo.hits.length > 0 || Array.isArray(res.body_json)) {
          setResultTab("table");
        } else if (res.body_json !== undefined) {
          setResultTab("json");
        } else {
          setResultTab("raw");
        }
        if (m !== "GET") {
          void loadIndices();
          void onRefresh();
        }
      } catch (err) {
        onToast(err instanceof Error ? err.message : String(err), true);
      } finally {
        setConsoleRunning(false);
      }
    },
    [running, method, reqPath, reqBody, inspect, loadIndices, onRefresh, onToast],
  );

  const applyPreset = (preset: QueryPreset) => {
    const resolvedPath =
      preset.id === "match_all" && selectedIndexScope
        ? `/${selectedIndexScope}/_search`
        : preset.path;
    setMethod(preset.method);
    setReqPath(resolvedPath);
    setReqBody(preset.body);
    void executeConsoleRequest({
      method: preset.method,
      path: resolvedPath,
      body: preset.body,
    });
  };

  const handleQueryIndex = useCallback(
    (indexName: string) => {
      setMethod("POST");
      setReqPath(`/${indexName}/_search`);
      const body = JSON.stringify({ query: { match_all: {} }, size: 20 }, null, 2);
      setReqBody(body);
      setActiveTab("console");
      void executeConsoleRequest({
        method: "POST",
        path: `/${indexName}/_search`,
        body,
      });
    },
    [executeConsoleRequest],
  );

  const openIndexDetail = useCallback(
    async (indexName: string) => {
      const reqId = ++detailReqIdRef.current;
      setDetailOpen(true);
      setDetailLoading(true);
      setDetailTab("docs");
      try {
        const res = await inspect<EsIndexDetail>("index_detail", {
          index: indexName,
          limit: 30,
        });
        if (reqId !== detailReqIdRef.current) return;
        setIndexDetail(res);
      } catch (err) {
        if (reqId !== detailReqIdRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
        setDetailOpen(false);
      } finally {
        if (reqId === detailReqIdRef.current) {
          setDetailLoading(false);
        }
      }
    },
    [inspect, onToast],
  );

  const confirmDeleteIndex = useCallback(async () => {
    if (!deleteConfirmIndex) return;
    const name = deleteConfirmIndex;
    setDeletingIndex(true);
    try {
      await inspect("delete_index", { index: name });
      onToast(wt("toast.indexDeleted", { name }));
      setDeleteConfirmIndex(null);
      setIndexDetail((prev) => {
        if (prev?.name === name) {
          setDetailOpen(false);
          return null;
        }
        return prev;
      });
      setSelectedIndexScope((prev) => (prev === name ? "" : prev));
      await loadIndices();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setDeletingIndex(false);
    }
  }, [deleteConfirmIndex, inspect, loadIndices, onRefresh, onToast, wt]);

  const handleDeleteSampleDoc = async (indexName: string, docId: string) => {
    try {
      await inspect("delete_doc", { index: indexName, id: docId });
      onToast(wt("toast.docDeleted", { target: `${indexName}/${docId}` }));
      await openIndexDetail(indexName);
      await loadIndices();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleCreateIndex = async (e: FormEvent) => {
    e.preventDefault();
    const name = newIndexName.trim().toLowerCase();
    if (!name) return;
    setCreatingIndex(true);
    try {
      let mappingsObj: Record<string, unknown> | undefined;
      if (newIndexMapping.trim()) {
        mappingsObj = JSON.parse(newIndexMapping) as Record<string, unknown>;
      }
      await inspect("create_index", {
        index: name,
        ...(mappingsObj ? { mappings: mappingsObj } : {}),
      });
      setNewIndexOpen(false);
      setNewIndexName("");
      setNewIndexMapping("");
      onToast(wt("toast.indexCreated", { name }));
      await loadIndices();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setCreatingIndex(false);
    }
  };

  const handleIndexDoc = async (e: FormEvent) => {
    e.preventDefault();
    const idx = docTargetIndex.trim().toLowerCase();
    if (!idx) return;
    setIndexingDoc(true);
    try {
      // Validate JSON before sending
      JSON.parse(docBodyInput);
      const res = await inspect<{ _id: string; result: string }>("index_doc", {
        index: idx,
        id: docIdInput.trim(),
        doc: docBodyInput,
      });
      setIndexDocOpen(false);
      setDocIdInput("");
      onToast(wt("toast.docIndexed", { target: `${idx}/${res._id}`, result: res.result }));
      await loadIndices();
      await onRefresh();
      if (detailOpen && indexDetail?.name === idx) {
        await openIndexDetail(idx);
      }
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setIndexingDoc(false);
    }
  };

  const handleSeedDemo = async () => {
    try {
      const res = await inspect<EsSeedResult>("seed_demo");
      onToast(wt("toast.demoSeeded", { count: res.docs_seeded, indices: res.indices.join(", ") }));
      await loadIndices();
      await onRefresh();
      if (activeTab === "console") {
        void executeConsoleRequest({
          method: "POST",
          path: "/products/_search",
          body: JSON.stringify({ query: { match_all: {} }, size: 20 }, null, 2),
        });
        setMethod("POST");
        setReqPath("/products/_search");
        setReqBody(JSON.stringify({ query: { match_all: {} }, size: 20 }, null, 2));
      }
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleCompactSnapshot = async () => {
    try {
      const res = await inspect<EsCompactResult>("compact");
      onToast(wt("toast.snapshotCompacted", { size: formatBytes(res.storage_bytes || 0) }));
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleQuickSearch = async (e: FormEvent) => {
    e.preventDefault();
    const q = quickQuery.trim();
    if (!q || !running) return;
    setDockOpen(true);
    setQuickSearching(true);
    setQuickLastQuery(q);
    try {
      const res = await inspect<EsSearchResponse>("search", {
        index: selectedIndexScope,
        query: {
          multi_match: {
            query: q,
            fuzziness: "AUTO",
          },
        },
        size: 12,
        highlight: {
          fields: { "*": {} },
        },
      });
      setQuickResult(res);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setQuickSearching(false);
    }
  };

  const quickHits = quickResult?.hits?.hits ?? [];
  const quickTotal =
    typeof quickResult?.hits?.total === "number"
      ? quickResult.hits.total
      : quickResult?.hits?.total?.value;

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          { id: "console", label: wt("tab.console") },
          { id: "indices", label: wt("tab.indices"), badge: running ? indices.length : undefined },
          { id: "runtime", label: t("common.quickStartRuntime") },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          const next = id as EsWorkbenchTab;
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "runtime"}
        contextSlot={
          activeTab !== "runtime" ? (
            <div className="flex items-center gap-1.5">
              <Search className="w-3.5 h-3.5 text-muted shrink-0" />
              <select
                aria-label={wt("aria.indexScope")}
                value={selectedIndexScope}
                onChange={(e) => {
                  const next = e.target.value;
                  setSelectedIndexScope(next);
                  setReqPath((prev) => {
                    if (prev === "/_search" || /^\/[^/]+\/_search$/.test(prev)) {
                      return next ? `/${next}/_search` : "/_search";
                    }
                    return prev;
                  });
                }}
                className="field-input font-mono h-7 !py-0 !px-2 text-[12px] shadow-xs max-w-[180px]"
              >
                <option value="">{wt("scope.allIndices")}</option>
                {indices.map((idx) => (
                  <option key={idx.name} value={idx.name}>
                    {idx.name} ({idx.docs_count})
                  </option>
                ))}
              </select>
            </div>
          ) : undefined
        }
        actions={
          activeTab !== "runtime" ? (
            <>
              <Button size="sm" disabled={!running} onClick={() => void handleSeedDemo()}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{t("common.seedDemo")}</span>
              </Button>
              <Button
                size="sm"
                disabled={!running}
                onClick={() => {
                  setDocTargetIndex(selectedIndexScope || indices[0]?.name || "products");
                  setIndexDocOpen(true);
                }}
              >
                <FilePlus2 className="w-3.5 h-3.5" />
                <span>{wt("btn.indexDoc")}</span>
              </Button>
              <Button
                size="sm"
                variant="primary"
                disabled={!running}
                onClick={() => setNewIndexOpen(true)}
              >
                <FolderPlus className="w-3.5 h-3.5" />
                <span>{wt("btn.newIndex")}</span>
              </Button>
            </>
          ) : undefined
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
        dock={{
          title: wt("dock.title", { scope: selectedIndexScope || wt("scope.allIndicesShort") }),
          summary:
            quickResult && quickLastQuery
              ? wt("dock.summary", {
                  query: quickLastQuery,
                  count: quickTotal ?? quickHits.length,
                  ms: quickResult.took,
                })
              : undefined,
          open: dockOpen,
          onToggle: () => setDockOpen((o) => !o),
          collapsedBar: (
            <EsQuickSearchForm
              compact
              selectedIndexScope={selectedIndexScope}
              quickQuery={quickQuery}
              onQuickQueryChange={setQuickQuery}
              quickSearching={quickSearching}
              onSubmit={(e) => void handleQuickSearch(e)}
            />
          ),
          children: (
            <EsQuickSearchDockBody
              selectedIndexScope={selectedIndexScope}
              quickQuery={quickQuery}
              onQuickQueryChange={setQuickQuery}
              quickSearching={quickSearching}
              quickResult={quickResult}
              quickLastQuery={quickLastQuery}
              onSubmit={(e) => void handleQuickSearch(e)}
            />
          ),
        }}
      >
        {activeTab === "console" && (
          <EsConsoleTab
            indicesCount={indices.length}
            method={method}
            onMethodChange={setMethod}
            reqPath={reqPath}
            onReqPathChange={setReqPath}
            reqBody={reqBody}
            onReqBodyChange={setReqBody}
            consoleRunning={consoleRunning}
            consoleResult={consoleResult}
            resultTab={resultTab}
            onResultTabChange={setResultTab}
            onExecute={() => void executeConsoleRequest()}
            onApplyPreset={applyPreset}
            onSeedDemo={() => void handleSeedDemo()}
            onCopy={onCopy}
          />
        )}

        {activeTab === "indices" && (
          <EsIndicesTab
            indices={indices}
            indexFilter={indexFilter}
            onIndexFilterChange={setIndexFilter}
            totalDocs={service.metrics.item_count}
            selectedIndexName={detailOpen ? (indexDetail?.name ?? null) : null}
            onRefreshIndices={() => void loadIndices()}
            onSelectIndex={(name) => void openIndexDetail(name)}
            onQueryIndex={handleQueryIndex}
            onRequestDeleteIndex={setDeleteConfirmIndex}
          />
        )}

        {activeTab === "runtime" && (
          <EsRuntimeTab
            service={service}
            endpoint={endpoint}
            running={running}
            indicesCount={indices.length}
            snippetLang={snippetLang}
            onSnippetLangChange={setSnippetLang}
            onSeedDemo={() => void handleSeedDemo()}
            onCompactSnapshot={() => void handleCompactSnapshot()}
            onCopy={onCopy}
          />
        )}
      </WorkbenchShell>

      <EsIndexDetailDrawer
        open={detailOpen}
        loading={detailLoading}
        indexDetail={indexDetail}
        detailTab={detailTab}
        onDetailTabChange={setDetailTab}
        onClose={() => setDetailOpen(false)}
        onRequestDeleteIndex={setDeleteConfirmIndex}
        onOpenIndexDoc={(indexName) => {
          setDocTargetIndex(indexName);
          setIndexDocOpen(true);
        }}
        onDeleteSampleDoc={(indexName, docId) => void handleDeleteSampleDoc(indexName, docId)}
        onCopy={onCopy}
      />

      <EsCreateIndexDrawer
        open={newIndexOpen}
        endpoint={endpoint}
        indexName={newIndexName}
        onIndexNameChange={setNewIndexName}
        mapping={newIndexMapping}
        onMappingChange={setNewIndexMapping}
        creating={creatingIndex}
        onClose={() => setNewIndexOpen(false)}
        onSubmit={(e) => void handleCreateIndex(e)}
      />

      <EsIndexDocDrawer
        open={indexDocOpen}
        endpoint={endpoint}
        indices={indices}
        targetIndex={docTargetIndex}
        onTargetIndexChange={setDocTargetIndex}
        docId={docIdInput}
        onDocIdChange={setDocIdInput}
        docBody={docBodyInput}
        onDocBodyChange={setDocBodyInput}
        indexing={indexingDoc}
        onClose={() => setIndexDocOpen(false)}
        onSubmit={(e) => void handleIndexDoc(e)}
      />

      <EsDeleteIndexModal
        indexName={deleteConfirmIndex}
        deleting={deletingIndex}
        onCancel={() => setDeleteConfirmIndex(null)}
        onConfirm={() => void confirmDeleteIndex()}
      />
    </>
  );
}
