import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Database, Plus, Sparkles } from "lucide-react";
import { api, formatBytes } from "@/api/client";
import { Button } from "@/components/ui";
import { WorkbenchShell } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mongoMessages } from "@/i18n/workbenches/mongo";
import type { WorkbenchProps } from "@/workbenches/registry";
import {
  MongoDropCollectionModal,
  MongoIndexesDrawer,
  MongoNewCollectionDrawer,
} from "./MongoCollectionDrawers";
import { MongoCollectionsTab } from "./MongoCollectionsTab";
import { useMongoCommandDock } from "./MongoCommandDock";
import {
  MongoDocInspectorDrawer,
  MongoInsertDocDrawer,
} from "./MongoDocumentDrawers";
import { MongoQueryTab, useMongoQueryStudio } from "./MongoQueryTab";
import { MongoQuickStartTab } from "./MongoQuickStartTab";
import {
  PAGE_SIZE,
  type BrowserView,
  type MongoCollectionEntry,
  type MongoCollectionsResult,
  type MongoCompactResult,
  type MongoDatabaseEntry,
  type MongoDatabasesResult,
  type MongoDoc,
  type MongoFindResult,
  type SnippetLang,
  type WorkbenchTab,
} from "./types";
import { resolveTab } from "./utils";

export default function MongoWorkbench({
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
  const wt = useScopedT(mongoMessages);
  const defaultDbOpt = String(service.options?.default_db || "test");
  const running = service.state === "running";

  const [activeTab, setActiveTab] = useState<WorkbenchTab>(() => resolveTab(initialTab));

  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);

  const [databases, setDatabases] = useState<MongoDatabaseEntry[]>([]);
  const [activeDb, setActiveDb] = useState<string>(defaultDbOpt);
  const [collections, setCollections] = useState<MongoCollectionEntry[]>([]);
  const [collFilter, setCollFilter] = useState("");
  const [selectedColl, setSelectedColl] = useState<string | null>(null);

  // Document browser state
  const [browserView, setBrowserView] = useState<BrowserView>("cards");
  const [docFilterText, setDocFilterText] = useState("{}");
  const [docSortText, setDocSortText] = useState('{"_id": 1}');
  const [docPage, setDocPage] = useState(0);
  const [docTotal, setDocTotal] = useState(0);
  const [docElapsedUs, setDocElapsedUs] = useState<number | null>(null);
  const [documents, setDocuments] = useState<MongoDoc[]>([]);
  const [loadingDocs, setLoadingDocs] = useState(false);

  // Quick Start snippet tab
  const [snippetLang, setSnippetLang] = useState<SnippetLang>("mongosh");
  const [seeding, setSeeding] = useState(false);

  // SlideDrawers & Modals
  const [newCollDrawerOpen, setNewCollDrawerOpen] = useState(false);
  const [dropConfirmOpen, setDropConfirmOpen] = useState(false);
  const [droppingColl, setDroppingColl] = useState(false);
  const [insertDrawerOpen, setInsertDrawerOpen] = useState(false);
  const [indexesDrawerOpen, setIndexesDrawerOpen] = useState(false);

  const [docDrawerOpen, setDocDrawerOpen] = useState(false);
  const [editingColl, setEditingColl] = useState<string | null>(null);
  const [editingDocId, setEditingDocId] = useState<unknown>(null);
  const [editingDocReadOnly, setEditingDocReadOnly] = useState(false);
  const [docEditorText, setDocEditorText] = useState("{}");
  const [savingDoc, setSavingDoc] = useState(false);

  // Monotonic request guards against stale async overwrites
  const collectionsReqRef = useRef(0);
  const docsReqRef = useRef(0);

  const inspect = useCallback(
    <T,>(action: string, params: Record<string, unknown> = {}) =>
      api.inspectService<T>(project, "mongo", action, { db: activeDb, ...params }),
    [project, activeDb],
  );

  const queryStudio = useMongoQueryStudio({
    collections,
    selectedColl,
    inspect,
    onToast,
  });
  const { setQueryColl, syncQueryCollFromList } = queryStudio;

  const loadDatabases = useCallback(async () => {
    if (!running) return;
    try {
      const res = await api.inspectService<MongoDatabasesResult>(project, "mongo", "databases");
      const list = res.databases || [];
      setDatabases(list);
      if (list.length > 0 && !list.some((d) => d.name === activeDb)) {
        if (!activeDb) {
          setActiveDb(list[0].name);
        }
      }
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [activeDb, onToast, project, running]);

  const loadCollections = useCallback(
    async (dbOverride?: string) => {
      if (!running) return;
      const targetDb = dbOverride ?? activeDb;
      const reqId = ++collectionsReqRef.current;
      try {
        const res = await api.inspectService<MongoCollectionsResult>(
          project,
          "mongo",
          "collections",
          { db: targetDb },
        );
        if (reqId !== collectionsReqRef.current) return;
        const list = res.collections || [];
        setCollections(list);
        setSelectedColl((prev) => {
          if (prev && list.some((c) => c.name === prev)) return prev;
          return list.length > 0 ? list[0].name : null;
        });
        syncQueryCollFromList(list);
      } catch (err) {
        if (reqId !== collectionsReqRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [activeDb, onToast, project, running, syncQueryCollFromList],
  );

  const loadDocuments = useCallback(
    async (
      coll?: string | null,
      pageOverride?: number,
      filterOverride?: string,
      sortOverride?: string,
    ) => {
      const targetColl = coll ?? selectedColl;
      const reqId = ++docsReqRef.current;
      if (!running || !targetColl) {
        setDocuments([]);
        setDocTotal(0);
        setDocElapsedUs(null);
        setLoadingDocs(false);
        return;
      }
      const p = pageOverride ?? docPage;
      const f = (filterOverride ?? docFilterText).trim() || "{}";
      const s = (sortOverride ?? docSortText).trim() || "{}";
      setLoadingDocs(true);
      try {
        const res = await inspect<MongoFindResult>("find", {
          collection: targetColl,
          filter: f,
          sort: s,
          limit: PAGE_SIZE,
          skip: p * PAGE_SIZE,
        });
        if (reqId !== docsReqRef.current) return;
        setDocuments(res.documents || []);
        setDocTotal(res.total || 0);
        setDocElapsedUs(res.elapsed_us ?? null);
      } catch (err) {
        if (reqId !== docsReqRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
      } finally {
        if (reqId === docsReqRef.current) {
          setLoadingDocs(false);
        }
      }
    },
    [docFilterText, docPage, docSortText, inspect, onToast, running, selectedColl],
  );

  useEffect(() => {
    if (running) {
      void loadDatabases();
      void loadCollections();
    } else {
      setDatabases([]);
      setCollections([]);
      setSelectedColl(null);
      setDocuments([]);
      setDocTotal(0);
    }
  }, [project, activeDb, running]); // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => {
    if (running && selectedColl) {
      setDocPage(0);
      void loadDocuments(selectedColl, 0);
    } else {
      setDocuments([]);
      setDocTotal(0);
    }
  }, [selectedColl, activeDb, running]); // eslint-disable-line react-hooks/exhaustive-deps

  const dock = useMongoCommandDock({
    activeDb,
    inspect,
    onToast,
    onAfterCommand: async () => {
      await loadDatabases();
      await loadCollections();
      await onRefresh();
    },
  });

  // --- Actions ---

  const handleSeedDemo = async () => {
    setSeeding(true);
    try {
      await inspect("seed_demo", { db: activeDb });
      onToast(wt("toast.demoSeeded", { db: activeDb }));
      await onRefresh();
      await loadDatabases();
      await loadCollections(activeDb);
      if (selectedColl) {
        await loadDocuments(selectedColl, 0);
      }
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setSeeding(false);
    }
  };

  const handleCompactSnapshot = async () => {
    try {
      const res = await inspect<MongoCompactResult>("compact");
      onToast(wt("toast.snapshotCompacted", { size: formatBytes(res.size_bytes || 0) }));
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleCollectionCreated = async (dbTarget: string, collTarget: string) => {
    if (dbTarget !== activeDb) {
      setActiveDb(dbTarget);
    }
    await loadDatabases();
    await loadCollections(dbTarget);
    setSelectedColl(collTarget);
    setQueryColl(collTarget);
    await onRefresh();
  };

  const handleDropCollection = async () => {
    if (!selectedColl) return;
    setDroppingColl(true);
    try {
      await inspect("drop_collection", { collection: selectedColl });
      setDropConfirmOpen(false);
      onToast(wt("toast.collDropped", { target: `${activeDb}.${selectedColl}` }));
      setSelectedColl(null);
      setDocuments([]);
      setDocTotal(0);
      await loadDatabases();
      await loadCollections();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setDroppingColl(false);
    }
  };

  const openDocInspector = (doc: MongoDoc, collName: string | null, readOnly = false) => {
    const missingId = doc._id === undefined || doc._id === null;
    setEditingColl(collName);
    setEditingDocId(doc._id ?? null);
    setEditingDocReadOnly(readOnly || !collName || missingId);
    setDocEditorText(JSON.stringify(doc, null, 2));
    setDocDrawerOpen(true);
  };

  const handleSaveDoc = async (e: React.FormEvent) => {
    e.preventDefault();
    const targetColl = editingColl;
    if (!targetColl || editingDocId === null) return;
    setSavingDoc(true);
    try {
      JSON.parse(docEditorText);
      await inspect("update_doc", {
        collection: targetColl,
        id: editingDocId,
        update: docEditorText,
      });
      setDocDrawerOpen(false);
      onToast(wt("toast.docUpdated"));
      if (targetColl === selectedColl) {
        await loadDocuments();
      }
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setSavingDoc(false);
    }
  };

  const handleDeleteDoc = async (idOverride?: unknown, collOverride?: string | null) => {
    const targetColl = collOverride ?? editingColl ?? selectedColl;
    const targetId = idOverride ?? editingDocId;
    if (!targetColl || targetId === null || targetId === undefined) return;
    try {
      await inspect("delete_doc", { collection: targetColl, id: targetId });
      setDocDrawerOpen(false);
      onToast(wt("toast.docDeleted"));
      await loadCollections();
      if (targetColl === selectedColl) {
        await loadDocuments();
      }
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleDocInserted = async (collection: string) => {
    await loadCollections();
    await loadDocuments(collection, 0);
    setDocPage(0);
    await onRefresh();
  };

  const handleAfterIndexChange = async () => {
    await loadCollections();
    await onRefresh();
  };

  const dbOptions = useMemo(() => {
    const names = new Set<string>([defaultDbOpt, activeDb]);
    for (const d of databases) names.add(d.name);
    return Array.from(names).filter(Boolean).sort();
  }, [activeDb, databases, defaultDbOpt]);

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          { id: "collections", label: wt("tab.collections"), badge: running ? collections.length : undefined },
          { id: "query", label: wt("tab.query") },
          { id: "quickstart", label: t("common.quickStartRuntime") },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          const next = id as WorkbenchTab;
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "quickstart"}
        contextSlot={
          activeTab !== "quickstart" ? (
            <div className="flex items-center gap-1.5">
              <Database className="w-3.5 h-3.5 text-muted shrink-0" />
              <select
                aria-label={wt("aria.databaseSelect")}
                value={activeDb}
                onChange={(e) => {
                  setActiveDb(e.target.value);
                  setSelectedColl(null);
                }}
                className="field-input font-mono h-7 !py-0 !px-2 text-[12px] shadow-xs"
              >
                {dbOptions.map((name) => (
                  <option key={name} value={name}>
                    {name}
                  </option>
                ))}
              </select>
            </div>
          ) : undefined
        }
        actions={
          activeTab !== "quickstart" ? (
            <>
              <Button size="sm" disabled={!running || seeding} onClick={() => void handleSeedDemo()}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{seeding ? wt("btn.seeding") : t("common.seedDemo")}</span>
              </Button>
              <Button
                size="sm"
                disabled={!running}
                onClick={() => setNewCollDrawerOpen(true)}
              >
                <Plus className="w-3.5 h-3.5" />
                <span>{wt("btn.newColl")}</span>
              </Button>
              <Button
                size="sm"
                variant="primary"
                disabled={!running || !selectedColl}
                onClick={() => setInsertDrawerOpen(true)}
              >
                <Plus className="w-3.5 h-3.5" />
                <span>{wt("btn.insertDoc")}</span>
              </Button>
            </>
          ) : undefined
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
        dock={dock}
      >
        {activeTab === "collections" && (
          <MongoCollectionsTab
            activeDb={activeDb}
            collections={collections}
            collFilter={collFilter}
            onCollFilterChange={setCollFilter}
            selectedColl={selectedColl}
            onSelectColl={(id) => {
              setSelectedColl(id);
              setQueryColl(id);
            }}
            onRefreshCollections={() => void loadCollections()}
            browserView={browserView}
            onBrowserViewChange={setBrowserView}
            docFilterText={docFilterText}
            onDocFilterTextChange={setDocFilterText}
            docSortText={docSortText}
            onDocSortTextChange={setDocSortText}
            docPage={docPage}
            onDocPageChange={setDocPage}
            docTotal={docTotal}
            docElapsedUs={docElapsedUs}
            documents={documents}
            loadingDocs={loadingDocs}
            seeding={seeding}
            onLoadDocuments={loadDocuments}
            onOpenIndexes={() => {
              if (selectedColl) setIndexesDrawerOpen(true);
            }}
            onOpenInsert={() => setInsertDrawerOpen(true)}
            onOpenDropConfirm={() => setDropConfirmOpen(true)}
            onOpenNewColl={() => setNewCollDrawerOpen(true)}
            onSeedDemo={() => void handleSeedDemo()}
            onInspectDoc={openDocInspector}
            onDeleteDoc={handleDeleteDoc}
            onCopy={onCopy}
          />
        )}

        {activeTab === "query" && (
          <MongoQueryTab
            activeDb={activeDb}
            collections={collections}
            selectedColl={selectedColl}
            studio={queryStudio}
            onInspectDoc={openDocInspector}
            onCopy={onCopy}
          />
        )}

        {activeTab === "quickstart" && (
          <MongoQuickStartTab
            service={service}
            activeDb={activeDb}
            collectionsCount={collections.length}
            running={running}
            seeding={seeding}
            snippetLang={snippetLang}
            onSnippetLangChange={setSnippetLang}
            onSeedDemo={() => void handleSeedDemo()}
            onCompactSnapshot={() => void handleCompactSnapshot()}
            onCopy={onCopy}
          />
        )}
      </WorkbenchShell>

      <MongoNewCollectionDrawer
        open={newCollDrawerOpen}
        onClose={() => setNewCollDrawerOpen(false)}
        project={project}
        serviceHost={service.host}
        servicePort={service.port}
        activeDb={activeDb}
        onToast={onToast}
        onCreated={handleCollectionCreated}
      />

      <MongoDocInspectorDrawer
        open={docDrawerOpen}
        onClose={() => setDocDrawerOpen(false)}
        activeDb={activeDb}
        editingColl={editingColl}
        editingDocId={editingDocId}
        readOnly={editingDocReadOnly}
        docEditorText={docEditorText}
        onDocEditorTextChange={setDocEditorText}
        saving={savingDoc}
        onSave={handleSaveDoc}
        onDelete={() => handleDeleteDoc()}
        onCopy={onCopy}
      />

      <MongoInsertDocDrawer
        open={insertDrawerOpen}
        onClose={() => setInsertDrawerOpen(false)}
        activeDb={activeDb}
        selectedColl={selectedColl}
        inspect={inspect}
        onToast={onToast}
        onInserted={handleDocInserted}
      />

      <MongoIndexesDrawer
        open={indexesDrawerOpen}
        onClose={() => setIndexesDrawerOpen(false)}
        activeDb={activeDb}
        selectedColl={selectedColl}
        running={running}
        inspect={inspect}
        onToast={onToast}
        onAfterIndexChange={handleAfterIndexChange}
      />

      <MongoDropCollectionModal
        open={dropConfirmOpen}
        activeDb={activeDb}
        selectedColl={selectedColl}
        dropping={droppingColl}
        onClose={() => setDropConfirmOpen(false)}
        onConfirm={handleDropCollection}
      />
    </>
  );
}
