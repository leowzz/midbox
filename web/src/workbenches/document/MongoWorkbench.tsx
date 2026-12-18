import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  ChevronLeft,
  ChevronRight,
  Code2,
  Copy,
  Database,
  FileJson,
  KeyRound,
  Layers,
  Plus,
  RefreshCw,
  Sparkles,
  Table2,
  Trash2,
} from "lucide-react";
import { api, formatBytes } from "@/api/client";
import {
  Button,
  EmptyState,
  IconButton,
  Modal,
  SegmentedTabs,
  SlideDrawer,
} from "@/components/ui";
import {
  JsonCodeBlock,
  KeyValueTable,
  QueryStudio,
  SplitBrowser,
  StructuredTable,
  WorkbenchShell,
  type BrowserItem,
  type TableColumn,
} from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mongoMessages } from "@/i18n/workbenches/mongo";
import type { WorkbenchProps } from "@/workbenches/registry";

// --- Local TypeScript Types (kept strictly inside web/src/workbenches/document/) ---

interface MongoDatabaseEntry {
  name: string;
  collections: number;
  documents: number;
  size_bytes: number;
}

interface MongoDatabasesResult {
  default_db: string;
  databases: MongoDatabaseEntry[];
}

interface MongoCollectionEntry {
  name: string;
  count: number;
  index_count: number;
  storage_bytes: number;
  avg_obj_bytes: number;
}

interface MongoCollectionsResult {
  db: string;
  collections: MongoCollectionEntry[];
}

type MongoDoc = Record<string, unknown>;

interface MongoFindResult {
  db: string;
  collection: string;
  total: number;
  returned: number;
  skip: number;
  limit: number;
  elapsed_us: number;
  documents: MongoDoc[];
}

interface MongoAggregateResult {
  db: string;
  collection: string;
  count: number;
  elapsed_us: number;
  documents: MongoDoc[];
}

interface MongoIndexEntry {
  name: string;
  key: Record<string, unknown>;
  unique: boolean;
  v: number;
}

interface MongoIndexesResult {
  db: string;
  collection: string;
  indexes: MongoIndexEntry[];
}

interface MongoCommandResult {
  db: string;
  ok: boolean;
  elapsed_us: number;
  reply: Record<string, unknown>;
}

interface MongoCompactResult {
  status: string;
  size_bytes: number;
}

interface CmdLogEntry {
  id: number;
  db: string;
  cmd: string;
  reply: string;
  ok: boolean;
  elapsedUs: number;
}

type WorkbenchTab = "collections" | "query" | "quickstart";
type QueryMode = "find" | "aggregate";
type ResultView = "table" | "json" | "raw";
type BrowserView = "cards" | "table";
type SnippetLang = "mongosh" | "go" | "python" | "node";

const PAGE_SIZE = 20;

const DEFAULT_FIND_QUERY = JSON.stringify(
  {
    filter: {},
    sort: { _id: 1 },
    projection: {},
    limit: 50,
  },
  null,
  2,
);

const DEFAULT_AGG_PIPELINE = JSON.stringify(
  [
    { $match: {} },
    { $limit: 25 },
  ],
  null,
  2,
);

function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  const m = Math.floor(seconds / 60);
  if (m < 60) return `${m}m ${Math.floor(seconds % 60)}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

function formatDocId(id: unknown, noIdLabel = "(no _id)"): string {
  if (id === null || id === undefined) return noIdLabel;
  if (typeof id === "string" || typeof id === "number" || typeof id === "boolean") {
    return String(id);
  }
  if (typeof id === "object" && id !== null && "$oid" in id) {
    return `ObjectId("${String((id as { $oid: unknown }).$oid)}")`;
  }
  return JSON.stringify(id);
}

function formatCellValue(v: unknown, formatArrayCount?: (count: number) => string): string {
  if (v === null) return "null";
  if (v === undefined) return "—";
  if (typeof v === "string") return v.length > 64 ? `${v.slice(0, 64)}…` : v;
  if (typeof v === "number" || typeof v === "boolean") return String(v);
  if (typeof v === "object") {
    if ("$oid" in (v as Record<string, unknown>)) {
      return String((v as { $oid: unknown }).$oid);
    }
    if ("$date" in (v as Record<string, unknown>)) {
      return String((v as { $date: unknown }).$date);
    }
    if (Array.isArray(v)) {
      return formatArrayCount ? formatArrayCount(v.length) : `[${v.length} items]`;
    }
    const str = JSON.stringify(v);
    return str.length > 56 ? `${str.slice(0, 56)}…` : str;
  }
  return String(v);
}

function buildDynamicColumns(
  docs: MongoDoc[],
  noIdLabel?: string,
  formatArrayCount?: (count: number) => string,
): TableColumn<MongoDoc>[] {
  const keys: string[] = [];
  const seen = new Set<string>();
  const addKey = (k: string) => {
    if (!seen.has(k)) {
      seen.add(k);
      keys.push(k);
    }
  };
  for (const doc of docs.slice(0, 25)) {
    if ("_id" in doc) addKey("_id");
    for (const k of Object.keys(doc)) {
      if (keys.length >= 7) break;
      addKey(k);
    }
  }
  if (keys.length === 0) {
    addKey("_id");
  }
  return keys.map((k) => ({
    key: k,
    header: k,
    render: (row) => (
      <span
        className={`block max-w-[240px] truncate ${k === "_id" ? "text-ink font-medium" : "text-muted"}`}
        title={typeof row[k] === "object" ? JSON.stringify(row[k]) : String(row[k] ?? "")}
      >
        {k === "_id"
          ? formatDocId(row[k], noIdLabel)
          : formatCellValue(row[k], formatArrayCount)}
      </span>
    ),
  }));
}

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

  const resolveTab = (t?: string): WorkbenchTab => {
    if (t === "query") return "query";
    if (t === "runtime" || t === "quickstart") return "quickstart";
    return "collections";
  };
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

  // Query & Pipeline Studio state
  const [queryMode, setQueryMode] = useState<QueryMode>("find");
  const [queryColl, setQueryColl] = useState<string>("");
  const [queryText, setQueryText] = useState<string>(DEFAULT_FIND_QUERY);
  const [queryRunning, setQueryRunning] = useState(false);
  const [resultView, setResultView] = useState<ResultView>("table");
  const [queryDocs, setQueryDocs] = useState<MongoDoc[]>([]);
  const [queryRaw, setQueryRaw] = useState<unknown>(null);
  const [queryMeta, setQueryMeta] = useState<string>("");
  const [queryError, setQueryError] = useState<string | null>(null);
  const [lastQueryHasProjection, setLastQueryHasProjection] = useState(false);

  // Quick Start snippet tab
  const [snippetLang, setSnippetLang] = useState<SnippetLang>("mongosh");
  const [seeding, setSeeding] = useState(false);

  // SlideDrawers & Modals
  const [newCollDrawerOpen, setNewCollDrawerOpen] = useState(false);
  const [newDbName, setNewDbName] = useState(defaultDbOpt);
  const [newCollName, setNewCollName] = useState("");
  const [creatingColl, setCreatingColl] = useState(false);
  const [dropConfirmOpen, setDropConfirmOpen] = useState(false);
  const [droppingColl, setDroppingColl] = useState(false);

  const [docDrawerOpen, setDocDrawerOpen] = useState(false);
  const [editingColl, setEditingColl] = useState<string | null>(null);
  const [editingDocId, setEditingDocId] = useState<unknown>(null);
  const [editingDocReadOnly, setEditingDocReadOnly] = useState(false);
  const [docEditorText, setDocEditorText] = useState("{}");
  const [savingDoc, setSavingDoc] = useState(false);

  // Monotonic request guards against stale async overwrites
  const collectionsReqRef = useRef(0);
  const docsReqRef = useRef(0);
  const indexesReqRef = useRef(0);

  const [insertDrawerOpen, setInsertDrawerOpen] = useState(false);
  const [insertText, setInsertText] = useState('{\n  "name": "example",\n  "createdAt": { "$date": "2026-01-01T00:00:00Z" }\n}');
  const [insertingDoc, setInsertingDoc] = useState(false);

  const [indexesDrawerOpen, setIndexesDrawerOpen] = useState(false);
  const [indexes, setIndexes] = useState<MongoIndexEntry[]>([]);
  const [newIdxKey, setNewIdxKey] = useState('{"email": 1}');
  const [newIdxName, setNewIdxName] = useState("");
  const [newIdxUnique, setNewIdxUnique] = useState(false);
  const [creatingIdx, setCreatingIdx] = useState(false);

  // Collapsible Bottom Dock (Quick Command Runner)
  const [dockOpen, setDockOpen] = useState(false);
  const [cmdInput, setCmdInput] = useState('{"ping": 1}');
  const [cmdLog, setCmdLog] = useState<CmdLogEntry[]>([]);
  const [cmdHistory, setCmdHistory] = useState<string[]>([
    '{"ping": 1}',
    '{"dbStats": 1}',
    '{"listCollections": 1}',
  ]);
  const [histIdx, setHistIdx] = useState(-1);
  const cmdOutRef = useRef<HTMLDivElement | null>(null);

  const inspect = useCallback(
    <T,>(action: string, params: Record<string, unknown> = {}) =>
      api.inspectService<T>(project, "mongo", action, { db: activeDb, ...params }),
    [project, activeDb],
  );

  const loadDatabases = useCallback(async () => {
    if (!running) return;
    try {
      const res = await api.inspectService<MongoDatabasesResult>(project, "mongo", "databases");
      const list = res.databases || [];
      setDatabases(list);
      if (list.length > 0 && !list.some((d) => d.name === activeDb)) {
        // Keep activeDb if user explicitly picked or default exists, unless default is empty and another db exists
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
        setQueryColl((prev) => {
          if (prev && list.some((c) => c.name === prev)) return prev;
          return list.length > 0 ? list[0].name : "";
        });
      } catch (err) {
        if (reqId !== collectionsReqRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [activeDb, onToast, project, running],
  );

  const loadDocuments = useCallback(
    async (coll?: string | null, pageOverride?: number, filterOverride?: string, sortOverride?: string) => {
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

  const loadIndexes = useCallback(
    async (coll?: string | null) => {
      const targetColl = coll ?? selectedColl;
      const reqId = ++indexesReqRef.current;
      if (!running || !targetColl) {
        setIndexes([]);
        return;
      }
      try {
        const res = await inspect<MongoIndexesResult>("indexes", { collection: targetColl });
        if (reqId !== indexesReqRef.current) return;
        setIndexes(res.indexes || []);
      } catch (err) {
        if (reqId !== indexesReqRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [inspect, onToast, running, selectedColl],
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

  useEffect(() => {
    if (cmdOutRef.current) {
      cmdOutRef.current.scrollTop = cmdOutRef.current.scrollHeight;
    }
  }, [cmdLog, dockOpen]);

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

  const handleCreateCollection = async (e: React.FormEvent) => {
    e.preventDefault();
    const dbTarget = newDbName.trim() || activeDb;
    const collTarget = newCollName.trim();
    if (!collTarget) return;
    setCreatingColl(true);
    try {
      await api.inspectService(project, "mongo", "create_collection", {
        db: dbTarget,
        collection: collTarget,
      });
      setNewCollDrawerOpen(false);
      setNewCollName("");
      if (dbTarget !== activeDb) {
        setActiveDb(dbTarget);
      }
      onToast(wt("toast.collCreated", { target: `${dbTarget}.${collTarget}` }));
      await loadDatabases();
      await loadCollections(dbTarget);
      setSelectedColl(collTarget);
      setQueryColl(collTarget);
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setCreatingColl(false);
    }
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

  const handleInsertDoc = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!selectedColl) return;
    setInsertingDoc(true);
    try {
      JSON.parse(insertText);
      await inspect("insert_doc", { collection: selectedColl, document: insertText });
      setInsertDrawerOpen(false);
      onToast(wt("toast.docInserted", { collection: selectedColl }));
      await loadCollections();
      await loadDocuments(selectedColl, 0);
      setDocPage(0);
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setInsertingDoc(false);
    }
  };

  const openIndexesDrawer = async () => {
    if (!selectedColl) return;
    setIndexesDrawerOpen(true);
    await loadIndexes(selectedColl);
  };

  const handleCreateIndex = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!selectedColl) return;
    setCreatingIdx(true);
    try {
      JSON.parse(newIdxKey);
      await inspect("create_index", {
        collection: selectedColl,
        key: newIdxKey,
        name: newIdxName.trim(),
        unique: newIdxUnique,
      });
      setNewIdxName("");
      setNewIdxUnique(false);
      onToast(wt("toast.indexCreated"));
      await loadIndexes(selectedColl);
      await loadCollections();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setCreatingIdx(false);
    }
  };

  const handleDropIndex = async (name: string) => {
    if (!selectedColl) return;
    try {
      await inspect("drop_index", { collection: selectedColl, name });
      onToast(wt("toast.indexDropped", { name }));
      await loadIndexes(selectedColl);
      await loadCollections();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  // --- Query Studio ---

  const handleSwitchQueryMode = (mode: QueryMode) => {
    setQueryMode(mode);
    setQueryError(null);
    if (mode === "find") {
      setQueryText(DEFAULT_FIND_QUERY);
    } else {
      setQueryText(DEFAULT_AGG_PIPELINE);
    }
  };

  const handleRunQuery = async () => {
    const coll = queryColl || selectedColl || "";
    if (!coll) {
      onToast(wt("toast.selectCollFirst"), true);
      return;
    }
    setQueryRunning(true);
    setQueryError(null);
    try {
      if (queryMode === "find") {
        const parsed = JSON.parse(queryText.trim() || "{}") as Record<string, unknown>;
        const isEnvelope =
          typeof parsed === "object" &&
          parsed !== null &&
          ("filter" in parsed || "sort" in parsed || "projection" in parsed || "limit" in parsed || "skip" in parsed);
        const params: Record<string, unknown> = isEnvelope
          ? {
              collection: coll,
              filter: parsed.filter ?? {},
              sort: parsed.sort ?? {},
              projection: parsed.projection ?? {},
              limit: Number(parsed.limit ?? 50),
              skip: Number(parsed.skip ?? 0),
            }
          : {
              collection: coll,
              filter: parsed,
              limit: 50,
            };
        const projObj = isEnvelope && parsed.projection && typeof parsed.projection === "object"
          ? (parsed.projection as Record<string, unknown>)
          : {};
        setLastQueryHasProjection(Object.keys(projObj).length > 0);
        const res = await inspect<MongoFindResult>("find", params);
        setQueryDocs(res.documents || []);
        setQueryRaw(res);
        setQueryMeta(
          wt("query.findMeta", {
            returned: res.returned,
            total: res.total,
            ms: (res.elapsed_us / 1000).toFixed(2),
          }),
        );
      } else {
        setLastQueryHasProjection(true);
        const parsed = JSON.parse(queryText.trim() || "[]");
        if (!Array.isArray(parsed)) {
          throw new Error(wt("err.pipelineArray"));
        }
        const res = await inspect<MongoAggregateResult>("aggregate", {
          collection: coll,
          pipeline: queryText,
        });
        setQueryDocs(res.documents || []);
        setQueryRaw(res);
        setQueryMeta(
          wt("query.aggMeta", { count: res.count, ms: (res.elapsed_us / 1000).toFixed(2) }),
        );
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      setQueryError(msg);
      onToast(msg, true);
    } finally {
      setQueryRunning(false);
    }
  };

  const applyPreset = (mode: QueryMode, payload: unknown, suggestedColl?: string) => {
    setQueryMode(mode);
    setQueryError(null);
    setQueryText(JSON.stringify(payload, null, 2));
    if (suggestedColl && collections.some((c) => c.name === suggestedColl)) {
      setQueryColl(suggestedColl);
    }
  };

  // --- Quick Command Dock ---

  const handleRunDockCommand = async (e: React.FormEvent) => {
    e.preventDefault();
    const raw = cmdInput.trim();
    if (!raw) return;
    setCmdHistory((prev) => [...prev.slice(-40), raw]);
    setHistIdx(-1);
    setDockOpen(true);
    try {
      try {
        const parsed = JSON.parse(raw);
        if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
          throw new Error(wt("err.cmdJsonObject"));
        }
      } catch (parseErr) {
        if (/^(db\.|show\s+|use\s+)/i.test(raw)) {
          throw new Error(wt("err.cmdMongoshHint"));
        }
        throw new Error(
          wt("err.cmdInvalidJson", {
            reason: parseErr instanceof Error ? parseErr.message : String(parseErr),
          }),
        );
      }
      const res = await inspect<MongoCommandResult>("command", { command: raw });
      setCmdLog((prev) => [
        ...prev.slice(-40),
        {
          id: Date.now() + Math.random(),
          db: activeDb,
          cmd: raw,
          reply: JSON.stringify(res.reply, null, 2),
          ok: res.ok,
          elapsedUs: res.elapsed_us,
        },
      ]);
      await loadDatabases();
      await loadCollections();
      await onRefresh();
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      setCmdLog((prev) => [
        ...prev.slice(-40),
        {
          id: Date.now() + Math.random(),
          db: activeDb,
          cmd: raw,
          reply: msg,
          ok: false,
          elapsedUs: 0,
        },
      ]);
      onToast(msg, true);
    }
  };

  const handleDockKeyDown = (e: React.KeyboardEvent<HTMLInputElement>) => {
    if (e.key === "ArrowUp" && cmdHistory.length) {
      e.preventDefault();
      const next = histIdx === -1 ? cmdHistory.length - 1 : Math.max(0, histIdx - 1);
      setHistIdx(next);
      setCmdInput(cmdHistory[next]);
    } else if (e.key === "ArrowDown" && cmdHistory.length) {
      e.preventDefault();
      if (histIdx === -1 || histIdx >= cmdHistory.length - 1) {
        setHistIdx(-1);
        setCmdInput("");
      } else {
        const next = histIdx + 1;
        setHistIdx(next);
        setCmdInput(cmdHistory[next]);
      }
    }
  };

  // --- Derived Data ---

  const dbOptions = useMemo(() => {
    const names = new Set<string>([defaultDbOpt, activeDb]);
    for (const d of databases) names.add(d.name);
    return Array.from(names).filter(Boolean).sort();
  }, [activeDb, databases, defaultDbOpt]);

  const filteredCollections = useMemo(() => {
    const q = collFilter.trim().toLowerCase();
    if (!q || q === "*") return collections;
    return collections.filter((c) => c.name.toLowerCase().includes(q));
  }, [collFilter, collections]);

  const browserItems: BrowserItem[] = useMemo(
    () =>
      filteredCollections.map((c) => ({
        id: c.name,
        label: c.name,
        sublabel: wt(c.index_count === 1 ? "coll.indexSingle" : "coll.indexPlural", {
          count: c.index_count,
          size: formatBytes(c.storage_bytes),
        }),
        badge: c.count.toLocaleString(),
      })),
    [filteredCollections, wt],
  );

  const activeCollInfo = useMemo(
    () => collections.find((c) => c.name === selectedColl) ?? null,
    [collections, selectedColl],
  );

  const formatArrayCount = useCallback(
    (count: number) => wt("cell.arrayItems", { count }),
    [wt],
  );
  const noIdLabel = wt("doc.noId");
  const browserColumns = useMemo(
    () => buildDynamicColumns(documents, noIdLabel, formatArrayCount),
    [documents, noIdLabel, formatArrayCount],
  );
  const queryColumns = useMemo(
    () => buildDynamicColumns(queryDocs, noIdLabel, formatArrayCount),
    [queryDocs, noIdLabel, formatArrayCount],
  );

  const totalPages = Math.max(1, Math.ceil(docTotal / PAGE_SIZE));
  const uri = `mongodb://${service.host}:${service.port}/${activeDb}`;

  const codeSnippets: Record<SnippetLang, { label: string; code: string }> = useMemo(
    () => ({
      mongosh: {
        label: "mongosh",
        code: `mongosh "${uri}"\n\n# Inspect collections & run a quick find\nshow collections\ndb.users.find({ plan: "pro" }).sort({ age: -1 })`,
      },
      go: {
        label: "Go (mongo-go-driver)",
        code: `client, err := mongo.Connect(ctx, options.Client().ApplyURI("${uri}"))\nif err != nil {\n\tlog.Fatal(err)\n}\ndefer client.Disconnect(ctx)\n\ncoll := client.Database("${activeDb}").Collection("users")\ncur, err := coll.Find(ctx, bson.M{"plan": "pro"})`,
      },
      python: {
        label: "Python (pymongo)",
        code: `from pymongo import MongoClient\n\nclient = MongoClient("${uri}")\ndb = client["${activeDb}"]\nfor doc in db.users.find({"plan": "pro"}):\n    print(doc)`,
      },
      node: {
        label: "Node.js (mongodb)",
        code: `import { MongoClient } from "mongodb";\n\nconst client = new MongoClient("${uri}");\nawait client.connect();\nconst users = await client.db("${activeDb}").collection("users").find({ plan: "pro" }).toArray();\nconsole.log(users);`,
      },
    }),
    [activeDb, uri],
  );

  const runtimeRows = useMemo(() => {
    const rows: Array<{ key: string; value: string }> = [
      { key: "uri", value: uri },
      { key: "protocol", value: service.meta.protocol },
      { key: "engine", value: service.meta.engine },
      { key: "endpoint", value: `${service.host}:${service.port}` },
      { key: "data_dir", value: service.data_dir || "-" },
      { key: "uptime", value: formatDuration(service.metrics.uptime_seconds || 0) },
      { key: "error_count", value: String(service.metrics.error_count ?? 0) },
    ];
    for (const [k, v] of Object.entries(service.options ?? {})) {
      rows.push({ key: `option.${k}`, value: String(v) });
    }
    for (const [k, v] of Object.entries(service.metrics.extra ?? {})) {
      rows.push({
        key: `metric.${k}`,
        value: typeof v === "object" ? JSON.stringify(v) : String(v),
      });
    }
    return rows;
  }, [service, uri]);

  const lastCmdEntry = cmdLog[cmdLog.length - 1];

  const dockForm = (compact: boolean) => (
    <form
      onSubmit={(e) => void handleRunDockCommand(e)}
      className={`flex items-center gap-2 ${
        compact ? "w-full" : "px-3.5 py-2 border-t border-line bg-surface shrink-0"
      }`}
    >
      <span className="font-mono text-ok font-bold text-[12px] shrink-0">{activeDb}&gt;</span>
      <input
        type="text"
        value={cmdInput}
        onChange={(e) => setCmdInput(e.target.value)}
        onKeyDown={handleDockKeyDown}
        autoComplete="off"
        placeholder='{"ping": 1} | {"dbStats": 1} | {"listCollections": 1}'
        className="flex-1 min-w-0 border-0 bg-transparent outline-none font-mono text-[12px] text-ink placeholder:text-faint"
      />
      <Button type="submit" variant={compact ? "default" : "primary"} size="xs">
        {t("common.run")}
      </Button>
    </form>
  );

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
          <div className="flex items-center gap-1.5">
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
                  db: {name}
                </option>
              ))}
            </select>
            <Button
              size="sm"
              disabled={!running}
              onClick={() => {
                setNewDbName(activeDb);
                setNewCollName("");
                setNewCollDrawerOpen(true);
              }}
            >
              <Plus className="w-3.5 h-3.5" />
              <span>{t("common.new")}</span>
            </Button>
          </div>
        }
        actions={
          <Button
            size="sm"
            variant="primary"
            disabled={!running || !selectedColl}
            onClick={() => setInsertDrawerOpen(true)}
          >
            <Plus className="w-3.5 h-3.5" />
            <span>{wt("btn.insertDoc")}</span>
          </Button>
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
        dock={{
          title: wt("dock.title", { db: activeDb }),
          summary: lastCmdEntry
            ? `${lastCmdEntry.cmd} (${lastCmdEntry.elapsedUs} µs)`
            : wt("dock.summaryDefault"),
          open: dockOpen,
          onToggle: () => setDockOpen((o) => !o),
          collapsedBar: dockForm(true),
          children: (
            <>
              <div
                ref={cmdOutRef}
                className="flex-1 overflow-y-auto px-3.5 py-2.5 font-mono text-[12px] flex flex-col gap-2.5 min-h-0"
              >
                {cmdLog.length === 0 ? (
                  <div className="text-faint text-[12px]">
                    {wt("dock.hintPrefix")}
                    <code>{activeDb}</code>
                    {wt("dock.hintSuffix")}
                  </div>
                ) : (
                  cmdLog.map((entry) => (
                    <div key={entry.id} className="flex flex-col gap-1">
                      <div className="text-muted flex items-center gap-2">
                        <span>
                          {entry.db}&gt; {entry.cmd}
                        </span>
                        <span className="text-faint text-[10.5px] tnum">{entry.elapsedUs} µs</span>
                      </div>
                      <pre
                        className={`m-0 whitespace-pre-wrap break-words text-[11.5px] leading-relaxed ${
                          entry.ok ? "text-ok" : "text-err"
                        }`}
                      >
                        {entry.reply}
                      </pre>
                    </div>
                  ))
                )}
              </div>
              {dockForm(false)}
            </>
          ),
        }}
      >
        {/* Tab 1: Collections SplitBrowser */}
        {activeTab === "collections" && (
          <SplitBrowser
            filter={collFilter}
            filterPlaceholder={wt("coll.filterPlaceholder")}
            filterResetValue=""
            onFilterChange={setCollFilter}
            onFilterSubmit={() => void loadCollections()}
            countLabel={wt("coll.countLabel", { count: collections.length, db: activeDb })}
            toolbarExtra={
              <IconButton
                subtle
                onClick={() => void loadCollections()}
                title={wt("coll.refresh")}
                aria-label={wt("coll.refresh")}
              >
                <RefreshCw className="w-3.5 h-3.5" />
              </IconButton>
            }
            items={browserItems}
            selectedId={selectedColl}
            emptyText={wt("coll.emptyList", { db: activeDb })}
            onSelect={(id) => {
              setSelectedColl(id);
              setQueryColl(id);
            }}
            detailHeader={
              <>
                <div className="flex items-center gap-2 min-w-0">
                  <strong className="font-mono text-[13px] font-semibold truncate text-ink">
                    {selectedColl ? `${activeDb}.${selectedColl}` : wt("doc.browserTitle")}
                  </strong>
                  {activeCollInfo && (
                    <>
                      <span className="text-[11px] font-mono px-1.5 py-0.5 rounded-[5px] bg-surface border border-line text-muted tnum shrink-0">
                        {wt("coll.docsBadge", { count: activeCollInfo.count.toLocaleString() })}
                      </span>
                      <span className="text-[11px] font-mono px-1.5 py-0.5 rounded-[5px] bg-surface border border-line text-muted tnum shrink-0">
                        {wt("coll.idxBadge", { count: activeCollInfo.index_count })}
                      </span>
                    </>
                  )}
                </div>
                {selectedColl && (
                  <div className="flex items-center gap-1.5 shrink-0 flex-wrap">
                    <Button size="sm" onClick={() => void openIndexesDrawer()}>
                      <KeyRound className="w-3 h-3" />
                      <span>{wt("btn.indexes")}</span>
                    </Button>
                    <Button size="sm" variant="primary" onClick={() => setInsertDrawerOpen(true)}>
                      <Plus className="w-3 h-3" />
                      <span>{wt("btn.insert")}</span>
                    </Button>
                    <Button size="sm" variant="danger" onClick={() => setDropConfirmOpen(true)}>
                      <Trash2 className="w-3 h-3" />
                      <span>{wt("btn.drop")}</span>
                    </Button>
                  </div>
                )}
              </>
            }
            detailBody={
              !selectedColl ? (
                <EmptyState
                  icon={<Database className="w-4 h-4" />}
                  title={
                    collections.length === 0
                      ? wt("empty.dbEmpty", { db: activeDb })
                      : wt("empty.selectColl")
                  }
                  description={
                    collections.length === 0
                      ? wt("empty.dbEmptyDesc")
                      : wt("empty.selectCollDesc")
                  }
                  action={
                    collections.length === 0 ? (
                      <>
                        <Button disabled={seeding} onClick={() => void handleSeedDemo()}>
                          <Sparkles className="w-3.5 h-3.5" />
                          <span>{seeding ? wt("btn.seeding") : wt("btn.seedDemoDb")}</span>
                        </Button>
                        <Button
                          variant="primary"
                          onClick={() => {
                            setNewDbName(activeDb);
                            setNewCollDrawerOpen(true);
                          }}
                        >
                          <Plus className="w-3.5 h-3.5" />
                          <span>{wt("btn.newColl")}</span>
                        </Button>
                      </>
                    ) : undefined
                  }
                />
              ) : (
                <div className="flex flex-col gap-3">
                  {/* Quick JSON Filter & Sort Bar */}
                  <form
                    onSubmit={(e) => {
                      e.preventDefault();
                      setDocPage(0);
                      void loadDocuments(selectedColl, 0);
                    }}
                    className="flex items-center gap-2 flex-wrap"
                  >
                    <div className="flex-1 min-w-[200px] flex items-center gap-1.5">
                      <span className="text-[11px] font-mono text-faint shrink-0">
                        {wt("doc.filterLabel")}
                      </span>
                      <input
                        type="text"
                        value={docFilterText}
                        onChange={(e) => setDocFilterText(e.target.value)}
                        placeholder='{"plan": "pro"}'
                        className="field-input font-mono flex-1 min-w-0 h-7 !py-0 text-[12px]"
                      />
                    </div>
                    <div className="w-[170px] flex items-center gap-1.5">
                      <span className="text-[11px] font-mono text-faint shrink-0">
                        {wt("doc.sortLabel")}
                      </span>
                      <input
                        type="text"
                        value={docSortText}
                        onChange={(e) => setDocSortText(e.target.value)}
                        placeholder='{"_id": 1}'
                        className="field-input font-mono flex-1 min-w-0 h-7 !py-0 text-[12px]"
                      />
                    </div>
                    <Button type="submit" size="sm" variant="primary" disabled={loadingDocs}>
                      {wt("btn.find")}
                    </Button>
                    <SegmentedTabs
                      items={[
                        { id: "cards", label: wt("view.cards") },
                        { id: "table", label: wt("view.table") },
                      ]}
                      value={browserView}
                      onChange={(v) => setBrowserView(v as BrowserView)}
                    />
                  </form>

                  {/* Documents List */}
                  {documents.length === 0 ? (
                    <EmptyState
                      icon={<FileJson className="w-4 h-4" />}
                      title={wt("empty.noDocs")}
                      description={wt("empty.noDocsDesc")}
                      action={
                        <>
                          {docFilterText.trim() !== "{}" && (
                            <Button
                              onClick={() => {
                                setDocFilterText("{}");
                                setDocPage(0);
                                void loadDocuments(selectedColl, 0, "{}");
                              }}
                            >
                              {t("common.clearFilter")}
                            </Button>
                          )}
                          <Button variant="primary" onClick={() => setInsertDrawerOpen(true)}>
                            <Plus className="w-3.5 h-3.5" />
                            <span>{wt("btn.insertDocument")}</span>
                          </Button>
                        </>
                      }
                    />
                  ) : browserView === "table" ? (
                    <StructuredTable
                      columns={browserColumns}
                      rows={documents}
                      rowKey={(row, i) => `${formatDocId(row._id)}-${i}`}
                      onRowClick={(row) => openDocInspector(row, selectedColl, false)}
                    />
                  ) : (
                    <div className="flex flex-col gap-2">
                      {documents.map((doc, idx) => {
                        const idLabel = formatDocId(doc._id, noIdLabel);
                        const entries = Object.entries(doc).filter(([k]) => k !== "_id");
                        return (
                          <div
                            key={`${idLabel}-${idx}`}
                            onClick={() => openDocInspector(doc, selectedColl, false)}
                            className="border border-line rounded-[8px] bg-surface hover:border-line-strong hover:bg-hover/40 transition-colors cursor-pointer overflow-hidden"
                          >
                            <div className="flex items-center justify-between gap-2 px-3 py-1.5 border-b border-line/70 bg-subtle">
                              <span className="font-mono text-[12px] font-semibold text-ink truncate">
                                _id: {idLabel}
                              </span>
                              <div
                                className="flex items-center gap-1 shrink-0"
                                onClick={(e) => e.stopPropagation()}
                              >
                                <span className="text-[10.5px] font-mono text-faint mr-1 tnum">
                                  {wt("doc.fieldsCount", { count: entries.length })}
                                </span>
                                <IconButton
                                  subtle
                                  title={wt("doc.copyJson")}
                                  aria-label={wt("doc.copyJsonAria")}
                                  onClick={() => onCopy(JSON.stringify(doc, null, 2))}
                                >
                                  <Copy className="w-3 h-3" />
                                </IconButton>
                                <IconButton
                                  subtle
                                  title={wt("doc.deleteDoc")}
                                  aria-label={wt("doc.deleteDoc")}
                                  onClick={() => void handleDeleteDoc(doc._id, selectedColl)}
                                >
                                  <Trash2 className="w-3 h-3 text-err" />
                                </IconButton>
                              </div>
                            </div>
                            <div className="px-3 py-2 font-mono text-[12px] grid grid-cols-1 sm:grid-cols-2 gap-x-4 gap-y-1">
                              {entries.slice(0, 8).map(([k, v]) => (
                                <div key={k} className="flex items-baseline gap-1.5 min-w-0">
                                  <span className="text-faint shrink-0">{k}:</span>
                                  <span className="text-ink truncate">
                                    {formatCellValue(v, formatArrayCount)}
                                  </span>
                                </div>
                              ))}
                              {entries.length > 8 && (
                                <div className="text-faint text-[11px]">
                                  {wt("doc.moreFields", { count: entries.length - 8 })}
                                </div>
                              )}
                            </div>
                          </div>
                        );
                      })}
                    </div>
                  )}
                </div>
              )
            }
            detailFooter={
              selectedColl ? (
                <div className="flex items-center justify-between gap-2 px-3.5 py-2 border-t border-line bg-subtle text-[11.5px] font-mono text-muted tnum shrink-0">
                  <span>
                    {docTotal === 0
                      ? wt("pager.zeroDocs")
                      : wt("pager.range", {
                          from: docPage * PAGE_SIZE + 1,
                          to: Math.min((docPage + 1) * PAGE_SIZE, docTotal),
                          total: docTotal.toLocaleString(),
                        })}
                    {docElapsedUs !== null ? ` · ${(docElapsedUs / 1000).toFixed(2)} ms` : ""}
                  </span>
                  <div className="flex items-center gap-1.5">
                    <Button
                      size="xs"
                      disabled={docPage === 0 || loadingDocs}
                      onClick={() => {
                        const next = Math.max(0, docPage - 1);
                        setDocPage(next);
                        void loadDocuments(selectedColl, next);
                      }}
                    >
                      <ChevronLeft className="w-3 h-3" />
                      <span>{wt("pager.prev")}</span>
                    </Button>
                    <span className="px-1">
                      {docPage + 1} / {totalPages}
                    </span>
                    <Button
                      size="xs"
                      disabled={docPage + 1 >= totalPages || loadingDocs}
                      onClick={() => {
                        const next = docPage + 1;
                        setDocPage(next);
                        void loadDocuments(selectedColl, next);
                      }}
                    >
                      <span>{wt("pager.next")}</span>
                      <ChevronRight className="w-3 h-3" />
                    </Button>
                  </div>
                </div>
              ) : undefined
            }
          />
        )}

        {/* Tab 2: Query & Pipeline Studio */}
        {activeTab === "query" && (
          <QueryStudio
            title={queryMode === "find" ? wt("query.findTitle") : wt("query.aggTitle")}
            query={queryText}
            onQueryChange={setQueryText}
            onRun={() => void handleRunQuery()}
            running={queryRunning}
            placeholder={
              queryMode === "find"
                ? '{"filter": {"plan": "pro"}, "sort": {"age": -1}, "projection": {"name": 1, "email": 1}, "limit": 20}'
                : '[{"$match": {"status": "paid"}}, {"$group": {"_id": "$userId", "revenue": {"$sum": "$total"}}}]'
            }
            editorToolbarExtra={
              <div className="flex items-center gap-1.5 flex-wrap">
                <SegmentedTabs
                  items={[
                    { id: "find", label: wt("query.modeFind") },
                    { id: "aggregate", label: wt("query.modeAgg") },
                  ]}
                  value={queryMode}
                  onChange={(m) => handleSwitchQueryMode(m as QueryMode)}
                />
                <select
                  aria-label={wt("aria.targetColl")}
                  value={queryColl}
                  onChange={(e) => setQueryColl(e.target.value)}
                  className="field-input font-mono h-6 !py-0 !px-2 text-[11.5px]"
                >
                  {collections.length === 0 ? (
                    <option value="">{wt("query.noColls")}</option>
                  ) : (
                    collections.map((c) => (
                      <option key={c.name} value={c.name}>
                        {activeDb}.{c.name}
                      </option>
                    ))
                  )}
                </select>
                <div className="hidden lg:flex items-center gap-1 ml-1">
                  <Button
                    size="xs"
                    variant="subtle"
                    onClick={() =>
                      applyPreset("find", { filter: {}, sort: { _id: 1 }, limit: 25 })
                    }
                  >
                    {wt("preset.allDocs")}
                  </Button>
                  <Button
                    size="xs"
                    variant="subtle"
                    onClick={() =>
                      applyPreset(
                        "find",
                        {
                          filter: { plan: { $in: ["pro", "enterprise"] } },
                          projection: { name: 1, email: 1, plan: 1, age: 1 },
                          sort: { age: -1 },
                        },
                        "users",
                      )
                    }
                  >
                    {wt("preset.filterProject")}
                  </Button>
                  <Button
                    size="xs"
                    variant="subtle"
                    onClick={() =>
                      applyPreset(
                        "aggregate",
                        [
                          { $match: { status: "paid" } },
                          {
                            $group: {
                              _id: "$userId",
                              orders: { $sum: 1 },
                              totalSpent: { $sum: "$total" },
                              avgOrder: { $avg: "$total" },
                            },
                          },
                          { $sort: { totalSpent: -1 } },
                        ],
                        "orders",
                      )
                    }
                  >
                    {wt("preset.groupSum")}
                  </Button>
                  <Button
                    size="xs"
                    variant="subtle"
                    onClick={() =>
                      applyPreset(
                        "aggregate",
                        [
                          {
                            $lookup: {
                              from: "users",
                              localField: "userId",
                              foreignField: "_id",
                              as: "customer",
                            },
                          },
                          { $unwind: "$customer" },
                          {
                            $project: {
                              status: 1,
                              total: 1,
                              customerName: "$customer.name",
                            },
                          },
                        ],
                        "orders",
                      )
                    }
                  >
                    {wt("preset.lookupJoin")}
                  </Button>
                </div>
              </div>
            }
            resultMeta={queryMeta || undefined}
            resultTabs={[
              { id: "table", label: wt("view.table"), badge: queryDocs.length || undefined },
              { id: "json", label: "JSON" },
              { id: "raw", label: wt("view.raw") },
            ]}
            activeResultTab={resultView}
            onResultTabChange={(v) => setResultView(v as ResultView)}
            resultActions={
              queryRaw ? (
                <Button
                  size="xs"
                  onClick={() => onCopy(JSON.stringify(resultView === "raw" ? queryRaw : queryDocs, null, 2))}
                >
                  <Copy className="w-3 h-3" />
                  <span>{t("common.copy")}</span>
                </Button>
              ) : undefined
            }
            resultBody={
              queryError ? (
                <div className="text-[12.5px] font-mono text-err bg-err-soft px-3.5 py-3 rounded-[8px]">
                  {queryError}
                </div>
              ) : queryRaw === null ? (
                <EmptyState
                  icon={<Table2 className="w-4 h-4" />}
                  title={wt("query.emptyTitle")}
                  description={wt("query.emptyDesc")}
                />
              ) : resultView === "table" ? (
                <StructuredTable
                  columns={queryColumns}
                  rows={queryDocs}
                  rowKey={(row, i) => `${formatDocId(row._id)}-${i}`}
                  onRowClick={(row) =>
                    openDocInspector(
                      row,
                      queryColl || selectedColl,
                      queryMode === "aggregate" || lastQueryHasProjection || !("_id" in row),
                    )
                  }
                  emptyText={wt("query.zeroDocs")}
                />
              ) : resultView === "json" ? (
                <JsonCodeBlock value={queryDocs} label={wt("label.docsJson")} onCopy={onCopy} />
              ) : (
                <JsonCodeBlock value={queryRaw} label={wt("label.rawResponse")} onCopy={onCopy} />
              )
            }
          />
        )}

        {/* Tab 3: Quick Start & Runtime */}
        {activeTab === "quickstart" && (
          <div className="flex-1 overflow-y-auto min-h-0">
            <div className="w-full max-w-[960px] mx-auto flex flex-col gap-4 pb-4">
              {/* Live Metrics */}
              <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{wt("metric.documents")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {service.metrics.item_count.toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{wt("metric.collections")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {Number(service.metrics.extra?.collections ?? collections.length).toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{t("common.throughput")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {Math.round(service.metrics.ops_per_sec).toLocaleString()}{" "}
                    <span className="text-[11.5px] font-normal text-muted">ops/s</span>
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{wt("metric.walSnapshot")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {formatBytes(service.metrics.storage_bytes)}
                  </div>
                </div>
              </div>

              {/* Demo Seed & Snapshot Compaction */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
                <div>
                  <div className="text-[13.5px] font-semibold text-ink">{wt("maint.title")}</div>
                  <div className="text-[12px] text-muted mt-0.5">
                    {wt("maint.desc1")}
                    <code>users</code>
                    {wt("maint.desc2")}
                    <code>products</code>
                    {wt("maint.desc3")}
                    <code>orders</code>
                    {wt("maint.desc4")}
                    <code>{activeDb}</code>
                    {wt("maint.desc5")}
                  </div>
                </div>
                <div className="flex items-center gap-2">
                  <Button size="sm" variant="primary" disabled={!running || seeding} onClick={() => void handleSeedDemo()}>
                    <Sparkles className="w-3.5 h-3.5" />
                    <span>{seeding ? wt("btn.seeding") : wt("btn.seedDemoDb")}</span>
                  </Button>
                  <Button size="sm" disabled={!running} onClick={() => void handleCompactSnapshot()}>
                    <Layers className="w-3.5 h-3.5" />
                    <span>{wt("maint.compactSnapshot")}</span>
                  </Button>
                </div>
              </div>

              {/* Connection URI & Driver Snippets */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
                <div className="flex items-center justify-between gap-2 flex-wrap">
                  <div className="flex items-center gap-2">
                    <Code2 className="w-4 h-4 text-muted" />
                    <span className="text-[13.5px] font-semibold text-ink">
                      {wt("quickstart.title")}
                    </span>
                  </div>
                  <SegmentedTabs
                    items={[
                      { id: "mongosh", label: "mongosh" },
                      { id: "go", label: "Go" },
                      { id: "python", label: "Python" },
                      { id: "node", label: "Node.js" },
                    ]}
                    value={snippetLang}
                    onChange={(v) => setSnippetLang(v as SnippetLang)}
                  />
                </div>

                <div className="flex items-center justify-between gap-2 px-3 py-2 rounded-[8px] bg-code border border-line font-mono text-[12px]">
                  <span className="truncate text-ink">{uri}</span>
                  <Button size="xs" onClick={() => onCopy(uri)}>
                    <Copy className="w-3 h-3" />
                    <span>{wt("quickstart.copyUri")}</span>
                  </Button>
                </div>

                <JsonCodeBlock
                  value={codeSnippets[snippetLang].code}
                  label={codeSnippets[snippetLang].label}
                  onCopy={onCopy}
                />
              </div>

              <KeyValueTable
                keyHeader={wt("runtime.property")}
                valueHeader={t("common.value")}
                rows={runtimeRows}
              />
            </div>
          </div>
        )}
      </WorkbenchShell>

      {/* Drawer 1: New Database / Collection */}
      <SlideDrawer
        open={newCollDrawerOpen}
        title={wt("drawer.newCollTitle")}
        subtitle={`${service.host}:${service.port}`}
        size="sm"
        onClose={() => setNewCollDrawerOpen(false)}
        footer={
          <>
            <Button onClick={() => setNewCollDrawerOpen(false)}>{t("common.cancel")}</Button>
            <Button
              type="submit"
              form="mongo-new-coll-form"
              variant="primary"
              disabled={creatingColl}
            >
              {creatingColl ? wt("btn.creating") : wt("btn.create")}
            </Button>
          </>
        }
      >
        <form
          id="mongo-new-coll-form"
          onSubmit={(e) => void handleCreateCollection(e)}
          className="flex flex-col gap-3.5"
        >
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("drawer.dbName")}</span>
            <input
              type="text"
              required
              placeholder="test"
              value={newDbName}
              onChange={(e) => setNewDbName(e.target.value)}
              className="field-input font-mono"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("drawer.collName")}</span>
            <input
              autoFocus
              type="text"
              required
              placeholder="users"
              value={newCollName}
              onChange={(e) => setNewCollName(e.target.value)}
              className="field-input font-mono"
            />
          </label>
        </form>
      </SlideDrawer>

      {/* Drawer 2: Document Inspector & JSON Editor */}
      <SlideDrawer
        open={docDrawerOpen}
        title={editingDocReadOnly ? wt("drawer.inspectResultTitle") : wt("drawer.editDocTitle")}
        subtitle={
          editingColl
            ? `${activeDb}.${editingColl} · ${formatDocId(editingDocId, noIdLabel)}`
            : formatDocId(editingDocId, noIdLabel)
        }
        size="lg"
        onClose={() => setDocDrawerOpen(false)}
        headerActions={
          <IconButton
            subtle
            title={wt("doc.copyJson")}
            aria-label={wt("doc.copyJson")}
            onClick={() => onCopy(docEditorText)}
          >
            <Copy className="w-3.5 h-3.5" />
          </IconButton>
        }
        footer={
          editingDocReadOnly ? (
            <Button onClick={() => setDocDrawerOpen(false)}>{t("common.close")}</Button>
          ) : (
            <>
              <Button variant="danger" onClick={() => void handleDeleteDoc()}>
                <Trash2 className="w-3.5 h-3.5" />
                <span>{t("common.delete")}</span>
              </Button>
              <div className="flex-1" />
              <Button onClick={() => setDocDrawerOpen(false)}>{t("common.cancel")}</Button>
              <Button type="submit" form="mongo-edit-doc-form" variant="primary" disabled={savingDoc}>
                {savingDoc ? t("common.saving") : wt("drawer.saveDoc")}
              </Button>
            </>
          )
        }
      >
        {editingDocReadOnly ? (
          <JsonCodeBlock value={docEditorText} label={wt("label.docJson")} onCopy={onCopy} />
        ) : (
          <form
            id="mongo-edit-doc-form"
            onSubmit={(e) => void handleSaveDoc(e)}
            className="flex flex-col gap-2.5 h-full"
          >
            <span className="text-[12px] text-muted">
              {wt("drawer.editDocHint1")}
              <code>_id</code>
              {wt("drawer.editDocHint2")}
              <code>$oid</code>
              {wt("drawer.editDocHint3")}
              <code>$date</code>
              {wt("drawer.editDocHint4")}
            </span>
            <textarea
              rows={20}
              spellCheck={false}
              value={docEditorText}
              onChange={(e) => setDocEditorText(e.target.value)}
              className="field-input font-mono text-[12.5px] leading-[1.6] flex-1 min-h-[340px]"
            />
          </form>
        )}
      </SlideDrawer>

      {/* Drawer 3: Insert Document */}
      <SlideDrawer
        open={insertDrawerOpen}
        title={wt("btn.insertDocument")}
        subtitle={selectedColl ? `${activeDb}.${selectedColl}` : activeDb}
        size="md"
        onClose={() => setInsertDrawerOpen(false)}
        footer={
          <>
            <Button onClick={() => setInsertDrawerOpen(false)}>{t("common.cancel")}</Button>
            <Button
              type="submit"
              form="mongo-insert-doc-form"
              variant="primary"
              disabled={insertingDoc}
            >
              {insertingDoc ? wt("btn.inserting") : wt("btn.insert")}
            </Button>
          </>
        }
      >
        <form
          id="mongo-insert-doc-form"
          onSubmit={(e) => void handleInsertDoc(e)}
          className="flex flex-col gap-2.5"
        >
          <span className="text-[12px] text-muted">
            {wt("drawer.insertHintPrefix")}
            <code>_id</code>
            {wt("drawer.insertHintSuffix")}
          </span>
          <textarea
            autoFocus
            rows={16}
            spellCheck={false}
            value={insertText}
            onChange={(e) => setInsertText(e.target.value)}
            className="field-input font-mono text-[12.5px] leading-[1.6]"
          />
        </form>
      </SlideDrawer>

      {/* Drawer 4: Collection Indexes */}
      <SlideDrawer
        open={indexesDrawerOpen}
        title={wt("drawer.indexesTitle")}
        subtitle={selectedColl ? `${activeDb}.${selectedColl}` : activeDb}
        size="md"
        onClose={() => setIndexesDrawerOpen(false)}
      >
        <div className="flex flex-col gap-4">
          <StructuredTable
            columns={[
              {
                key: "name",
                header: wt("col.name"),
                render: (row) => (
                  <div className="flex items-center gap-1.5">
                    <span className="text-ink font-medium">{row.name}</span>
                    {row.unique && (
                      <span className="text-[10px] uppercase px-1.5 py-0.5 rounded-[4px] bg-ok-soft text-ok font-semibold">
                        {wt("badge.unique")}
                      </span>
                    )}
                  </div>
                ),
              },
              {
                key: "key",
                header: wt("col.keySpec"),
                render: (row) => <span className="text-muted">{JSON.stringify(row.key)}</span>,
              },
              {
                key: "actions",
                header: "",
                width: "48px",
                align: "right",
                render: (row) =>
                  row.name !== "_id_" ? (
                    <IconButton
                      subtle
                      title={wt("idx.dropAria", { name: row.name })}
                      aria-label={wt("idx.dropAria", { name: row.name })}
                      onClick={() => void handleDropIndex(row.name)}
                    >
                      <Trash2 className="w-3.5 h-3.5 text-err" />
                    </IconButton>
                  ) : null,
              },
            ]}
            rows={indexes}
            rowKey={(r) => r.name}
            emptyText={wt("idx.empty")}
          />

          <form
            onSubmit={(e) => void handleCreateIndex(e)}
            className="border border-line rounded-[10px] p-3.5 bg-subtle flex flex-col gap-3"
          >
            <div className="text-[12.5px] font-semibold text-ink">{wt("idx.createTitle")}</div>
            <label className="flex flex-col gap-1">
              <span className="text-[11.5px] text-muted">{wt("idx.keySpecLabel")}</span>
              <input
                type="text"
                required
                value={newIdxKey}
                onChange={(e) => setNewIdxKey(e.target.value)}
                placeholder={wt("idx.keySpecPlaceholder")}
                className="field-input font-mono text-[12px]"
              />
            </label>
            <label className="flex flex-col gap-1">
              <span className="text-[11.5px] text-muted">{wt("idx.nameLabel")}</span>
              <input
                type="text"
                value={newIdxName}
                onChange={(e) => setNewIdxName(e.target.value)}
                placeholder={wt("idx.namePlaceholder")}
                className="field-input font-mono text-[12px]"
              />
            </label>
            <label className="inline-flex items-center gap-2 text-[12px] text-ink cursor-pointer">
              <input
                type="checkbox"
                checked={newIdxUnique}
                onChange={(e) => setNewIdxUnique(e.target.checked)}
              />
              <span>{wt("idx.uniqueLabel")}</span>
            </label>
            <div className="flex justify-end">
              <Button type="submit" size="sm" variant="primary" disabled={creatingIdx}>
                <Plus className="w-3.5 h-3.5" />
                <span>{creatingIdx ? wt("btn.creating") : wt("idx.createBtn")}</span>
              </Button>
            </div>
          </form>
        </div>
      </SlideDrawer>

      {/* Confirm Drop Collection Modal */}
      <Modal
        open={dropConfirmOpen}
        title={wt("modal.dropCollTitle")}
        onClose={() => !droppingColl && setDropConfirmOpen(false)}
      >
        <div className="px-[18px] py-4 flex flex-col gap-4">
          <p className="m-0 text-[13px] text-muted leading-relaxed">
            {wt("modal.dropCollPrefix")}
            <strong className="font-mono text-ink">
              {activeDb}.{selectedColl}
            </strong>
            {wt("modal.dropCollSuffix")}
          </p>
          <div className="flex items-center justify-end gap-2">
            <Button disabled={droppingColl} onClick={() => setDropConfirmOpen(false)}>
              {t("common.cancel")}
            </Button>
            <Button
              variant="danger"
              disabled={droppingColl}
              onClick={() => void handleDropCollection()}
            >
              <Trash2 className="w-3.5 h-3.5" />
              <span>{droppingColl ? wt("btn.dropping") : wt("modal.dropCollTitle")}</span>
            </Button>
          </div>
        </div>
      </Modal>
    </>
  );
}
