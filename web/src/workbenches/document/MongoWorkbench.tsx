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

function formatDocId(id: unknown): string {
  if (id === null || id === undefined) return "(no _id)";
  if (typeof id === "string" || typeof id === "number" || typeof id === "boolean") {
    return String(id);
  }
  if (typeof id === "object" && id !== null && "$oid" in id) {
    return `ObjectId("${String((id as { $oid: unknown }).$oid)}")`;
  }
  return JSON.stringify(id);
}

function formatCellValue(v: unknown): string {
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
      return `[${v.length} items]`;
    }
    const str = JSON.stringify(v);
    return str.length > 56 ? `${str.slice(0, 56)}…` : str;
  }
  return String(v);
}

function buildDynamicColumns(docs: MongoDoc[]): TableColumn<MongoDoc>[] {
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
        {k === "_id" ? formatDocId(row[k]) : formatCellValue(row[k])}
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
      onToast(`Demo database seeded in "${activeDb}"`);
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
      onToast(`Snapshot compacted (${formatBytes(res.size_bytes || 0)})`);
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
      onToast(`Created ${dbTarget}.${collTarget}`);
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
      onToast(`Dropped ${activeDb}.${selectedColl}`);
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
      onToast("Document updated");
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
      onToast("Document deleted");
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
      onToast(`Inserted document into ${selectedColl}`);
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
      onToast("Index created");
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
      onToast(`Dropped index ${name}`);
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
      onToast("Select or create a collection first", true);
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
          `${res.returned} of ${res.total} docs · ${(res.elapsed_us / 1000).toFixed(2)} ms`,
        );
      } else {
        setLastQueryHasProjection(true);
        const parsed = JSON.parse(queryText.trim() || "[]");
        if (!Array.isArray(parsed)) {
          throw new Error("Aggregation pipeline must be a JSON array of stage objects");
        }
        const res = await inspect<MongoAggregateResult>("aggregate", {
          collection: coll,
          pipeline: queryText,
        });
        setQueryDocs(res.documents || []);
        setQueryRaw(res);
        setQueryMeta(`${res.count} docs · ${(res.elapsed_us / 1000).toFixed(2)} ms`);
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
          throw new Error(
            'Command must be a JSON object, e.g. {"ping": 1} or {"listCollections": 1}.',
          );
        }
      } catch (parseErr) {
        if (/^(db\.|show\s+|use\s+)/i.test(raw)) {
          throw new Error(
            'This console accepts MongoDB runCommand JSON (not mongosh JS). Try {"listCollections": 1}, {"find": "users", "filter": {}}, or {"ping": 1}.',
          );
        }
        throw new Error(
          `Invalid JSON command (${parseErr instanceof Error ? parseErr.message : String(parseErr)}). Expected e.g. {"ping": 1}.`,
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
        sublabel: `${c.index_count} ${c.index_count === 1 ? "index" : "indexes"} · ${formatBytes(c.storage_bytes)}`,
        badge: c.count.toLocaleString(),
      })),
    [filteredCollections],
  );

  const activeCollInfo = useMemo(
    () => collections.find((c) => c.name === selectedColl) ?? null,
    [collections, selectedColl],
  );

  const browserColumns = useMemo(() => buildDynamicColumns(documents), [documents]);
  const queryColumns = useMemo(() => buildDynamicColumns(queryDocs), [queryDocs]);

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
        Run
      </Button>
    </form>
  );

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          { id: "collections", label: "Collections", badge: running ? collections.length : undefined },
          { id: "query", label: "Query & Pipeline" },
          { id: "quickstart", label: "Quick Start / Runtime" },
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
              aria-label="MongoDB Database"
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
              <span>New</span>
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
            <span>Insert Doc</span>
          </Button>
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
        dock={{
          title: `MongoDB Command · ${activeDb}`,
          summary: lastCmdEntry
            ? `${lastCmdEntry.cmd} (${lastCmdEntry.elapsedUs} µs)`
            : 'Run JSON commands e.g. {"ping": 1}',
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
                    Execute any MongoDB database command JSON against <code>{activeDb}</code> (ArrowUp/ArrowDown for history).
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
            filterPlaceholder="Filter collections..."
            filterResetValue=""
            onFilterChange={setCollFilter}
            onFilterSubmit={() => void loadCollections()}
            countLabel={`${collections.length} collections · ${activeDb}`}
            toolbarExtra={
              <IconButton
                subtle
                onClick={() => void loadCollections()}
                title="Refresh collections"
                aria-label="Refresh collections"
              >
                <RefreshCw className="w-3.5 h-3.5" />
              </IconButton>
            }
            items={browserItems}
            selectedId={selectedColl}
            emptyText={`No collections in "${activeDb}". Seed demo data or click + New.`}
            onSelect={(id) => {
              setSelectedColl(id);
              setQueryColl(id);
            }}
            detailHeader={
              <>
                <div className="flex items-center gap-2 min-w-0">
                  <strong className="font-mono text-[13px] font-semibold truncate text-ink">
                    {selectedColl ? `${activeDb}.${selectedColl}` : "Document Browser"}
                  </strong>
                  {activeCollInfo && (
                    <>
                      <span className="text-[11px] font-mono px-1.5 py-0.5 rounded-[5px] bg-surface border border-line text-muted tnum shrink-0">
                        {activeCollInfo.count.toLocaleString()} docs
                      </span>
                      <span className="text-[11px] font-mono px-1.5 py-0.5 rounded-[5px] bg-surface border border-line text-muted tnum shrink-0">
                        {activeCollInfo.index_count} idx
                      </span>
                    </>
                  )}
                </div>
                {selectedColl && (
                  <div className="flex items-center gap-1.5 shrink-0 flex-wrap">
                    <Button size="sm" onClick={() => void openIndexesDrawer()}>
                      <KeyRound className="w-3 h-3" />
                      <span>Indexes</span>
                    </Button>
                    <Button size="sm" variant="primary" onClick={() => setInsertDrawerOpen(true)}>
                      <Plus className="w-3 h-3" />
                      <span>Insert</span>
                    </Button>
                    <Button size="sm" variant="danger" onClick={() => setDropConfirmOpen(true)}>
                      <Trash2 className="w-3 h-3" />
                      <span>Drop</span>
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
                      ? `Database "${activeDb}" is empty`
                      : "Select a collection"
                  }
                  description={
                    collections.length === 0
                      ? "Seed a sample users/orders/products dataset with indexes, or create a new collection."
                      : "Choose a collection from the explorer on the left to inspect and edit BSON documents."
                  }
                  action={
                    collections.length === 0 ? (
                      <>
                        <Button disabled={seeding} onClick={() => void handleSeedDemo()}>
                          <Sparkles className="w-3.5 h-3.5" />
                          <span>{seeding ? "Seeding..." : "Seed Demo Database"}</span>
                        </Button>
                        <Button
                          variant="primary"
                          onClick={() => {
                            setNewDbName(activeDb);
                            setNewCollDrawerOpen(true);
                          }}
                        >
                          <Plus className="w-3.5 h-3.5" />
                          <span>New Collection</span>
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
                      <span className="text-[11px] font-mono text-faint shrink-0">filter</span>
                      <input
                        type="text"
                        value={docFilterText}
                        onChange={(e) => setDocFilterText(e.target.value)}
                        placeholder='{"plan": "pro"}'
                        className="field-input font-mono flex-1 min-w-0 h-7 !py-0 text-[12px]"
                      />
                    </div>
                    <div className="w-[170px] flex items-center gap-1.5">
                      <span className="text-[11px] font-mono text-faint shrink-0">sort</span>
                      <input
                        type="text"
                        value={docSortText}
                        onChange={(e) => setDocSortText(e.target.value)}
                        placeholder='{"_id": 1}'
                        className="field-input font-mono flex-1 min-w-0 h-7 !py-0 text-[12px]"
                      />
                    </div>
                    <Button type="submit" size="sm" variant="primary" disabled={loadingDocs}>
                      Find
                    </Button>
                    <SegmentedTabs
                      items={[
                        { id: "cards", label: "Cards" },
                        { id: "table", label: "Table" },
                      ]}
                      value={browserView}
                      onChange={(v) => setBrowserView(v as BrowserView)}
                    />
                  </form>

                  {/* Documents List */}
                  {documents.length === 0 ? (
                    <EmptyState
                      icon={<FileJson className="w-4 h-4" />}
                      title="No matching documents"
                      description="Insert a document or adjust your JSON filter."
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
                              Clear Filter
                            </Button>
                          )}
                          <Button variant="primary" onClick={() => setInsertDrawerOpen(true)}>
                            <Plus className="w-3.5 h-3.5" />
                            <span>Insert Document</span>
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
                        const idLabel = formatDocId(doc._id);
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
                                  {entries.length} fields
                                </span>
                                <IconButton
                                  subtle
                                  title="Copy JSON"
                                  aria-label="Copy document JSON"
                                  onClick={() => onCopy(JSON.stringify(doc, null, 2))}
                                >
                                  <Copy className="w-3 h-3" />
                                </IconButton>
                                <IconButton
                                  subtle
                                  title="Delete document"
                                  aria-label="Delete document"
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
                                  <span className="text-ink truncate">{formatCellValue(v)}</span>
                                </div>
                              ))}
                              {entries.length > 8 && (
                                <div className="text-faint text-[11px]">
                                  +{entries.length - 8} more fields…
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
                      ? "0 documents"
                      : `${docPage * PAGE_SIZE + 1}–${Math.min((docPage + 1) * PAGE_SIZE, docTotal)} of ${docTotal.toLocaleString()}`}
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
                      <span>Prev</span>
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
                      <span>Next</span>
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
            title={queryMode === "find" ? "Find Query (JSON)" : "Aggregation Pipeline (JSON Array)"}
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
                    { id: "find", label: "Find" },
                    { id: "aggregate", label: "Aggregate" },
                  ]}
                  value={queryMode}
                  onChange={(m) => handleSwitchQueryMode(m as QueryMode)}
                />
                <select
                  aria-label="Target collection"
                  value={queryColl}
                  onChange={(e) => setQueryColl(e.target.value)}
                  className="field-input font-mono h-6 !py-0 !px-2 text-[11.5px]"
                >
                  {collections.length === 0 ? (
                    <option value="">No collections</option>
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
                    All Docs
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
                    Filter + Project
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
                    Group & Sum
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
                    $lookup Join
                  </Button>
                </div>
              </div>
            }
            resultMeta={queryMeta || undefined}
            resultTabs={[
              { id: "table", label: "Table", badge: queryDocs.length || undefined },
              { id: "json", label: "JSON" },
              { id: "raw", label: "Raw" },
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
                  <span>Copy</span>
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
                  title="Run a Find query or Aggregation pipeline"
                  description="Pick a preset chip above or press ⌘↵ to execute against the selected collection."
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
                  emptyText="Query returned 0 documents."
                />
              ) : resultView === "json" ? (
                <JsonCodeBlock value={queryDocs} label="DOCUMENTS JSON" onCopy={onCopy} />
              ) : (
                <JsonCodeBlock value={queryRaw} label="RAW RESPONSE" onCopy={onCopy} />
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
                  <div className="text-[11.5px] text-muted">Documents</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {service.metrics.item_count.toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Collections</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {Number(service.metrics.extra?.collections ?? collections.length).toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Throughput</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {Math.round(service.metrics.ops_per_sec).toLocaleString()}{" "}
                    <span className="text-[11.5px] font-normal text-muted">ops/s</span>
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">WAL + Snapshot</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {formatBytes(service.metrics.storage_bytes)}
                  </div>
                </div>
              </div>

              {/* Demo Seed & Snapshot Compaction */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
                <div>
                  <div className="text-[13.5px] font-semibold text-ink">Quick Actions</div>
                  <div className="text-[12px] text-muted mt-0.5">
                    Populate <code>users</code>, <code>products</code>, and <code>orders</code> with
                    unique &amp; compound indexes in <code>{activeDb}</code>, or compact the binary WAL.
                  </div>
                </div>
                <div className="flex items-center gap-2">
                  <Button size="sm" variant="primary" disabled={!running || seeding} onClick={() => void handleSeedDemo()}>
                    <Sparkles className="w-3.5 h-3.5" />
                    <span>{seeding ? "Seeding..." : "Seed Demo Database"}</span>
                  </Button>
                  <Button size="sm" disabled={!running} onClick={() => void handleCompactSnapshot()}>
                    <Layers className="w-3.5 h-3.5" />
                    <span>Compact Snapshot</span>
                  </Button>
                </div>
              </div>

              {/* Connection URI & Driver Snippets */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
                <div className="flex items-center justify-between gap-2 flex-wrap">
                  <div className="flex items-center gap-2">
                    <Code2 className="w-4 h-4 text-muted" />
                    <span className="text-[13.5px] font-semibold text-ink">
                      Connect with Standard MongoDB Drivers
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
                    <span>Copy URI</span>
                  </Button>
                </div>

                <JsonCodeBlock
                  value={codeSnippets[snippetLang].code}
                  label={codeSnippets[snippetLang].label}
                  onCopy={onCopy}
                />
              </div>

              <KeyValueTable
                keyHeader="Runtime Property"
                valueHeader="Value"
                rows={runtimeRows}
              />
            </div>
          </div>
        )}
      </WorkbenchShell>

      {/* Drawer 1: New Database / Collection */}
      <SlideDrawer
        open={newCollDrawerOpen}
        title="New Database / Collection"
        subtitle={`${service.host}:${service.port}`}
        size="sm"
        onClose={() => setNewCollDrawerOpen(false)}
        footer={
          <>
            <Button onClick={() => setNewCollDrawerOpen(false)}>Cancel</Button>
            <Button
              type="submit"
              form="mongo-new-coll-form"
              variant="primary"
              disabled={creatingColl}
            >
              {creatingColl ? "Creating..." : "Create"}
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
            <span className="text-[12px] font-medium text-muted">Database Name</span>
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
            <span className="text-[12px] font-medium text-muted">Collection Name</span>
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
        title={editingDocReadOnly ? "Inspect Result Document" : "Inspect & Edit Document"}
        subtitle={
          editingColl
            ? `${activeDb}.${editingColl} · ${formatDocId(editingDocId)}`
            : formatDocId(editingDocId)
        }
        size="lg"
        onClose={() => setDocDrawerOpen(false)}
        headerActions={
          <IconButton
            subtle
            title="Copy JSON"
            aria-label="Copy JSON"
            onClick={() => onCopy(docEditorText)}
          >
            <Copy className="w-3.5 h-3.5" />
          </IconButton>
        }
        footer={
          editingDocReadOnly ? (
            <Button onClick={() => setDocDrawerOpen(false)}>Close</Button>
          ) : (
            <>
              <Button variant="danger" onClick={() => void handleDeleteDoc()}>
                <Trash2 className="w-3.5 h-3.5" />
                <span>Delete</span>
              </Button>
              <div className="flex-1" />
              <Button onClick={() => setDocDrawerOpen(false)}>Cancel</Button>
              <Button type="submit" form="mongo-edit-doc-form" variant="primary" disabled={savingDoc}>
                {savingDoc ? "Saving..." : "Save Document"}
              </Button>
            </>
          )
        }
      >
        {editingDocReadOnly ? (
          <JsonCodeBlock value={docEditorText} label="DOCUMENT JSON" onCopy={onCopy} />
        ) : (
          <form
            id="mongo-edit-doc-form"
            onSubmit={(e) => void handleSaveDoc(e)}
            className="flex flex-col gap-2.5 h-full"
          >
            <span className="text-[12px] text-muted">
              Edit Extended JSON below (<code>_id</code> is immutable; supports <code>$oid</code> &amp;{" "}
              <code>$date</code>).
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
        title="Insert Document"
        subtitle={selectedColl ? `${activeDb}.${selectedColl}` : activeDb}
        size="md"
        onClose={() => setInsertDrawerOpen(false)}
        footer={
          <>
            <Button onClick={() => setInsertDrawerOpen(false)}>Cancel</Button>
            <Button
              type="submit"
              form="mongo-insert-doc-form"
              variant="primary"
              disabled={insertingDoc}
            >
              {insertingDoc ? "Inserting..." : "Insert"}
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
            Omit <code>_id</code> to auto-generate a 12-byte ObjectID.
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
        title="Collection Indexes"
        subtitle={selectedColl ? `${activeDb}.${selectedColl}` : activeDb}
        size="md"
        onClose={() => setIndexesDrawerOpen(false)}
      >
        <div className="flex flex-col gap-4">
          <StructuredTable
            columns={[
              {
                key: "name",
                header: "Name",
                render: (row) => (
                  <div className="flex items-center gap-1.5">
                    <span className="text-ink font-medium">{row.name}</span>
                    {row.unique && (
                      <span className="text-[10px] uppercase px-1.5 py-0.5 rounded-[4px] bg-ok-soft text-ok font-semibold">
                        unique
                      </span>
                    )}
                  </div>
                ),
              },
              {
                key: "key",
                header: "Key Spec",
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
                      title={`Drop ${row.name}`}
                      aria-label={`Drop ${row.name}`}
                      onClick={() => void handleDropIndex(row.name)}
                    >
                      <Trash2 className="w-3.5 h-3.5 text-err" />
                    </IconButton>
                  ) : null,
              },
            ]}
            rows={indexes}
            rowKey={(r) => r.name}
            emptyText="No indexes."
          />

          <form
            onSubmit={(e) => void handleCreateIndex(e)}
            className="border border-line rounded-[10px] p-3.5 bg-subtle flex flex-col gap-3"
          >
            <div className="text-[12.5px] font-semibold text-ink">Create Secondary Index</div>
            <label className="flex flex-col gap-1">
              <span className="text-[11.5px] text-muted">Key Specification (JSON)</span>
              <input
                type="text"
                required
                value={newIdxKey}
                onChange={(e) => setNewIdxKey(e.target.value)}
                placeholder='{"email": 1} or {"org": 1, "status": 1}'
                className="field-input font-mono text-[12px]"
              />
            </label>
            <label className="flex flex-col gap-1">
              <span className="text-[11.5px] text-muted">Index Name (optional)</span>
              <input
                type="text"
                value={newIdxName}
                onChange={(e) => setNewIdxName(e.target.value)}
                placeholder="auto-generated from key"
                className="field-input font-mono text-[12px]"
              />
            </label>
            <label className="inline-flex items-center gap-2 text-[12px] text-ink cursor-pointer">
              <input
                type="checkbox"
                checked={newIdxUnique}
                onChange={(e) => setNewIdxUnique(e.target.checked)}
              />
              <span>Enforce unique constraint (E11000 on duplicate)</span>
            </label>
            <div className="flex justify-end">
              <Button type="submit" size="sm" variant="primary" disabled={creatingIdx}>
                <Plus className="w-3.5 h-3.5" />
                <span>{creatingIdx ? "Creating..." : "Create Index"}</span>
              </Button>
            </div>
          </form>
        </div>
      </SlideDrawer>

      {/* Confirm Drop Collection Modal */}
      <Modal
        open={dropConfirmOpen}
        title="Drop Collection"
        onClose={() => !droppingColl && setDropConfirmOpen(false)}
      >
        <div className="px-[18px] py-4 flex flex-col gap-4">
          <p className="m-0 text-[13px] text-muted leading-relaxed">
            Permanently drop{" "}
            <strong className="font-mono text-ink">
              {activeDb}.{selectedColl}
            </strong>
            ? All documents and secondary indexes in this collection will be deleted.
          </p>
          <div className="flex items-center justify-end gap-2">
            <Button disabled={droppingColl} onClick={() => setDropConfirmOpen(false)}>
              Cancel
            </Button>
            <Button
              variant="danger"
              disabled={droppingColl}
              onClick={() => void handleDropCollection()}
            >
              <Trash2 className="w-3.5 h-3.5" />
              <span>{droppingColl ? "Dropping..." : "Drop Collection"}</span>
            </Button>
          </div>
        </div>
      </Modal>
    </>
  );
}
