import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ArrowDown, ArrowUp, Code2, RefreshCw, Sparkles, Table2 } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, EmptyState, IconButton, SegmentedTabs } from "@/components/ui";
import { SplitBrowser, type BrowserItem } from "@/components/workbench";
import { useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";
import {
  PAGE_SIZE,
  type BrowserDetailMode,
  type SqlInspectFn,
  type SqlResultColumn,
  type SqlTableEntry,
  type SqlTableRowsResult,
  type SqlTableSchemaResult,
  type SqlTablesResult,
  type TableSortDir,
  type TableSortField,
} from "../types";
import { quoteIdent } from "../utils";
import { SqlRowDetailDrawer, SqlSchemaView } from "./SchemaAndModals";
import { TableDataFooter, TableDataPane } from "./TableDataPane";

interface BrowserTabProps {
  running: boolean;
  activeDb: string;
  selectedSchema: string;
  refreshSeq: number;
  seeding: boolean;
  inspect: SqlInspectFn;
  onSchemasChange: (schemas: string[]) => void;
  onRefreshDatabases: () => Promise<void>;
  onSeed: () => Promise<void>;
  onOpenInQuery: (sql: string, db: string) => void;
  onTableCountChange: (count: number) => void;
  onToast: (msg: string, isError?: boolean) => void;
  onCopy: (text: string) => void;
}

export function BrowserTab({
  running,
  activeDb,
  selectedSchema,
  refreshSeq,
  seeding,
  inspect,
  onSchemasChange,
  onRefreshDatabases,
  onSeed,
  onOpenInQuery,
  onTableCountChange,
  onToast,
  onCopy,
}: BrowserTabProps) {
  const wt = useScopedT(sqlMessages);

  const [tables, setTables] = useState<SqlTableEntry[]>([]);
  const [tablesVersion, setTablesVersion] = useState(0);
  const [tableFilter, setTableFilter] = useState("");
  const [tableSortField, setTableSortField] = useState<TableSortField>("name");
  const [tableSortDir, setTableSortDir] = useState<TableSortDir>("asc");
  const [selectedTableId, setSelectedTableId] = useState<string | null>(null);
  const [detailMode, setDetailMode] = useState<BrowserDetailMode>("data");

  const [whereInput, setWhereInput] = useState("");
  const [appliedWhere, setAppliedWhere] = useState("");
  const [orderBy, setOrderBy] = useState<string | null>(null);
  const [orderDir, setOrderDir] = useState<"asc" | "desc">("asc");
  const [page, setPage] = useState(0);
  const [columns, setColumns] = useState<SqlResultColumn[]>([]);
  const [rows, setRows] = useState<unknown[][]>([]);
  const [totalRows, setTotalRows] = useState(0);
  const [loadingRows, setLoadingRows] = useState(false);

  const [tableSchema, setTableSchema] = useState<SqlTableSchemaResult | null>(null);
  const [loadingSchema, setLoadingSchema] = useState(false);

  const [inspectedRow, setInspectedRow] = useState<unknown[] | null>(null);

  const tablesReqRef = useRef(0);
  const rowsReqRef = useRef(0);
  const schemaReqRef = useRef(0);

  const selectedTable = useMemo(
    () => tables.find((tbl) => `${tbl.schema}.${tbl.name}` === selectedTableId) ?? null,
    [tables, selectedTableId],
  );

  const loadTables = useCallback(
    async (dbOverride?: string, schemaOverride?: string) => {
      if (!running) return;
      const targetDb = dbOverride ?? activeDb;
      const targetSchema = schemaOverride !== undefined ? schemaOverride : selectedSchema;
      const reqId = ++tablesReqRef.current;
      try {
        const params: Record<string, unknown> = {};
        if (targetDb) params.database = targetDb;
        if (targetSchema) params.schema = targetSchema;
        const res = await inspect<SqlTablesResult>("tables", params);
        if (reqId !== tablesReqRef.current) return;
        const list = res.tables || [];
        onSchemasChange(res.schemas || []);
        setTables(list);
        onTableCountChange(list.length);
        setSelectedTableId((prev) => {
          if (prev && list.some((tbl) => `${tbl.schema}.${tbl.name}` === prev)) {
            return prev;
          }
          return list.length > 0 ? `${list[0].schema}.${list[0].name}` : null;
        });
        setTablesVersion((v) => v + 1);
      } catch (err) {
        if (reqId !== tablesReqRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [activeDb, inspect, onSchemasChange, onTableCountChange, onToast, running, selectedSchema],
  );

  const loadRows = useCallback(
    async (
      tbl: SqlTableEntry | null,
      opts?: {
        page?: number;
        where?: string;
        orderBy?: string | null;
        orderDir?: "asc" | "desc";
      },
    ) => {
      const reqId = ++rowsReqRef.current;
      if (!running || !tbl) {
        setColumns([]);
        setRows([]);
        setTotalRows(0);
        setLoadingRows(false);
        return;
      }
      const nextPage = opts?.page ?? page;
      const nextWhere = opts?.where !== undefined ? opts.where : appliedWhere;
      const nextOrderBy = opts?.orderBy !== undefined ? opts.orderBy : orderBy;
      const nextOrderDir = opts?.orderDir ?? orderDir;

      setLoadingRows(true);
      try {
        const params: Record<string, unknown> = {
          database: activeDb,
          schema: tbl.schema,
          table: tbl.name,
          limit: PAGE_SIZE,
          offset: nextPage * PAGE_SIZE,
        };
        if (nextOrderBy) {
          params.order_by = nextOrderBy;
          params.order_dir = nextOrderDir;
        }
        if (nextWhere.trim()) {
          params.filter = nextWhere.trim();
        }
        const res = await inspect<SqlTableRowsResult>("table.rows", params);
        if (reqId !== rowsReqRef.current) return;
        setColumns(res.columns || []);
        setRows(res.rows || []);
        setTotalRows(res.total ?? (res.rows ? res.rows.length : 0));
      } catch (err) {
        if (reqId !== rowsReqRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
      } finally {
        if (reqId === rowsReqRef.current) {
          setLoadingRows(false);
        }
      }
    },
    [activeDb, appliedWhere, inspect, onToast, orderBy, orderDir, page, running],
  );

  const loadSchema = useCallback(
    async (tbl: SqlTableEntry | null) => {
      const reqId = ++schemaReqRef.current;
      if (!running || !tbl) {
        setTableSchema(null);
        setLoadingSchema(false);
        return;
      }
      setLoadingSchema(true);
      try {
        const res = await inspect<SqlTableSchemaResult>("table.schema", {
          database: activeDb,
          schema: tbl.schema,
          table: tbl.name,
        });
        if (reqId !== schemaReqRef.current) return;
        setTableSchema(res);
      } catch (err) {
        if (reqId !== schemaReqRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
      } finally {
        if (reqId === schemaReqRef.current) {
          setLoadingSchema(false);
        }
      }
    },
    [activeDb, inspect, onToast, running],
  );

  useEffect(() => {
    if (running) {
      setSelectedTableId(null);
      void loadTables();
    } else {
      onSchemasChange([]);
      setTables([]);
      setSelectedTableId(null);
      setColumns([]);
      setRows([]);
      setTotalRows(0);
      setTableSchema(null);
    }
  }, [activeDb, selectedSchema, running, refreshSeq]); // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => {
    setPage(0);
    setWhereInput("");
    setAppliedWhere("");
    setOrderBy(null);
    setOrderDir("asc");
    setInspectedRow(null);
    if (running && selectedTable) {
      void loadRows(selectedTable, { page: 0, where: "", orderBy: null, orderDir: "asc" });
      void loadSchema(selectedTable);
    } else {
      setColumns([]);
      setRows([]);
      setTotalRows(0);
      setTableSchema(null);
    }
  }, [selectedTableId, activeDb, running, tablesVersion]); // eslint-disable-line react-hooks/exhaustive-deps

  const handleTableSortChange = (field: TableSortField) => {
    if (tableSortField === field) {
      setTableSortDir((prev) => (prev === "desc" ? "asc" : "desc"));
      return;
    }
    setTableSortField(field);
    setTableSortDir(field === "name" ? "asc" : "desc");
  };

  const sortedFilteredTables = useMemo(() => {
    const q = tableFilter.trim().toLowerCase();
    const list =
      !q || q === "*"
        ? [...tables]
        : tables.filter(
            (tbl) =>
              tbl.name.toLowerCase().includes(q) || tbl.schema.toLowerCase().includes(q),
          );

    const dir = tableSortDir === "asc" ? 1 : -1;
    const compareName = (a: SqlTableEntry, b: SqlTableEntry) => {
      const aKey = a.schema && a.schema !== "public" ? `${a.schema}.${a.name}` : a.name;
      const bKey = b.schema && b.schema !== "public" ? `${b.schema}.${b.name}` : b.name;
      return aKey.localeCompare(bKey);
    };

    list.sort((a, b) => {
      if (tableSortField === "rows") {
        const diff = (a.row_estimate ?? 0) - (b.row_estimate ?? 0);
        if (diff !== 0) return diff * dir;
        const sizeDiff = (b.size_bytes ?? 0) - (a.size_bytes ?? 0);
        if (sizeDiff !== 0) return sizeDiff;
        return compareName(a, b);
      }
      if (tableSortField === "size") {
        const diff = (a.size_bytes ?? 0) - (b.size_bytes ?? 0);
        if (diff !== 0) return diff * dir;
        const rowsDiff = (b.row_estimate ?? 0) - (a.row_estimate ?? 0);
        if (rowsDiff !== 0) return rowsDiff;
        return compareName(a, b);
      }
      return compareName(a, b) * dir;
    });
    return list;
  }, [tableFilter, tableSortDir, tableSortField, tables]);

  const browserItems: BrowserItem[] = useMemo(
    () =>
      sortedFilteredTables.map((tbl) => ({
        id: `${tbl.schema}.${tbl.name}`,
        label: tbl.schema && tbl.schema !== "public" ? `${tbl.schema}.${tbl.name}` : tbl.name,
        sublabel: wt("browser.rowsBadge", { count: (tbl.row_estimate ?? 0).toLocaleString() }),
        sublabelRight: formatBytes(tbl.size_bytes ?? 0),
        badge:
          tbl.type &&
          tbl.type.toUpperCase() !== "BASE TABLE" &&
          tbl.type.toUpperCase() !== "TABLE"
            ? tbl.type.slice(0, 6)
            : undefined,
      })),
    [sortedFilteredTables, wt],
  );

  const handleSort = (colName: string) => {
    if (!selectedTable) return;
    let nextCol: string | null = colName;
    let nextDir: "asc" | "desc" = "asc";
    if (orderBy === colName) {
      if (orderDir === "asc") {
        nextDir = "desc";
      } else {
        nextCol = null;
        nextDir = "asc";
      }
    }
    setOrderBy(nextCol);
    setOrderDir(nextDir);
    setPage(0);
    void loadRows(selectedTable, { page: 0, orderBy: nextCol, orderDir: nextDir });
  };

  return (
    <div className="flex flex-col flex-1 min-w-0 min-h-0">
      <SplitBrowser
        filter={tableFilter}
        filterPlaceholder={wt("browser.filterTables")}
        filterResetValue=""
        liveFilter
        onFilterChange={setTableFilter}
        onFilterSubmit={() => void loadTables()}
        countLabel={wt("browser.tableCount", { count: sortedFilteredTables.length, db: activeDb })}
        countExtra={
          <div
            role="group"
            aria-label={wt("browser.sortTablesAria")}
            className="inline-flex items-center rounded-[5px] bg-subtle border border-line p-[1px]"
          >
            {(
              [
                { id: "name", label: wt("browser.sortByName") },
                { id: "rows", label: wt("browser.sortByRows") },
                { id: "size", label: wt("browser.sortBySize") },
              ] as const
            ).map((opt) => {
              const active = tableSortField === opt.id;
              return (
                <button
                  key={opt.id}
                  type="button"
                  aria-pressed={active}
                  onClick={() => handleTableSortChange(opt.id)}
                  title={
                    active
                      ? tableSortDir === "desc"
                        ? wt("browser.sortDesc")
                        : wt("browser.sortAsc")
                      : wt("browser.sortNone")
                  }
                  className={`inline-flex items-center gap-0.5 px-1.5 py-0.5 rounded-[4px] text-[10.5px] font-sans transition-colors cursor-pointer border-0 ${
                    active
                      ? "bg-surface text-ink font-medium shadow-xs"
                      : "bg-transparent text-faint hover:text-ink"
                  }`}
                >
                  <span>{opt.label}</span>
                  {active &&
                    (tableSortDir === "desc" ? (
                      <ArrowDown className="w-2.5 h-2.5 shrink-0" />
                    ) : (
                      <ArrowUp className="w-2.5 h-2.5 shrink-0" />
                    ))}
                </button>
              );
            })}
          </div>
        }
        toolbarExtra={
          <IconButton
            subtle
            onClick={() => {
              void onRefreshDatabases();
              void loadTables();
              if (selectedTable) {
                void loadRows(selectedTable);
                void loadSchema(selectedTable);
              }
            }}
            title={wt("browser.refreshTables")}
            aria-label={wt("browser.refreshTables")}
          >
            <RefreshCw className="w-3.5 h-3.5" />
          </IconButton>
        }
        items={browserItems}
        selectedId={selectedTableId}
        emptyText={wt("browser.emptyTables", { db: activeDb })}
        onSelect={setSelectedTableId}
        detailHeader={
          <>
            <div className="flex items-center gap-2 min-w-0">
              <strong className="font-mono text-[13px] font-semibold truncate text-ink">
                {selectedTable
                  ? `${selectedTable.schema}.${selectedTable.name}`
                  : wt("browser.titleFallback")}
              </strong>
              {selectedTable && (
                <>
                  <span className="text-[11px] font-mono px-1.5 py-0.5 rounded-[5px] bg-surface border border-line text-muted tnum shrink-0">
                    {wt("browser.rowsBadge", {
                      count: (selectedTable.row_estimate ?? 0).toLocaleString(),
                    })}
                  </span>
                  <span className="text-[11px] font-mono px-1.5 py-0.5 rounded-[5px] bg-surface border border-line text-muted tnum shrink-0">
                    {formatBytes(selectedTable.size_bytes ?? 0)}
                  </span>
                </>
              )}
            </div>
            {selectedTable && (
              <div className="flex items-center gap-1.5 shrink-0 flex-wrap">
                <SegmentedTabs
                  items={[
                    { id: "data", label: wt("browser.viewData") },
                    {
                      id: "schema",
                      label: wt("browser.viewSchema"),
                      badge: tableSchema?.columns?.length,
                    },
                  ]}
                  value={detailMode}
                  onChange={(id) => setDetailMode(id as BrowserDetailMode)}
                />
                <Button
                  size="sm"
                  onClick={() =>
                    onOpenInQuery(
                      `SELECT *\nFROM ${quoteIdent(selectedTable.schema)}.${quoteIdent(selectedTable.name)}\nLIMIT 50;`,
                      activeDb,
                    )
                  }
                >
                  <Code2 className="w-3.5 h-3.5" />
                  <span>{wt("browser.openInQuery")}</span>
                </Button>
              </div>
            )}
          </>
        }
        detailBody={
          !selectedTable ? (
            <EmptyState
              icon={<Table2 className="w-4 h-4" />}
              title={
                tables.length === 0
                  ? wt("browser.emptyDbTitle", { db: activeDb })
                  : wt("browser.selectTableTitle")
              }
              description={
                tables.length === 0
                  ? wt("browser.emptyDbDesc")
                  : wt("browser.selectTableDesc")
              }
              action={
                tables.length === 0 ? (
                  <>
                    <Button variant="primary" disabled={seeding} onClick={() => void onSeed()}>
                      <Sparkles className="w-3.5 h-3.5" />
                      <span>{seeding ? wt("top.seeding") : wt("top.seed")}</span>
                    </Button>
                    <Button
                      onClick={() =>
                        onOpenInQuery(
                          "CREATE TABLE notes (\n  id SERIAL PRIMARY KEY,\n  title TEXT NOT NULL,\n  created_at TIMESTAMPTZ DEFAULT now()\n);",
                          activeDb,
                        )
                      }
                    >
                      <Code2 className="w-3.5 h-3.5" />
                      <span>{wt("tab.query")}</span>
                    </Button>
                  </>
                ) : undefined
              }
            />
          ) : detailMode === "schema" ? (
            <SqlSchemaView schema={tableSchema} loading={loadingSchema} />
          ) : (
            <TableDataPane
              whereInput={whereInput}
              appliedWhere={appliedWhere}
              onWhereInputChange={setWhereInput}
              onApplyWhere={() => {
                setAppliedWhere(whereInput);
                setPage(0);
                void loadRows(selectedTable, { page: 0, where: whereInput });
              }}
              onClearWhere={() => {
                setWhereInput("");
                setAppliedWhere("");
                setPage(0);
                void loadRows(selectedTable, { page: 0, where: "" });
              }}
              columns={columns}
              rows={rows}
              loadingRows={loadingRows}
              orderBy={orderBy}
              orderDir={orderDir}
              onSort={handleSort}
              onRefreshRows={() => void loadRows(selectedTable)}
              onInspectRow={setInspectedRow}
            />
          )
        }
        detailFooter={
          selectedTable && detailMode === "data" ? (
            <TableDataFooter
              page={page}
              totalRows={totalRows}
              rowCount={rows.length}
              loadingRows={loadingRows}
              onPageChange={(next) => {
                setPage(next);
                void loadRows(selectedTable, { page: next });
              }}
            />
          ) : undefined
        }
      />

      <SqlRowDetailDrawer
        open={inspectedRow !== null}
        subtitle={
          selectedTable ? `${activeDb}.${selectedTable.schema}.${selectedTable.name}` : activeDb
        }
        columns={columns}
        row={inspectedRow}
        onClose={() => setInspectedRow(null)}
        onCopy={onCopy}
      />
    </div>
  );
}
