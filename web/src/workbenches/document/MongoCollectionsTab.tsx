import { useCallback, useMemo } from "react";
import {
  ChevronLeft,
  ChevronRight,
  Copy,
  Database,
  FileJson,
  KeyRound,
  Plus,
  RefreshCw,
  Sparkles,
  Trash2,
} from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, EmptyState, IconButton, SegmentedTabs } from "@/components/ui";
import { SplitBrowser, StructuredTable, type BrowserItem } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mongoMessages } from "@/i18n/workbenches/mongo";
import {
  PAGE_SIZE,
  type BrowserView,
  type MongoCollectionEntry,
  type MongoDoc,
} from "./types";
import { buildDynamicColumns, formatCellValue, formatDocId } from "./utils";

export interface MongoCollectionsTabProps {
  activeDb: string;
  collections: MongoCollectionEntry[];
  collFilter: string;
  onCollFilterChange: (value: string) => void;
  selectedColl: string | null;
  onSelectColl: (id: string) => void;
  onRefreshCollections: () => void;
  browserView: BrowserView;
  onBrowserViewChange: (view: BrowserView) => void;
  docFilterText: string;
  onDocFilterTextChange: (value: string) => void;
  docSortText: string;
  onDocSortTextChange: (value: string) => void;
  docPage: number;
  onDocPageChange: (page: number) => void;
  docTotal: number;
  docElapsedUs: number | null;
  documents: MongoDoc[];
  loadingDocs: boolean;
  seeding: boolean;
  onLoadDocuments: (
    coll?: string | null,
    pageOverride?: number,
    filterOverride?: string,
    sortOverride?: string,
  ) => Promise<void>;
  onOpenIndexes: () => void;
  onOpenInsert: () => void;
  onOpenDropConfirm: () => void;
  onOpenNewColl: () => void;
  onSeedDemo: () => void;
  onInspectDoc: (doc: MongoDoc, collName: string | null, readOnly?: boolean) => void;
  onDeleteDoc: (idOverride?: unknown, collOverride?: string | null) => Promise<void>;
  onCopy: (text: string) => void;
}

export function MongoCollectionsTab({
  activeDb,
  collections,
  collFilter,
  onCollFilterChange,
  selectedColl,
  onSelectColl,
  onRefreshCollections,
  browserView,
  onBrowserViewChange,
  docFilterText,
  onDocFilterTextChange,
  docSortText,
  onDocSortTextChange,
  docPage,
  onDocPageChange,
  docTotal,
  docElapsedUs,
  documents,
  loadingDocs,
  seeding,
  onLoadDocuments,
  onOpenIndexes,
  onOpenInsert,
  onOpenDropConfirm,
  onOpenNewColl,
  onSeedDemo,
  onInspectDoc,
  onDeleteDoc,
  onCopy,
}: MongoCollectionsTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(mongoMessages);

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

  const totalPages = Math.max(1, Math.ceil(docTotal / PAGE_SIZE));

  return (
    <SplitBrowser
      filter={collFilter}
      filterPlaceholder={wt("coll.filterPlaceholder")}
      filterResetValue=""
      onFilterChange={onCollFilterChange}
      onFilterSubmit={onRefreshCollections}
      countLabel={wt("coll.countLabel", { count: collections.length, db: activeDb })}
      toolbarExtra={
        <IconButton
          subtle
          onClick={onRefreshCollections}
          title={wt("coll.refresh")}
          aria-label={wt("coll.refresh")}
        >
          <RefreshCw className="w-3.5 h-3.5" />
        </IconButton>
      }
      items={browserItems}
      selectedId={selectedColl}
      emptyText={wt("coll.emptyList", { db: activeDb })}
      onSelect={onSelectColl}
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
              <Button size="sm" onClick={onOpenIndexes}>
                <KeyRound className="w-3 h-3" />
                <span>{wt("btn.indexes")}</span>
              </Button>
              <Button size="sm" variant="primary" onClick={onOpenInsert}>
                <Plus className="w-3 h-3" />
                <span>{wt("btn.insert")}</span>
              </Button>
              <Button size="sm" variant="danger" onClick={onOpenDropConfirm}>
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
                  <Button disabled={seeding} onClick={onSeedDemo}>
                    <Sparkles className="w-3.5 h-3.5" />
                    <span>{seeding ? wt("btn.seeding") : wt("btn.seedDemoDb")}</span>
                  </Button>
                  <Button variant="primary" onClick={onOpenNewColl}>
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
                onDocPageChange(0);
                void onLoadDocuments(selectedColl, 0);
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
                  onChange={(e) => onDocFilterTextChange(e.target.value)}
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
                  onChange={(e) => onDocSortTextChange(e.target.value)}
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
                onChange={(v) => onBrowserViewChange(v as BrowserView)}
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
                          onDocFilterTextChange("{}");
                          onDocPageChange(0);
                          void onLoadDocuments(selectedColl, 0, "{}");
                        }}
                      >
                        {t("common.clearFilter")}
                      </Button>
                    )}
                    <Button variant="primary" onClick={onOpenInsert}>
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
                onRowClick={(row) => onInspectDoc(row, selectedColl, false)}
              />
            ) : (
              <div className="flex flex-col gap-2">
                {documents.map((doc, idx) => {
                  const idLabel = formatDocId(doc._id, noIdLabel);
                  const entries = Object.entries(doc).filter(([k]) => k !== "_id");
                  return (
                    <div
                      key={`${idLabel}-${idx}`}
                      onClick={() => onInspectDoc(doc, selectedColl, false)}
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
                            onClick={() => void onDeleteDoc(doc._id, selectedColl)}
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
                  onDocPageChange(next);
                  void onLoadDocuments(selectedColl, next);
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
                  onDocPageChange(next);
                  void onLoadDocuments(selectedColl, next);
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
  );
}
