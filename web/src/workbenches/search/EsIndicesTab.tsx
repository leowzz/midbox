import { useMemo } from "react";
import { RefreshCw, Sparkles, Trash2 } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, IconButton } from "@/components/ui";
import { ResourceTable, type TableColumn } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { esMessages } from "@/i18n/workbenches/es";
import type { EsIndexSummary } from "./types";

interface EsIndicesTabProps {
  indices: EsIndexSummary[];
  indexFilter: string;
  onIndexFilterChange: (value: string) => void;
  totalDocs: number;
  selectedIndexName: string | null;
  onSeedDemo: () => void;
  onRefreshIndices: () => void;
  onSelectIndex: (indexName: string) => void;
  onQueryIndex: (indexName: string) => void;
  onRequestDeleteIndex: (indexName: string) => void;
}

export function EsIndicesTab({
  indices,
  indexFilter,
  onIndexFilterChange,
  totalDocs,
  selectedIndexName,
  onSeedDemo,
  onRefreshIndices,
  onSelectIndex,
  onQueryIndex,
  onRequestDeleteIndex,
}: EsIndicesTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(esMessages);

  const filteredIndices = useMemo(() => {
    const q = indexFilter.trim().toLowerCase();
    if (!q) return indices;
    return indices.filter(
      (idx) =>
        idx.name.toLowerCase().includes(q) ||
        (idx.aliases ?? []).some((a) => a.toLowerCase().includes(q)),
    );
  }, [indices, indexFilter]);

  const indexColumns = useMemo<TableColumn<EsIndexSummary>[]>(
    () => [
      {
        key: "name",
        header: wt("col.index"),
        render: (row) => (
          <div className="flex items-center gap-2 min-w-0">
            <span className="font-semibold text-ink truncate">{row.name}</span>
            {(row.aliases ?? []).map((a) => (
              <span
                key={a}
                className="text-[10px] font-mono px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted"
              >
                {wt("badge.alias", { name: a })}
              </span>
            ))}
          </div>
        ),
      },
      {
        key: "health",
        header: wt("col.health"),
        width: "96px",
        render: (row) => (
          <span className="inline-flex items-center gap-1.5 text-[11.5px] px-2 py-0.5 rounded-full bg-ok-soft text-ok capitalize">
            <span className="w-1.5 h-1.5 rounded-full bg-ok-dot" />
            {row.health}
          </span>
        ),
      },
      {
        key: "docs_count",
        header: wt("col.docs"),
        width: "110px",
        align: "right",
        render: (row) => row.docs_count.toLocaleString(),
      },
      {
        key: "size_bytes",
        header: wt("col.size"),
        width: "110px",
        align: "right",
        render: (row) => formatBytes(row.size_bytes),
      },
      {
        key: "fields_count",
        header: wt("col.fields"),
        width: "90px",
        align: "right",
        render: (row) => row.fields_count.toLocaleString(),
      },
      {
        key: "actions",
        header: "",
        width: "110px",
        align: "right",
        render: (row) => (
          <div
            className="inline-flex items-center gap-1"
            onClick={(e) => e.stopPropagation()}
          >
            <Button
              size="xs"
              variant="subtle"
              onClick={() => onQueryIndex(row.name)}
            >
              {wt("btn.query")}
            </Button>
            <IconButton
              subtle
              title={wt("idx.deleteAria", { name: row.name })}
              aria-label={wt("idx.deleteAria", { name: row.name })}
              onClick={() => onRequestDeleteIndex(row.name)}
            >
              <Trash2 className="w-3.5 h-3.5 text-err" />
            </IconButton>
          </div>
        ),
      },
    ],
    [onQueryIndex, onRequestDeleteIndex, wt],
  );

  return (
    <ResourceTable
      title={wt("tab.indices")}
      filter={indexFilter}
      filterPlaceholder={wt("idx.filterPlaceholder")}
      onFilterChange={onIndexFilterChange}
      summary={wt("idx.summary", {
        indices: filteredIndices.length,
        docs: totalDocs.toLocaleString(),
      })}
      actions={
        <>
          <Button size="xs" onClick={onSeedDemo}>
            <Sparkles className="w-3 h-3" />
            <span>{t("common.seedDemo")}</span>
          </Button>
          <IconButton
            subtle
            onClick={onRefreshIndices}
            title={wt("idx.refresh")}
            aria-label={wt("idx.refresh")}
          >
            <RefreshCw className="w-3.5 h-3.5" />
          </IconButton>
        </>
      }
      columns={indexColumns}
      rows={filteredIndices}
      rowKey={(r) => r.name}
      selectedKey={selectedIndexName}
      onRowClick={(row) => onSelectIndex(row.name)}
      emptyText={wt("idx.empty")}
    />
  );
}
