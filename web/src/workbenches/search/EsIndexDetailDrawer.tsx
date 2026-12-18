import { FilePlus2, Trash2 } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, EmptyState, SegmentedTabs, SlideDrawer } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { esMessages } from "@/i18n/workbenches/es";
import type { DrawerDetailTab, EsIndexDetail } from "./types";

interface EsIndexDetailDrawerProps {
  open: boolean;
  loading: boolean;
  indexDetail: EsIndexDetail | null;
  detailTab: DrawerDetailTab;
  onDetailTabChange: (tab: DrawerDetailTab) => void;
  onClose: () => void;
  onRequestDeleteIndex: (indexName: string) => void;
  onOpenIndexDoc: (indexName: string) => void;
  onDeleteSampleDoc: (indexName: string, docId: string) => void;
  onCopy: (text: string) => void;
}

export function EsIndexDetailDrawer({
  open,
  loading,
  indexDetail,
  detailTab,
  onDetailTabChange,
  onClose,
  onRequestDeleteIndex,
  onOpenIndexDoc,
  onDeleteSampleDoc,
  onCopy,
}: EsIndexDetailDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(esMessages);

  return (
    <SlideDrawer
      open={open}
      size="lg"
      title={indexDetail?.name ?? wt("drawer.detailTitle")}
      subtitle={
        indexDetail
          ? wt("drawer.detailSubtitle", {
              docs: indexDetail.docs_count.toLocaleString(),
              size: formatBytes(indexDetail.size_bytes),
              uuid: indexDetail.uuid,
            })
          : undefined
      }
      onClose={onClose}
      headerActions={
        indexDetail && (
          <Button
            size="xs"
            variant="danger"
            onClick={() => onRequestDeleteIndex(indexDetail.name)}
          >
            <Trash2 className="w-3 h-3" />
            <span>{wt("btn.deleteIndex")}</span>
          </Button>
        )
      }
    >
      {loading || !indexDetail ? (
        <div className="text-[12.5px] text-muted font-mono py-8 text-center">
          {wt("drawer.loadingDetail")}
        </div>
      ) : (
        <div className="flex flex-col gap-4">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <SegmentedTabs
              items={[
                { id: "docs", label: wt("drawer.tabDocs"), badge: indexDetail.sample_docs.length },
                {
                  id: "mapping",
                  label: wt("drawer.tabMapping"),
                  badge: Object.keys(indexDetail.fields ?? {}).length,
                },
                { id: "settings", label: wt("drawer.tabSettings") },
              ]}
              value={detailTab}
              onChange={(id) => onDetailTabChange(id as DrawerDetailTab)}
            />
            <Button size="xs" onClick={() => onOpenIndexDoc(indexDetail.name)}>
              <FilePlus2 className="w-3 h-3" />
              <span>{wt("btn.addDoc")}</span>
            </Button>
          </div>

          {detailTab === "docs" && (
            <div className="flex flex-col gap-2.5">
              {indexDetail.sample_docs.length === 0 ? (
                <EmptyState
                  title={wt("drawer.noDocsTitle")}
                  description={wt("drawer.noDocsDesc")}
                />
              ) : (
                indexDetail.sample_docs.map((doc) => (
                  <div
                    key={doc._id}
                    className="border border-line rounded-[8px] overflow-hidden bg-surface"
                  >
                    <div className="flex items-center justify-between gap-2 px-3 py-1.5 border-b border-line bg-subtle font-mono text-[11.5px]">
                      <div className="flex items-center gap-2 min-w-0">
                        <span className="font-semibold text-ink truncate">_id: {doc._id}</span>
                        <span className="text-faint">v{doc._version}</span>
                      </div>
                      <Button
                        size="xs"
                        variant="danger"
                        onClick={() => onDeleteSampleDoc(indexDetail.name, doc._id)}
                      >
                        <Trash2 className="w-3 h-3" />
                        <span>{t("common.delete")}</span>
                      </Button>
                    </div>
                    <pre className="m-0 px-3 py-2.5 font-mono text-[11.5px] leading-relaxed bg-code text-ink overflow-x-auto whitespace-pre-wrap break-words">
                      {JSON.stringify(doc._source, null, 2)}
                    </pre>
                  </div>
                ))
              )}
            </div>
          )}

          {detailTab === "mapping" && (
            <div className="flex flex-col gap-3.5">
              {Object.keys(indexDetail.fields ?? {}).length > 0 && (
                <KeyValueTable
                  keyHeader={wt("col.fieldPath")}
                  valueHeader={wt("col.type")}
                  rows={Object.entries(indexDetail.fields)
                    .sort(([a], [b]) => a.localeCompare(b))
                    .map(([k, v]) => ({ key: k, value: v }))}
                />
              )}
              <JsonCodeBlock
                value={indexDetail.mappings}
                label={wt("label.mappingJson")}
                onCopy={onCopy}
              />
            </div>
          )}

          {detailTab === "settings" && (
            <JsonCodeBlock
              value={indexDetail.settings}
              label={wt("label.indexSettings")}
              onCopy={onCopy}
            />
          )}
        </div>
      )}
    </SlideDrawer>
  );
}
