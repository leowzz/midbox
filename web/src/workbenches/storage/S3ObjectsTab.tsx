import { useMemo } from "react";
import {
  ArrowUp,
  ChevronRight,
  Copy,
  Download,
  FileCode2,
  FolderOpen,
  HardDrive,
  Link2,
  Plus,
  RefreshCw,
  Sparkles,
  Trash2,
  Upload,
} from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, EmptyState, IconButton } from "@/components/ui";
import {
  JsonCodeBlock,
  KeyValueTable,
  SplitBrowser,
  type BrowserItem,
} from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { s3Messages } from "@/i18n/workbenches/s3";
import type { S3FolderEntry, S3ObjectDetail, S3ObjectEntry } from "./types";
import { formatTimestamp, shortMime } from "./utils";

interface S3ObjectsTabProps {
  selectedBucket: string;
  prefix: string;
  onPrefixChange: (nextPrefix: string) => void;
  filterText: string;
  appliedFilter: string;
  onFilterTextChange: (next: string) => void;
  onAppliedFilterChange: (next: string) => void;
  folders: S3FolderEntry[];
  objects: S3ObjectEntry[];
  selectedObjectKey: string | null;
  detail: S3ObjectDetail | null;
  loadingDetail: boolean;
  onSelectObject: (key: string) => void;
  onRefresh: () => void;
  onSeedDemo: () => void;
  onOpenNewBucket: () => void;
  onOpenUpload: () => void;
  onDownloadObject: (obj: S3ObjectDetail) => void;
  onCopyPresigned: (bucket: string, key: string) => void;
  onDeleteObject: () => void;
  onCopy: (text: string) => void;
}

export function S3ObjectsTab({
  selectedBucket,
  prefix,
  onPrefixChange,
  filterText,
  appliedFilter,
  onFilterTextChange,
  onAppliedFilterChange,
  folders,
  objects,
  selectedObjectKey,
  detail,
  loadingDetail,
  onSelectObject,
  onRefresh,
  onSeedDemo,
  onOpenNewBucket,
  onOpenUpload,
  onDownloadObject,
  onCopyPresigned,
  onDeleteObject,
  onCopy,
}: S3ObjectsTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(s3Messages);

  const breadcrumbSegments = useMemo(() => {
    if (!prefix) return [];
    const parts = prefix.split("/").filter(Boolean);
    const segs: Array<{ label: string; prefix: string }> = [];
    let acc = "";
    for (const part of parts) {
      acc += `${part}/`;
      segs.push({ label: part, prefix: acc });
    }
    return segs;
  }, [prefix]);

  const navigateUp = () => {
    if (!prefix) return;
    const trimmed = prefix.replace(/\/+$/, "");
    const idx = trimmed.lastIndexOf("/");
    onPrefixChange(idx >= 0 ? trimmed.slice(0, idx + 1) : "");
  };

  // Combine folders and objects into virtualized SplitBrowser items
  const browserItems = useMemo<BrowserItem[]>(() => {
    const q = appliedFilter.trim().toLowerCase();
    const list: BrowserItem[] = [];
    for (const f of folders) {
      if (q && !f.name.toLowerCase().includes(q) && !f.prefix.toLowerCase().includes(q)) {
        continue;
      }
      list.push({
        id: `dir:${f.prefix}`,
        label: `${f.name}/`,
        sublabel: wt("browser.folder"),
        badge: "DIR",
        badgeClass: "badge-set",
      });
    }
    for (const obj of objects) {
      const displayName = obj.name || obj.key;
      if (q && !displayName.toLowerCase().includes(q) && !obj.key.toLowerCase().includes(q)) {
        continue;
      }
      list.push({
        id: `obj:${obj.key}`,
        label: displayName,
        sublabel: `${shortMime(obj.content_type)} · ${formatTimestamp(obj.last_modified)}`,
        badge: formatBytes(obj.size),
        badgeClass: "bg-subtle text-muted",
      });
    }
    return list;
  }, [appliedFilter, folders, objects, wt]);

  const handleBrowserSelect = (id: string) => {
    if (id.startsWith("dir:")) {
      const nextPrefix = id.slice(4);
      onPrefixChange(nextPrefix);
      onFilterTextChange("");
      onAppliedFilterChange("");
      return;
    }
    if (id.startsWith("obj:")) {
      onSelectObject(id.slice(4));
    }
  };

  const renderObjectInspector = () => {
    if (!selectedBucket) {
      return (
        <EmptyState
          icon={<HardDrive className="w-4 h-4" />}
          title={wt("empty.noBuckets")}
          description={wt("empty.noBucketsDesc")}
          action={
            <>
              <Button onClick={onSeedDemo}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{wt("btn.seedDemoBucket")}</span>
              </Button>
              <Button variant="primary" onClick={onOpenNewBucket}>
                <Plus className="w-3.5 h-3.5" />
                <span>{wt("btn.newBucket")}</span>
              </Button>
            </>
          }
        />
      );
    }

    if (loadingDetail && !detail) {
      return (
        <div className="text-[12.5px] text-faint py-8 text-center font-mono">
          {wt("detail.loadingPreview")}
        </div>
      );
    }

    if (!detail) {
      return (
        <EmptyState
          icon={<FolderOpen className="w-4 h-4" />}
          title={
            folders.length === 0 && objects.length === 0
              ? wt("empty.pathEmpty", { path: `${selectedBucket}${prefix ? `/${prefix}` : ""}` })
              : wt("empty.selectObject")
          }
          description={
            folders.length === 0 && objects.length === 0
              ? wt("empty.pathEmptyDesc")
              : wt("empty.selectObjectDesc")
          }
          action={
            folders.length === 0 && objects.length === 0 ? (
              <>
                <Button onClick={onSeedDemo}>
                  <Sparkles className="w-3.5 h-3.5" />
                  <span>{t("common.seedDemo")}</span>
                </Button>
                <Button variant="primary" onClick={onOpenUpload}>
                  <Upload className="w-3.5 h-3.5" />
                  <span>{wt("btn.uploadObject")}</span>
                </Button>
              </>
            ) : undefined
          }
        />
      );
    }

    const metaRows: Array<{ key: string; value: React.ReactNode }> = [
      { key: wt("meta.s3Uri"), value: detail.s3_uri },
      { key: wt("meta.etag"), value: `"${detail.etag}"` },
      {
        key: wt("meta.size"),
        value: wt("meta.sizeValue", {
          formatted: formatBytes(detail.size),
          bytes: detail.size.toLocaleString(),
        }),
      },
      { key: wt("meta.contentType"), value: detail.content_type },
      { key: wt("meta.lastModified"), value: formatTimestamp(detail.last_modified) },
      { key: wt("meta.storageClass"), value: detail.storage_class || "STANDARD" },
    ];
    for (const [k, v] of Object.entries(detail.metadata ?? {})) {
      metaRows.push({ key: `x-amz-meta-${k}`, value: v });
    }

    const imgSrc =
      detail.preview_base64 && !detail.truncated
        ? `data:${detail.content_type || "image/png"};base64,${detail.preview_base64}`
        : detail.presigned_url;

    return (
      <div className="flex flex-col gap-4">
        {detail.truncated && (
          <div className="text-[12px] text-warn bg-warn-soft px-3 py-2 rounded-[8px] flex items-center justify-between gap-2">
            <span>
              {wt("detail.previewCapped", {
                previewSize: formatBytes(detail.preview_bytes),
                fullSize: formatBytes(detail.size),
              })}
            </span>
            <Button size="xs" onClick={() => onDownloadObject(detail)}>
              <Download className="w-3 h-3" />
              <span>{wt("btn.downloadFull")}</span>
            </Button>
          </div>
        )}

        {detail.preview_mode === "image" ? (
          <div className="flex flex-col gap-3">
            <div
              className="border border-line rounded-[8px] p-4 flex items-center justify-center min-h-[180px] bg-code overflow-hidden"
              style={{
                backgroundImage:
                  "radial-gradient(var(--border) 1px, transparent 1px)",
                backgroundSize: "14px 14px",
              }}
            >
              <img
                src={imgSrc}
                alt={detail.key}
                className="max-h-[320px] max-w-full rounded-[6px] object-contain shadow-xs"
              />
            </div>
            {detail.preview_text && (
              <JsonCodeBlock
                label={wt("detail.svgSource")}
                value={detail.preview_text}
                onCopy={onCopy}
                maxHeight="max-h-[220px]"
              />
            )}
          </div>
        ) : detail.preview_mode === "json" ? (
          <JsonCodeBlock
            label="JSON"
            value={detail.preview_text}
            onCopy={onCopy}
            maxHeight="max-h-[380px]"
          />
        ) : detail.preview_mode === "text" ? (
          <JsonCodeBlock
            label={shortMime(detail.content_type).toUpperCase()}
            value={detail.preview_text}
            onCopy={onCopy}
            maxHeight="max-h-[380px]"
          />
        ) : (
          <div className="border border-line rounded-[8px] bg-code px-4 py-6 flex flex-col sm:flex-row items-start sm:items-center justify-between gap-3">
            <div className="flex items-center gap-3 min-w-0">
              <div className="w-9 h-9 rounded-[8px] bg-surface border border-line grid place-items-center text-muted shrink-0">
                <FileCode2 className="w-4 h-4" />
              </div>
              <div className="min-w-0">
                <div className="text-[13px] font-semibold text-ink">{wt("detail.binaryObject")}</div>
                <div className="text-[12px] text-muted font-mono truncate">
                  {detail.content_type} · {formatBytes(detail.size)} · ETag {detail.etag.slice(0, 12)}
                </div>
              </div>
            </div>
            <Button size="sm" variant="primary" onClick={() => onDownloadObject(detail)}>
              <Download className="w-3.5 h-3.5" />
              <span>{wt("btn.download")}</span>
            </Button>
          </div>
        )}

        <KeyValueTable keyHeader={wt("detail.metadata")} valueHeader={t("common.value")} rows={metaRows} />
      </div>
    );
  };

  return (
    <div className="flex flex-col flex-1 min-w-0 min-h-0 gap-2.5">
      {/* Folder / Prefix Breadcrumb Bar */}
      {selectedBucket && (
        <div className="flex items-center justify-between gap-2 px-3 py-1.5 bg-surface border border-line rounded-[9px] shadow-xs shrink-0">
          <div className="flex items-center gap-1 min-w-0 flex-wrap font-mono text-[12px]">
            <button
              type="button"
              onClick={() => onPrefixChange("")}
              className={`px-1.5 py-0.5 rounded-[5px] border-0 bg-transparent cursor-pointer transition-colors ${
                prefix === ""
                  ? "font-semibold text-ink"
                  : "text-muted hover:text-ink hover:bg-hover"
              }`}
            >
              s3://{selectedBucket}
            </button>
            {breadcrumbSegments.map((seg, i) => {
              const isLast = i === breadcrumbSegments.length - 1;
              return (
                <span key={seg.prefix} className="inline-flex items-center gap-1">
                  <ChevronRight className="w-3 h-3 text-faint shrink-0" />
                  <button
                    type="button"
                    onClick={() => onPrefixChange(seg.prefix)}
                    className={`px-1.5 py-0.5 rounded-[5px] border-0 bg-transparent cursor-pointer transition-colors ${
                      isLast
                        ? "font-semibold text-ink"
                        : "text-muted hover:text-ink hover:bg-hover"
                    }`}
                  >
                    {seg.label}
                  </button>
                </span>
              );
            })}
          </div>
          <div className="flex items-center gap-1 shrink-0">
            {prefix !== "" && (
              <Button size="xs" variant="subtle" onClick={navigateUp}>
                <ArrowUp className="w-3 h-3" />
                <span>{wt("btn.up")}</span>
              </Button>
            )}
            <IconButton
              subtle
              onClick={onRefresh}
              title={wt("btn.refreshObjects")}
              aria-label={wt("btn.refreshObjects")}
            >
              <RefreshCw className="w-3.5 h-3.5" />
            </IconButton>
          </div>
        </div>
      )}

      <SplitBrowser
        filter={filterText}
        filterPlaceholder={wt("filter.objectsPlaceholder")}
        filterResetValue=""
        onFilterChange={(v) => {
          onFilterTextChange(v);
          onAppliedFilterChange(v);
        }}
        onFilterSubmit={(override) => onAppliedFilterChange(override ?? filterText)}
        countLabel={
          selectedBucket
            ? wt("filter.objectsCount", { folders: folders.length, objects: objects.length })
            : wt("filter.noBucketSelected")
        }
        items={browserItems}
        selectedId={selectedObjectKey ? `obj:${selectedObjectKey}` : null}
        emptyText={
          selectedBucket
            ? wt("filter.objectsEmpty")
            : wt("filter.noBucketEmpty")
        }
        onSelect={handleBrowserSelect}
        detailHeader={
          <>
            <div className="flex items-center gap-2 min-w-0">
              <strong
                className="font-mono text-[13px] font-semibold truncate text-ink"
                title={detail?.key}
              >
                {detail ? detail.key : wt("detail.inspectorTitle")}
              </strong>
              {detail && (
                <>
                  <span className="text-[10px] font-mono uppercase px-1.5 py-0.5 rounded-[5px] font-semibold bg-subtle border border-line text-muted shrink-0">
                    {shortMime(detail.content_type)}
                  </span>
                  <span className="text-[11px] font-mono text-faint tnum shrink-0">
                    {formatBytes(detail.size)}
                  </span>
                </>
              )}
            </div>
            {detail && (
              <div className="flex items-center gap-1.5 shrink-0 flex-wrap">
                <Button
                  size="sm"
                  onClick={() => onDownloadObject(detail)}
                  title={wt("btn.downloadObjectTitle")}
                >
                  <Download className="w-3 h-3" />
                  <span>{wt("btn.download")}</span>
                </Button>
                <Button
                  size="sm"
                  onClick={() => onCopyPresigned(detail.bucket, detail.key)}
                  title={wt("btn.presignTitle")}
                >
                  <Link2 className="w-3 h-3" />
                  <span>{wt("btn.presignUrl")}</span>
                </Button>
                <IconButton
                  subtle
                  onClick={() => onCopy(detail.s3_uri)}
                  title={wt("btn.copyS3UriTitle", { uri: detail.s3_uri })}
                  aria-label={wt("btn.copyS3UriAria")}
                >
                  <Copy className="w-3.5 h-3.5" />
                </IconButton>
                <Button
                  size="sm"
                  variant="danger"
                  onClick={onDeleteObject}
                >
                  <Trash2 className="w-3 h-3" />
                  <span>{t("common.delete")}</span>
                </Button>
              </div>
            )}
          </>
        }
        detailBody={renderObjectInspector()}
      />
    </div>
  );
}
