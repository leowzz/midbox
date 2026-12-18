import { useMemo, useState } from "react";
import { Plus, Sparkles } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button } from "@/components/ui";
import { ResourceTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { s3Messages } from "@/i18n/workbenches/s3";
import type { S3BucketInfo } from "./types";
import { formatTimestamp } from "./utils";

interface S3BucketsTabProps {
  buckets: S3BucketInfo[];
  selectedBucket: string;
  totalBytes: number;
  onBrowseBucket: (bucketName: string) => void;
  onSeedDemo: () => void;
  onOpenNewBucket: () => void;
  onDeleteBucket: (bucket: S3BucketInfo) => void;
}

export function S3BucketsTab({
  buckets,
  selectedBucket,
  totalBytes,
  onBrowseBucket,
  onSeedDemo,
  onOpenNewBucket,
  onDeleteBucket,
}: S3BucketsTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(s3Messages);
  const [bucketFilter, setBucketFilter] = useState("");

  const filteredBuckets = useMemo(() => {
    const q = bucketFilter.trim().toLowerCase();
    if (!q) return buckets;
    return buckets.filter((b) => b.name.toLowerCase().includes(q));
  }, [bucketFilter, buckets]);

  return (
    <ResourceTable
      title={wt("tab.buckets")}
      filter={bucketFilter}
      filterPlaceholder={wt("filter.bucketsPlaceholder")}
      onFilterChange={setBucketFilter}
      summary={wt("buckets.summary", {
        count: buckets.length,
        size: formatBytes(totalBytes),
      })}
      actions={
        <>
          <Button size="sm" onClick={onSeedDemo}>
            <Sparkles className="w-3.5 h-3.5" />
            <span>{t("common.seedDemo")}</span>
          </Button>
          <Button size="sm" variant="primary" onClick={onOpenNewBucket}>
            <Plus className="w-3.5 h-3.5" />
            <span>{wt("btn.newBucket")}</span>
          </Button>
        </>
      }
      columns={[
        {
          key: "name",
          header: wt("col.bucket"),
          render: (b) => <span className="font-semibold text-ink">{b.name}</span>,
        },
        {
          key: "objects",
          header: wt("col.objects"),
          width: "110px",
          align: "right",
          render: (b) => b.object_count.toLocaleString(),
        },
        {
          key: "size",
          header: wt("col.totalSize"),
          width: "120px",
          align: "right",
          render: (b) => formatBytes(b.total_bytes),
        },
        {
          key: "cors",
          header: wt("col.cors"),
          width: "90px",
          render: (b) => (
            <span
              className={`text-[10.5px] px-1.5 py-0.5 rounded-[5px] ${
                b.has_cors ? "bg-ok-soft text-ok" : "bg-subtle text-faint"
              }`}
            >
              {b.has_cors ? wt("cors.custom") : wt("cors.default")}
            </span>
          ),
        },
        {
          key: "created",
          header: wt("col.created"),
          width: "180px",
          render: (b) => (
            <span className="text-muted text-[11.5px]">{formatTimestamp(b.created_at)}</span>
          ),
        },
        {
          key: "actions",
          header: wt("col.actions"),
          width: "160px",
          align: "right",
          render: (b) => (
            <div
              className="inline-flex items-center justify-end gap-1.5"
              onClick={(e) => e.stopPropagation()}
            >
              <Button size="xs" onClick={() => onBrowseBucket(b.name)}>
                {wt("btn.browse")}
              </Button>
              <Button size="xs" variant="danger" onClick={() => onDeleteBucket(b)}>
                {t("common.delete")}
              </Button>
            </div>
          ),
        },
      ]}
      rows={filteredBuckets}
      rowKey={(b) => b.name}
      selectedKey={selectedBucket}
      onRowClick={(b) => onBrowseBucket(b.name)}
      emptyText={wt("buckets.empty")}
    />
  );
}
