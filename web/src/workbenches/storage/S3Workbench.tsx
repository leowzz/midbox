import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Box, Plus, Sparkles, Trash2, Upload } from "lucide-react";
import { api } from "@/api/client";
import { Button, IconButton } from "@/components/ui";
import { WorkbenchShell } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { s3Messages } from "@/i18n/workbenches/s3";
import type { WorkbenchProps } from "@/workbenches/registry";
import { S3BucketsTab } from "./S3BucketsTab";
import {
  S3DeleteBucketModal,
  S3NewBucketDrawer,
  S3UploadDrawer,
} from "./S3DrawersAndModals";
import { S3ObjectsTab } from "./S3ObjectsTab";
import { S3RuntimeTab } from "./S3RuntimeTab";
import type {
  S3BucketInfo,
  S3FolderEntry,
  S3ListObjectsResult,
  S3ObjectDetail,
  S3ObjectEntry,
  S3Overview,
  S3PresignResult,
  S3Tab,
} from "./types";

export default function S3Workbench({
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
  const wt = useScopedT(s3Messages);
  const resolveTab = (tab?: string): S3Tab => {
    if (tab === "buckets") return "buckets";
    if (tab === "runtime" || tab === "quickstart") return "runtime";
    return "objects";
  };
  const [activeTab, setActiveTab] = useState<S3Tab>(() => resolveTab(initialTab));

  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);

  const [overview, setOverview] = useState<S3Overview | null>(null);
  const [buckets, setBuckets] = useState<S3BucketInfo[]>([]);
  const [selectedBucket, setSelectedBucket] = useState<string>("");

  // Objects browser state
  const [prefix, setPrefix] = useState("");
  const [filterText, setFilterText] = useState("");
  const [appliedFilter, setAppliedFilter] = useState("");
  const [folders, setFolders] = useState<S3FolderEntry[]>([]);
  const [objects, setObjects] = useState<S3ObjectEntry[]>([]);
  const [selectedObjectKey, setSelectedObjectKey] = useState<string | null>(null);
  const [detail, setDetail] = useState<S3ObjectDetail | null>(null);
  const [loadingDetail, setLoadingDetail] = useState(false);
  const selectReqSeqRef = useRef(0);

  // Overlays state
  const [newBucketOpen, setNewBucketOpen] = useState(false);
  const [deleteTarget, setDeleteTarget] = useState<S3BucketInfo | null>(null);
  const [uploadOpen, setUploadOpen] = useState(false);

  const running = service.state === "running";

  const inspect = useCallback(
    <T,>(action: string, params: Record<string, unknown> = {}) =>
      api.inspectService<T>(project, "s3", action, params),
    [project],
  );

  const loadOverview = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<S3Overview>("overview");
      setOverview(res);
      const list = res.buckets || [];
      setBuckets(list);
      setSelectedBucket((prev) => {
        if (prev && list.some((b) => b.name === prev)) return prev;
        return list[0]?.name ?? "";
      });
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, onToast, running]);

  const loadObjects = useCallback(
    async (bucketName?: string, nextPrefix?: string) => {
      const b = bucketName ?? selectedBucket;
      const p = nextPrefix ?? prefix;
      if (!running || !b) {
        setFolders([]);
        setObjects([]);
        return;
      }
      try {
        const res = await inspect<S3ListObjectsResult>("list_objects", {
          bucket: b,
          prefix: p,
          delimiter: "/",
          limit: 1000,
        });
        setFolders(res.folders || []);
        setObjects(res.objects || []);
      } catch (err) {
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [inspect, onToast, prefix, running, selectedBucket],
  );

  const selectObject = useCallback(
    async (key: string, bucketName?: string) => {
      const b = bucketName ?? selectedBucket;
      if (!b) return;
      const reqSeq = ++selectReqSeqRef.current;
      setSelectedObjectKey(key);
      setLoadingDetail(true);
      try {
        const res = await inspect<S3ObjectDetail>("get_object", { bucket: b, key });
        if (reqSeq !== selectReqSeqRef.current) return;
        setDetail(res);
      } catch (err) {
        if (reqSeq !== selectReqSeqRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
      } finally {
        if (reqSeq === selectReqSeqRef.current) {
          setLoadingDetail(false);
        }
      }
    },
    [inspect, onToast, selectedBucket],
  );

  useEffect(() => {
    if (running) {
      void loadOverview();
    } else {
      setOverview(null);
      setBuckets([]);
      setSelectedBucket("");
      setFolders([]);
      setObjects([]);
      setSelectedObjectKey(null);
      setDetail(null);
    }
  }, [project, running]); // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => {
    selectReqSeqRef.current++;
    setSelectedObjectKey(null);
    setDetail(null);
    setLoadingDetail(false);
    if (running && selectedBucket) {
      void loadObjects(selectedBucket, prefix);
    } else {
      setFolders([]);
      setObjects([]);
    }
  }, [selectedBucket, prefix, running]); // eslint-disable-line react-hooks/exhaustive-deps

  const currentBucketInfo = useMemo(
    () => buckets.find((b) => b.name === selectedBucket) ?? null,
    [buckets, selectedBucket],
  );

  const handleSeedDemo = async () => {
    try {
      await inspect("seed_demo");
      onToast(wt("toast.demoSeeded"));
      await onRefresh();
      await loadOverview();
      setSelectedBucket("demo-assets");
      setPrefix("");
      await loadObjects("demo-assets", "");
      setActiveTab("objects");
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleCreateBucket = async (rawName: string) => {
    await inspect("create_bucket", { bucket: rawName });
    onToast(wt("toast.bucketCreated", { name: rawName }));
    setNewBucketOpen(false);
    await onRefresh();
    await loadOverview();
    setSelectedBucket(rawName);
    setPrefix("");
    setActiveTab("objects");
  };

  const handleConfirmDeleteBucket = async (target: S3BucketInfo, force: boolean) => {
    try {
      await inspect("delete_bucket", { bucket: target.name, force });
      onToast(wt("toast.bucketDeleted", { name: target.name }));
      const deletedName = target.name;
      setDeleteTarget(null);
      if (selectedBucket === deletedName) {
        setSelectedBucket("");
        setPrefix("");
        setSelectedObjectKey(null);
        setDetail(null);
      }
      await onRefresh();
      await loadOverview();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleUploadObject = async (payload: {
    key: string;
    content_type: string;
    body?: string;
    body_base64?: string;
    metadata: Record<string, string>;
  }) => {
    if (!selectedBucket) return;
    await inspect("put_object", {
      bucket: selectedBucket,
      ...payload,
    });
    onToast(wt("toast.objectUploaded", { key: payload.key }));
    setUploadOpen(false);
    await onRefresh();
    await loadOverview();
    await loadObjects(selectedBucket, prefix);
    await selectObject(payload.key, selectedBucket);
  };

  const handleCopyPresigned = async (bucket: string, key: string) => {
    try {
      const res = await inspect<S3PresignResult>("presign", {
        bucket,
        key,
        method: "GET",
        expires_seconds: 3600,
      });
      onCopy(res.url);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleDownloadObject = async (obj: S3ObjectDetail) => {
    try {
      const res = await inspect<S3PresignResult>("presign", {
        bucket: obj.bucket,
        key: obj.key,
        method: "GET",
        expires_seconds: 600,
      });
      const filename = obj.key.split("/").pop() || "download";
      try {
        const resp = await fetch(res.url);
        if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
        const blob = await resp.blob();
        const blobUrl = URL.createObjectURL(blob);
        const a = document.createElement("a");
        a.href = blobUrl;
        a.download = filename;
        document.body.appendChild(a);
        a.click();
        document.body.removeChild(a);
        window.setTimeout(() => URL.revokeObjectURL(blobUrl), 1000);
      } catch {
        const a = document.createElement("a");
        a.href = res.url;
        a.download = filename;
        a.target = "_blank";
        a.rel = "noopener noreferrer";
        document.body.appendChild(a);
        a.click();
        document.body.removeChild(a);
      }
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleDeleteObject = async () => {
    if (!detail) return;
    try {
      await inspect("delete_object", { bucket: detail.bucket, key: detail.key });
      onToast(wt("toast.objectDeleted", { key: detail.key }));
      setSelectedObjectKey(null);
      setDetail(null);
      await onRefresh();
      await loadOverview();
      await loadObjects(selectedBucket, prefix);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const endpoint = overview?.endpoint ?? `http://${service.host}:${service.port}`;
  const region = overview?.region ?? String(service.options?.region ?? "us-east-1");
  const accessKey = overview?.access_key ?? String(service.options?.access_key ?? "midbox");
  const secretKey = overview?.secret_key ?? String(service.options?.secret_key ?? "midboxsecret");
  const sampleBucket = selectedBucket || "demo-assets";

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          {
            id: "objects",
            label: wt("tab.objects"),
            badge: running && currentBucketInfo ? currentBucketInfo.object_count : undefined,
          },
          {
            id: "buckets",
            label: wt("tab.buckets"),
            badge: running ? buckets.length : undefined,
          },
          { id: "runtime", label: t("common.quickStartRuntime") },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          const next = id as S3Tab;
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "runtime"}
        contextSlot={
          activeTab === "objects" ? (
            <div className="flex items-center gap-1.5">
              <Box className="w-3.5 h-3.5 text-muted shrink-0" />
              <select
                aria-label={wt("aria.s3Bucket")}
                value={selectedBucket}
                onChange={(e) => {
                  setSelectedBucket(e.target.value);
                  setPrefix("");
                  setFilterText("");
                  setAppliedFilter("");
                }}
                disabled={!running || buckets.length === 0}
                className="field-input font-mono h-7 !py-0 !px-2 text-[12px] shadow-xs min-w-[140px]"
              >
                {buckets.length === 0 ? (
                  <option value="">{wt("select.noBuckets")}</option>
                ) : (
                  buckets.map((b) => (
                    <option key={b.name} value={b.name}>
                      {b.name} ({b.object_count})
                    </option>
                  ))
                )}
              </select>
              <Button size="sm" disabled={!running} onClick={() => setNewBucketOpen(true)}>
                <Plus className="w-3.5 h-3.5" />
                <span>{wt("btn.newBucket")}</span>
              </Button>
              {currentBucketInfo && (
                <IconButton
                  subtle
                  disabled={!running}
                  onClick={() => setDeleteTarget(currentBucketInfo)}
                  title={wt("btn.deleteBucketTitle", { name: currentBucketInfo.name })}
                  aria-label={wt("btn.deleteBucketTitle", { name: currentBucketInfo.name })}
                >
                  <Trash2 className="w-3.5 h-3.5 text-err" />
                </IconButton>
              )}
            </div>
          ) : undefined
        }
        actions={
          activeTab === "objects" ? (
            <>
              <Button size="sm" disabled={!running} onClick={() => void handleSeedDemo()}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{t("common.seedDemo")}</span>
              </Button>
              <Button
                size="sm"
                variant="primary"
                disabled={!running || !selectedBucket}
                onClick={() => setUploadOpen(true)}
              >
                <Upload className="w-3.5 h-3.5" />
                <span>{wt("btn.upload")}</span>
              </Button>
            </>
          ) : activeTab === "buckets" ? (
            <>
              <Button size="sm" disabled={!running} onClick={() => void handleSeedDemo()}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{t("common.seedDemo")}</span>
              </Button>
              <Button
                size="sm"
                variant="primary"
                disabled={!running}
                onClick={() => setNewBucketOpen(true)}
              >
                <Plus className="w-3.5 h-3.5" />
                <span>{wt("btn.newBucket")}</span>
              </Button>
            </>
          ) : undefined
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
      >
        {activeTab === "objects" ? (
          <S3ObjectsTab
            selectedBucket={selectedBucket}
            prefix={prefix}
            onPrefixChange={setPrefix}
            filterText={filterText}
            appliedFilter={appliedFilter}
            onFilterTextChange={setFilterText}
            onAppliedFilterChange={setAppliedFilter}
            folders={folders}
            objects={objects}
            selectedObjectKey={selectedObjectKey}
            detail={detail}
            loadingDetail={loadingDetail}
            onSelectObject={(key) => void selectObject(key)}
            onRefresh={() => {
              void loadOverview();
              void loadObjects();
            }}
            onSeedDemo={() => void handleSeedDemo()}
            onOpenNewBucket={() => setNewBucketOpen(true)}
            onOpenUpload={() => setUploadOpen(true)}
            onDownloadObject={(obj) => void handleDownloadObject(obj)}
            onCopyPresigned={(bucket, key) => void handleCopyPresigned(bucket, key)}
            onDeleteObject={() => void handleDeleteObject()}
            onCopy={onCopy}
          />
        ) : activeTab === "buckets" ? (
          <S3BucketsTab
            buckets={buckets}
            selectedBucket={selectedBucket}
            totalBytes={overview?.total_bytes ?? service.metrics.storage_bytes}
            onBrowseBucket={(name) => {
              setSelectedBucket(name);
              setPrefix("");
              setActiveTab("objects");
            }}
            onDeleteBucket={(bucket) => setDeleteTarget(bucket)}
          />
        ) : (
          <S3RuntimeTab
            service={service}
            running={running}
            overview={overview}
            bucketCount={buckets.length}
            endpoint={endpoint}
            region={region}
            accessKey={accessKey}
            secretKey={secretKey}
            sampleBucket={sampleBucket}
            onSeedDemo={() => void handleSeedDemo()}
            onCopy={onCopy}
          />
        )}
      </WorkbenchShell>

      <S3UploadDrawer
        open={uploadOpen}
        selectedBucket={selectedBucket}
        prefix={prefix}
        onClose={() => setUploadOpen(false)}
        onUpload={handleUploadObject}
        onToast={onToast}
      />

      <S3NewBucketDrawer
        open={newBucketOpen}
        endpoint={endpoint}
        onClose={() => setNewBucketOpen(false)}
        onCreateBucket={handleCreateBucket}
        onToast={onToast}
      />

      <S3DeleteBucketModal
        target={deleteTarget}
        onClose={() => setDeleteTarget(null)}
        onConfirmDelete={handleConfirmDeleteBucket}
      />
    </>
  );
}
