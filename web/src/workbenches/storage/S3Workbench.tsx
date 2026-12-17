import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  ArrowUp,
  ChevronRight,
  Copy,
  Download,
  Eye,
  EyeOff,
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
import { api, formatBytes } from "@/api/client";
import { Button, EmptyState, IconButton, Modal, SlideDrawer } from "@/components/ui";
import {
  JsonCodeBlock,
  KeyValueTable,
  ResourceTable,
  SplitBrowser,
  WorkbenchShell,
  type BrowserItem,
} from "@/components/workbench";
import type { WorkbenchProps } from "@/workbenches/registry";

interface S3BucketInfo {
  name: string;
  created_at: string;
  object_count: number;
  total_bytes: number;
  has_cors: boolean;
}

interface S3Overview {
  endpoint: string;
  host: string;
  region: string;
  access_key: string;
  secret_key: string;
  require_auth: boolean;
  bucket_count: number;
  object_count: number;
  total_bytes: number;
  active_uploads: number;
  buckets: S3BucketInfo[];
}

interface S3FolderEntry {
  prefix: string;
  name: string;
}

interface S3ObjectEntry {
  key: string;
  name: string;
  size: number;
  etag: string;
  content_type: string;
  last_modified: string;
  storage_class: string;
  metadata?: Record<string, string>;
}

interface S3ListObjectsResult {
  bucket: string;
  prefix: string;
  delimiter: string;
  folders: S3FolderEntry[];
  objects: S3ObjectEntry[];
  total_folders: number;
  total_objects: number;
  is_truncated: boolean;
  next_continuation_token?: string;
}

interface S3ObjectDetail {
  bucket: string;
  key: string;
  size: number;
  etag: string;
  content_type: string;
  last_modified: string;
  storage_class: string;
  metadata?: Record<string, string>;
  preview_mode: "json" | "text" | "image" | "binary";
  preview_text: string;
  preview_base64: string;
  preview_bytes: number;
  truncated: boolean;
  presigned_url: string;
  s3_uri: string;
}

interface S3PresignResult {
  url: string;
  method: string;
  bucket: string;
  key: string;
  expires_seconds: number;
  expires_at: string;
}

interface MetaPair {
  id: number;
  key: string;
  value: string;
}

type S3Tab = "objects" | "buckets" | "runtime";
type SnippetKind = "aws" | "mc" | "go" | "python";

function formatTimestamp(iso?: string): string {
  if (!iso) return "-";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString(undefined, {
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  const m = Math.floor(seconds / 60);
  if (m < 60) return `${m}m ${Math.floor(seconds % 60)}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

function shortMime(ct: string): string {
  if (!ct) return "binary";
  const base = ct.split(";")[0].trim().toLowerCase();
  if (base === "application/json") return "json";
  if (base === "application/octet-stream") return "binary";
  if (base === "application/x-ndjson") return "ndjson";
  if (base === "image/svg+xml") return "svg";
  const parts = base.split("/");
  return parts[1] || base;
}

function inferMimeFromName(name: string): string {
  const lower = name.toLowerCase();
  if (lower.endsWith(".json")) return "application/json";
  if (lower.endsWith(".ndjson") || lower.endsWith(".jsonl")) return "application/x-ndjson";
  if (lower.endsWith(".yaml") || lower.endsWith(".yml")) return "text/yaml";
  if (lower.endsWith(".md")) return "text/markdown";
  if (lower.endsWith(".txt") || lower.endsWith(".log")) return "text/plain";
  if (lower.endsWith(".csv")) return "text/csv";
  if (lower.endsWith(".xml")) return "application/xml";
  if (lower.endsWith(".html")) return "text/html";
  if (lower.endsWith(".css")) return "text/css";
  if (lower.endsWith(".js")) return "application/javascript";
  if (lower.endsWith(".svg")) return "image/svg+xml";
  if (lower.endsWith(".png")) return "image/png";
  if (lower.endsWith(".jpg") || lower.endsWith(".jpeg")) return "image/jpeg";
  if (lower.endsWith(".webp")) return "image/webp";
  if (lower.endsWith(".gif")) return "image/gif";
  return "application/octet-stream";
}

function readFileAsBase64(file: File): Promise<string> {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => {
      const result = typeof reader.result === "string" ? reader.result : "";
      const commaIdx = result.indexOf(",");
      resolve(commaIdx >= 0 ? result.slice(commaIdx + 1) : result);
    };
    reader.onerror = () => reject(reader.error ?? new Error("Failed to read file"));
    reader.readAsDataURL(file);
  });
}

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
  const resolveTab = (t?: string): S3Tab => {
    if (t === "buckets") return "buckets";
    if (t === "runtime" || t === "quickstart") return "runtime";
    return "objects";
  };
  const [activeTab, setActiveTab] = useState<S3Tab>(() => resolveTab(initialTab));

  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);
  const [overview, setOverview] = useState<S3Overview | null>(null);
  const [buckets, setBuckets] = useState<S3BucketInfo[]>([]);
  const [selectedBucket, setSelectedBucket] = useState<string>("");
  const [bucketFilter, setBucketFilter] = useState("");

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

  // Runtime / Quick Start state
  const [showSecret, setShowSecret] = useState(false);
  const [snippetKind, setSnippetKind] = useState<SnippetKind>("aws");

  // New Bucket drawer
  const [newBucketOpen, setNewBucketOpen] = useState(false);
  const [newBucketName, setNewBucketName] = useState("");
  const [bucketError, setBucketError] = useState<string | null>(null);
  const [creatingBucket, setCreatingBucket] = useState(false);

  // Delete Bucket modal
  const [deleteTarget, setDeleteTarget] = useState<S3BucketInfo | null>(null);
  const [forceDelete, setForceDelete] = useState(false);
  const [deletingBucket, setDeletingBucket] = useState(false);

  // Upload Object drawer
  const [uploadOpen, setUploadOpen] = useState(false);
  const [uploadMode, setUploadMode] = useState<"file" | "text">("file");
  const [uploadKey, setUploadKey] = useState("");
  const [uploadContentType, setUploadContentType] = useState("application/json");
  const [uploadText, setUploadText] = useState("");
  const [uploadFile, setUploadFile] = useState<File | null>(null);
  const [uploadDragOver, setUploadDragOver] = useState(false);
  const [uploadMetaRows, setUploadMetaRows] = useState<MetaPair[]>([]);
  const [uploading, setUploading] = useState(false);
  const fileInputRef = useRef<HTMLInputElement | null>(null);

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
    setPrefix(idx >= 0 ? trimmed.slice(0, idx + 1) : "");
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
        sublabel: "Folder",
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
  }, [appliedFilter, folders, objects]);

  const handleBrowserSelect = (id: string) => {
    if (id.startsWith("dir:")) {
      const nextPrefix = id.slice(4);
      setPrefix(nextPrefix);
      setFilterText("");
      setAppliedFilter("");
      return;
    }
    if (id.startsWith("obj:")) {
      void selectObject(id.slice(4));
    }
  };

  const handleSeedDemo = async () => {
    try {
      await inspect("seed_demo");
      onToast("Seeded demo-assets & app-logs buckets");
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

  const handleCreateBucket = async (e: React.FormEvent) => {
    e.preventDefault();
    const rawName = newBucketName.trim();
    if (!rawName) {
      setBucketError("Bucket name is required.");
      return;
    }
    if (!/^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/.test(rawName)) {
      setBucketError(
        "Use 3–63 lowercase letters, digits, hyphens (-), or dots (.), starting and ending with a letter or digit.",
      );
      return;
    }
    setBucketError(null);
    setCreatingBucket(true);
    try {
      await inspect("create_bucket", { bucket: rawName });
      onToast(`Created bucket ${rawName}`);
      setNewBucketOpen(false);
      setNewBucketName("");
      await onRefresh();
      await loadOverview();
      setSelectedBucket(rawName);
      setPrefix("");
      setActiveTab("objects");
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      setBucketError(msg);
      onToast(msg, true);
    } finally {
      setCreatingBucket(false);
    }
  };

  const openDeleteBucketModal = (target: S3BucketInfo) => {
    setDeleteTarget(target);
    setForceDelete(target.object_count > 0);
  };

  const handleConfirmDeleteBucket = async () => {
    if (!deleteTarget) return;
    setDeletingBucket(true);
    try {
      await inspect("delete_bucket", { bucket: deleteTarget.name, force: forceDelete });
      onToast(`Deleted bucket ${deleteTarget.name}`);
      const deletedName = deleteTarget.name;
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
    } finally {
      setDeletingBucket(false);
    }
  };

  const openUploadDrawer = () => {
    setUploadMode("file");
    setUploadKey(prefix);
    setUploadContentType("application/json");
    setUploadText("");
    setUploadFile(null);
    setUploadMetaRows([]);
    setUploadOpen(true);
  };

  const applyPickedFile = (file: File) => {
    setUploadFile(file);
    setUploadKey(`${prefix}${file.name}`);
    setUploadContentType(file.type || inferMimeFromName(file.name));
  };

  const handleUploadSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!selectedBucket) return;
    const key = uploadKey.trim().replace(/^\/+/, "");
    if (!key) {
      onToast("Please provide an object key", true);
      return;
    }

    const metadata: Record<string, string> = {};
    for (const row of uploadMetaRows) {
      const k = row.key.trim().toLowerCase();
      if (k) metadata[k] = row.value.trim();
    }

    setUploading(true);
    try {
      if (uploadMode === "file") {
        if (!uploadFile) {
          onToast("Choose or drop a file to upload", true);
          setUploading(false);
          return;
        }
        const b64 = await readFileAsBase64(uploadFile);
        await inspect("put_object", {
          bucket: selectedBucket,
          key,
          content_type: uploadContentType.trim() || inferMimeFromName(key),
          body_base64: b64,
          metadata,
        });
      } else {
        await inspect("put_object", {
          bucket: selectedBucket,
          key,
          content_type: uploadContentType.trim() || inferMimeFromName(key),
          body: uploadText,
          metadata,
        });
      }

      onToast(`Uploaded ${key}`);
      setUploadOpen(false);
      await onRefresh();
      await loadOverview();
      await loadObjects(selectedBucket, prefix);
      await selectObject(key, selectedBucket);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setUploading(false);
    }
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
      onToast(`Deleted ${detail.key}`);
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
  const requireAuth = overview?.require_auth ?? Boolean(service.options?.require_auth ?? false);
  const sampleBucket = selectedBucket || "demo-assets";

  const snippets = useMemo<Record<SnippetKind, { label: string; code: string }>>(
    () => ({
      aws: {
        label: "AWS CLI",
        code: `export AWS_ACCESS_KEY_ID=${accessKey}
export AWS_SECRET_ACCESS_KEY=${secretKey}
export AWS_DEFAULT_REGION=${region}

# List buckets & objects
aws --endpoint-url ${endpoint} s3 ls
aws --endpoint-url ${endpoint} s3 mb s3://${sampleBucket}
aws --endpoint-url ${endpoint} s3 cp ./README.md s3://${sampleBucket}/README.md
aws --endpoint-url ${endpoint} s3 ls s3://${sampleBucket}/ --recursive`,
      },
      mc: {
        label: "MinIO mc",
        code: `mc alias set midbox ${endpoint} ${accessKey} ${secretKey}
mc ls midbox
mc mb midbox/${sampleBucket}
mc cp ./README.md midbox/${sampleBucket}/README.md`,
      },
      go: {
        label: "Go (aws-sdk-go-v2)",
        code: `cfg, err := config.LoadDefaultConfig(ctx,
    config.WithRegion("${region}"),
    config.WithCredentialsProvider(
        credentials.NewStaticCredentialsProvider("${accessKey}", "${secretKey}", ""),
    ),
)
client := s3.NewFromConfig(cfg, func(o *s3.Options) {
    o.BaseEndpoint = aws.String("${endpoint}")
    o.UsePathStyle = true
})
out, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
    Bucket: aws.String("${sampleBucket}"),
})`,
      },
      python: {
        label: "Python (boto3)",
        code: `import boto3
from botocore.config import Config

s3 = boto3.client(
    "s3",
    endpoint_url="${endpoint}",
    aws_access_key_id="${accessKey}",
    aws_secret_access_key="${secretKey}",
    region_name="${region}",
    config=Config(signature_version="s3v4"),
)

print(s3.list_buckets()["Buckets"])
s3.put_object(Bucket="${sampleBucket}", Key="hello.txt", Body=b"hello midbox")`,
      },
    }),
    [accessKey, endpoint, region, sampleBucket, secretKey],
  );

  const filteredBuckets = useMemo(() => {
    const q = bucketFilter.trim().toLowerCase();
    if (!q) return buckets;
    return buckets.filter((b) => b.name.toLowerCase().includes(q));
  }, [bucketFilter, buckets]);

  const renderObjectInspector = () => {
    if (!selectedBucket) {
      return (
        <EmptyState
          icon={<HardDrive className="w-4 h-4" />}
          title="No buckets yet"
          description="Create your first S3 bucket or seed a demo bucket with JSON, Markdown, SVG, PNG, and NDJSON samples."
          action={
            <>
              <Button onClick={() => void handleSeedDemo()}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>Seed Demo Bucket</span>
              </Button>
              <Button variant="primary" onClick={() => setNewBucketOpen(true)}>
                <Plus className="w-3.5 h-3.5" />
                <span>New Bucket</span>
              </Button>
            </>
          }
        />
      );
    }

    if (loadingDetail && !detail) {
      return (
        <div className="text-[12.5px] text-faint py-8 text-center font-mono">
          Loading object preview...
        </div>
      );
    }

    if (!detail) {
      return (
        <EmptyState
          icon={<FolderOpen className="w-4 h-4" />}
          title={
            folders.length === 0 && objects.length === 0
              ? `${selectedBucket}${prefix ? `/${prefix}` : ""} is empty`
              : "Select an object to inspect"
          }
          description={
            folders.length === 0 && objects.length === 0
              ? "Upload a file or paste JSON/text directly into this bucket, or seed demo objects."
              : "Click a folder to drill down or select an object to preview its content, metadata, and presigned URL."
          }
          action={
            folders.length === 0 && objects.length === 0 ? (
              <>
                <Button onClick={() => void handleSeedDemo()}>
                  <Sparkles className="w-3.5 h-3.5" />
                  <span>Seed Demo</span>
                </Button>
                <Button variant="primary" onClick={openUploadDrawer}>
                  <Upload className="w-3.5 h-3.5" />
                  <span>Upload Object</span>
                </Button>
              </>
            ) : undefined
          }
        />
      );
    }

    const metaRows: Array<{ key: string; value: React.ReactNode }> = [
      { key: "S3 URI", value: detail.s3_uri },
      { key: "ETag", value: `"${detail.etag}"` },
      { key: "Size", value: `${formatBytes(detail.size)} (${detail.size.toLocaleString()} bytes)` },
      { key: "Content-Type", value: detail.content_type },
      { key: "Last-Modified", value: formatTimestamp(detail.last_modified) },
      { key: "Storage Class", value: detail.storage_class || "STANDARD" },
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
              Preview capped at {formatBytes(detail.preview_bytes)} (full size{" "}
              {formatBytes(detail.size)}).
            </span>
            <Button size="xs" onClick={() => void handleDownloadObject(detail)}>
              <Download className="w-3 h-3" />
              <span>Download Full</span>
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
                label="SVG SOURCE"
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
                <div className="text-[13px] font-semibold text-ink">Binary Object</div>
                <div className="text-[12px] text-muted font-mono truncate">
                  {detail.content_type} · {formatBytes(detail.size)} · ETag {detail.etag.slice(0, 12)}
                </div>
              </div>
            </div>
            <Button size="sm" variant="primary" onClick={() => void handleDownloadObject(detail)}>
              <Download className="w-3.5 h-3.5" />
              <span>Download</span>
            </Button>
          </div>
        )}

        <KeyValueTable keyHeader="Metadata" valueHeader="Value" rows={metaRows} />
      </div>
    );
  };

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          {
            id: "objects",
            label: "Objects",
            badge: running && currentBucketInfo ? currentBucketInfo.object_count : undefined,
          },
          {
            id: "buckets",
            label: "Buckets",
            badge: running ? buckets.length : undefined,
          },
          { id: "runtime", label: "Quick Start / Runtime" },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          const next = id as S3Tab;
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "runtime"}
        contextSlot={
          <div className="flex items-center gap-1.5">
            <select
              aria-label="S3 Bucket"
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
                <option value="">No buckets</option>
              ) : (
                buckets.map((b) => (
                  <option key={b.name} value={b.name}>
                    {b.name} ({b.object_count})
                  </option>
                ))
              )}
            </select>
            <Button
              size="sm"
              disabled={!running}
              onClick={() => setNewBucketOpen(true)}
            >
              <Plus className="w-3.5 h-3.5" />
              <span>New Bucket</span>
            </Button>
            {currentBucketInfo && (
              <IconButton
                subtle
                disabled={!running}
                onClick={() => openDeleteBucketModal(currentBucketInfo)}
                title={`Delete bucket ${currentBucketInfo.name}`}
                aria-label={`Delete bucket ${currentBucketInfo.name}`}
              >
                <Trash2 className="w-3.5 h-3.5 text-err" />
              </IconButton>
            )}
          </div>
        }
        actions={
          <Button
            size="sm"
            variant="primary"
            disabled={!running || !selectedBucket}
            onClick={openUploadDrawer}
          >
            <Upload className="w-3.5 h-3.5" />
            <span>Upload</span>
          </Button>
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
      >
        {activeTab === "objects" ? (
          <div className="flex flex-col flex-1 min-w-0 min-h-0 gap-2.5">
            {/* Folder / Prefix Breadcrumb Bar */}
            {selectedBucket && (
              <div className="flex items-center justify-between gap-2 px-3 py-1.5 bg-surface border border-line rounded-[9px] shadow-xs shrink-0">
                <div className="flex items-center gap-1 min-w-0 flex-wrap font-mono text-[12px]">
                  <button
                    type="button"
                    onClick={() => setPrefix("")}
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
                          onClick={() => setPrefix(seg.prefix)}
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
                      <span>Up</span>
                    </Button>
                  )}
                  <IconButton
                    subtle
                    onClick={() => {
                      void loadOverview();
                      void loadObjects();
                    }}
                    title="Refresh objects"
                    aria-label="Refresh objects"
                  >
                    <RefreshCw className="w-3.5 h-3.5" />
                  </IconButton>
                </div>
              </div>
            )}

            <SplitBrowser
              filter={filterText}
              filterPlaceholder="Filter folder/key"
              filterResetValue=""
              onFilterChange={(v) => {
                setFilterText(v);
                setAppliedFilter(v);
              }}
              onFilterSubmit={(override) => setAppliedFilter(override ?? filterText)}
              countLabel={
                selectedBucket
                  ? `${folders.length} folders · ${objects.length} objects`
                  : "No bucket selected"
              }
              items={browserItems}
              selectedId={selectedObjectKey ? `obj:${selectedObjectKey}` : null}
              emptyText={
                selectedBucket
                  ? "No objects match. Upload a file or navigate up."
                  : "Create or seed a bucket to start browsing."
              }
              onSelect={handleBrowserSelect}
              detailHeader={
                <>
                  <div className="flex items-center gap-2 min-w-0">
                    <strong
                      className="font-mono text-[13px] font-semibold truncate text-ink"
                      title={detail?.key}
                    >
                      {detail ? detail.key : "Object Inspector"}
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
                        onClick={() => void handleDownloadObject(detail)}
                        title="Download object"
                      >
                        <Download className="w-3 h-3" />
                        <span>Download</span>
                      </Button>
                      <Button
                        size="sm"
                        onClick={() => void handleCopyPresigned(detail.bucket, detail.key)}
                        title="Copy 1-hour SigV4 presigned URL"
                      >
                        <Link2 className="w-3 h-3" />
                        <span>Presign URL</span>
                      </Button>
                      <IconButton
                        subtle
                        onClick={() => onCopy(detail.s3_uri)}
                        title={`Copy ${detail.s3_uri}`}
                        aria-label="Copy S3 URI"
                      >
                        <Copy className="w-3.5 h-3.5" />
                      </IconButton>
                      <Button
                        size="sm"
                        variant="danger"
                        onClick={() => void handleDeleteObject()}
                      >
                        <Trash2 className="w-3 h-3" />
                        <span>Delete</span>
                      </Button>
                    </div>
                  )}
                </>
              }
              detailBody={renderObjectInspector()}
            />
          </div>
        ) : activeTab === "buckets" ? (
          <ResourceTable
            title="Buckets"
            filter={bucketFilter}
            filterPlaceholder="Filter buckets..."
            onFilterChange={setBucketFilter}
            summary={`${buckets.length} buckets · ${formatBytes(overview?.total_bytes ?? service.metrics.storage_bytes)}`}
            actions={
              <>
                <Button size="sm" onClick={() => void handleSeedDemo()}>
                  <Sparkles className="w-3.5 h-3.5" />
                  <span>Seed Demo</span>
                </Button>
                <Button size="sm" variant="primary" onClick={() => setNewBucketOpen(true)}>
                  <Plus className="w-3.5 h-3.5" />
                  <span>New Bucket</span>
                </Button>
              </>
            }
            columns={[
              {
                key: "name",
                header: "Bucket",
                render: (b) => (
                  <span className="font-semibold text-ink">{b.name}</span>
                ),
              },
              {
                key: "objects",
                header: "Objects",
                width: "110px",
                align: "right",
                render: (b) => b.object_count.toLocaleString(),
              },
              {
                key: "size",
                header: "Total Size",
                width: "120px",
                align: "right",
                render: (b) => formatBytes(b.total_bytes),
              },
              {
                key: "cors",
                header: "CORS",
                width: "90px",
                render: (b) => (
                  <span
                    className={`text-[10.5px] px-1.5 py-0.5 rounded-[5px] ${
                      b.has_cors
                        ? "bg-ok-soft text-ok"
                        : "bg-subtle text-faint"
                    }`}
                  >
                    {b.has_cors ? "Custom" : "Default"}
                  </span>
                ),
              },
              {
                key: "created",
                header: "Created",
                width: "180px",
                render: (b) => (
                  <span className="text-muted text-[11.5px]">
                    {formatTimestamp(b.created_at)}
                  </span>
                ),
              },
              {
                key: "actions",
                header: "Actions",
                width: "160px",
                align: "right",
                render: (b) => (
                  <div
                    className="inline-flex items-center justify-end gap-1.5"
                    onClick={(e) => e.stopPropagation()}
                  >
                    <Button
                      size="xs"
                      onClick={() => {
                        setSelectedBucket(b.name);
                        setPrefix("");
                        setActiveTab("objects");
                      }}
                    >
                      Browse
                    </Button>
                    <Button
                      size="xs"
                      variant="danger"
                      onClick={() => openDeleteBucketModal(b)}
                    >
                      Delete
                    </Button>
                  </div>
                ),
              },
            ]}
            rows={filteredBuckets}
            rowKey={(b) => b.name}
            selectedKey={selectedBucket}
            onRowClick={(b) => {
              setSelectedBucket(b.name);
              setPrefix("");
              setActiveTab("objects");
            }}
            emptyText="No buckets yet. Click New Bucket or Seed Demo to get started."
          />
        ) : (
          <div className="flex-1 overflow-y-auto min-h-0">
            <div className="w-full max-w-[980px] mx-auto flex flex-col gap-4 pb-4">
              {/* Live Metrics */}
              <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Buckets</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {buckets.length.toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Total Objects</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {service.metrics.item_count.toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Storage Used</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {formatBytes(service.metrics.storage_bytes)}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">Throughput</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {Math.round(service.metrics.ops_per_sec).toLocaleString()}{" "}
                    <span className="text-[11.5px] font-normal text-muted">ops/s</span>
                  </div>
                </div>
              </div>

              {/* One-click Demo Seed Card */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
                <div>
                  <div className="text-[13.5px] font-semibold text-ink">Demo Workspace Data</div>
                  <div className="text-[12px] text-muted mt-0.5">
                    Creates <code className="font-mono">demo-assets</code> and{" "}
                    <code className="font-mono">app-logs</code> buckets with JSON, Markdown, SVG,
                    PNG, YAML, and NDJSON objects.
                  </div>
                </div>
                <div className="flex items-center gap-2">
                  <Button size="sm" variant="primary" disabled={!running} onClick={() => void handleSeedDemo()}>
                    <Sparkles className="w-3.5 h-3.5" />
                    <span>Seed Demo Bucket</span>
                  </Button>
                </div>
              </div>

              {/* Credentials & Runtime Properties */}
              <KeyValueTable
                keyHeader="S3 Connection & Runtime"
                valueHeader="Value"
                rows={[
                  {
                    key: "Endpoint URL",
                    value: (
                      <div className="flex items-center justify-between gap-2">
                        <span>{endpoint}</span>
                        <Button size="xs" variant="subtle" onClick={() => onCopy(endpoint)}>
                          <Copy className="w-3 h-3" />
                          <span>Copy</span>
                        </Button>
                      </div>
                    ),
                  },
                  { key: "Region", value: region },
                  {
                    key: "Access Key ID",
                    value: (
                      <div className="flex items-center justify-between gap-2">
                        <span>{accessKey}</span>
                        <Button size="xs" variant="subtle" onClick={() => onCopy(accessKey)}>
                          <Copy className="w-3 h-3" />
                          <span>Copy</span>
                        </Button>
                      </div>
                    ),
                  },
                  {
                    key: "Secret Access Key",
                    value: (
                      <div className="flex items-center justify-between gap-2">
                        <span>{showSecret ? secretKey : "••••••••••••••••"}</span>
                        <div className="flex items-center gap-1">
                          <IconButton
                            subtle
                            onClick={() => setShowSecret((v) => !v)}
                            title={showSecret ? "Hide secret" : "Reveal secret"}
                            aria-label={showSecret ? "Hide secret" : "Reveal secret"}
                          >
                            {showSecret ? (
                              <EyeOff className="w-3.5 h-3.5" />
                            ) : (
                              <Eye className="w-3.5 h-3.5" />
                            )}
                          </IconButton>
                          <Button size="xs" variant="subtle" onClick={() => onCopy(secretKey)}>
                            <Copy className="w-3 h-3" />
                            <span>Copy</span>
                          </Button>
                        </div>
                      </div>
                    ),
                  },
                  {
                    key: "SigV4 Auth Enforcement",
                    value: requireAuth
                      ? "Strict (SigV4 header or presigned URL required)"
                      : "Permissive (accepts both signed & unsigned local requests)",
                  },
                  {
                    key: "Active Multipart Uploads",
                    value: String(overview?.active_uploads ?? 0),
                  },
                  { key: "Engine", value: service.meta.engine },
                  { key: "Data Directory", value: service.data_dir || "-" },
                  { key: "Uptime", value: formatDuration(service.metrics.uptime_seconds || 0) },
                ]}
              />

              {/* SDK & CLI Snippets */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
                <div className="flex items-center justify-between gap-2 flex-wrap">
                  <div className="text-[13.5px] font-semibold text-ink">
                    Quick Start Snippets
                  </div>
                  <div
                    role="tablist"
                    className="inline-flex items-center gap-1 p-0.5 rounded-[7px] bg-sidebar border border-line"
                  >
                    {(["aws", "mc", "go", "python"] as SnippetKind[]).map((kind) => (
                      <button
                        key={kind}
                        type="button"
                        role="tab"
                        aria-selected={snippetKind === kind}
                        onClick={() => setSnippetKind(kind)}
                        className={`px-2.5 h-6 rounded-[5px] text-[11.5px] cursor-pointer border-0 transition-colors ${
                          snippetKind === kind
                            ? "bg-surface text-ink font-semibold shadow-xs"
                            : "bg-transparent text-muted hover:text-ink"
                        }`}
                      >
                        {snippets[kind].label}
                      </button>
                    ))}
                  </div>
                </div>
                <JsonCodeBlock
                  label={snippets[snippetKind].label}
                  value={snippets[snippetKind].code}
                  onCopy={onCopy}
                />
              </div>
            </div>
          </div>
        )}
      </WorkbenchShell>

      {/* Upload Object SlideDrawer */}
      <SlideDrawer
        open={uploadOpen}
        title="Upload Object"
        subtitle={selectedBucket ? `s3://${selectedBucket}/${prefix}` : undefined}
        size="lg"
        onClose={() => setUploadOpen(false)}
        footer={
          <>
            <Button onClick={() => setUploadOpen(false)}>Cancel</Button>
            <Button
              type="submit"
              form="s3-upload-form"
              variant="primary"
              disabled={uploading}
            >
              {uploading ? "Uploading..." : "Upload Object"}
            </Button>
          </>
        }
      >
        <form
          id="s3-upload-form"
          onSubmit={(e) => void handleUploadSubmit(e)}
          className="flex flex-col gap-4"
        >
          <div className="inline-flex items-center gap-1 p-1 rounded-[8px] bg-sidebar border border-line self-start">
            <button
              type="button"
              onClick={() => setUploadMode("file")}
              className={`px-3 h-7 rounded-[6px] text-[12px] cursor-pointer border-0 transition-colors ${
                uploadMode === "file"
                  ? "bg-surface text-ink font-semibold shadow-xs"
                  : "bg-transparent text-muted hover:text-ink"
              }`}
            >
              File Picker / Drop
            </button>
            <button
              type="button"
              onClick={() => setUploadMode("text")}
              className={`px-3 h-7 rounded-[6px] text-[12px] cursor-pointer border-0 transition-colors ${
                uploadMode === "text"
                  ? "bg-surface text-ink font-semibold shadow-xs"
                  : "bg-transparent text-muted hover:text-ink"
              }`}
            >
              Paste Text / JSON
            </button>
          </div>

          {uploadMode === "file" ? (
            <div
              onDragOver={(e) => {
                e.preventDefault();
                setUploadDragOver(true);
              }}
              onDragLeave={() => setUploadDragOver(false)}
              onDrop={(e) => {
                e.preventDefault();
                setUploadDragOver(false);
                const file = e.dataTransfer.files?.[0];
                if (file) applyPickedFile(file);
              }}
              onClick={() => fileInputRef.current?.click()}
              className={`border border-dashed rounded-[10px] px-4 py-7 text-center cursor-pointer transition-colors ${
                uploadDragOver
                  ? "border-accent bg-hover"
                  : "border-line-strong bg-code hover:bg-hover"
              }`}
            >
              <input
                ref={fileInputRef}
                type="file"
                className="hidden"
                onChange={(e) => {
                  const file = e.target.files?.[0];
                  if (file) applyPickedFile(file);
                }}
              />
              <Upload className="w-5 h-5 mx-auto text-muted mb-2" />
              {uploadFile ? (
                <div className="flex flex-col gap-0.5">
                  <span className="text-[13px] font-semibold text-ink font-mono">
                    {uploadFile.name}
                  </span>
                  <span className="text-[11.5px] text-muted font-mono">
                    {formatBytes(uploadFile.size)} · {uploadFile.type || "binary"} (click to
                    replace)
                  </span>
                </div>
              ) : (
                <div className="flex flex-col gap-0.5">
                  <span className="text-[13px] font-medium text-ink">
                    Drop a file here or click to browse
                  </span>
                  <span className="text-[11.5px] text-muted">
                    Images, JSON, logs, archives, or any binary file
                  </span>
                </div>
              )}
            </div>
          ) : (
            <label className="flex flex-col gap-1">
              <span className="text-[12px] font-medium text-muted">Payload (UTF-8 / JSON)</span>
              <textarea
                rows={8}
                value={uploadText}
                onChange={(e) => setUploadText(e.target.value)}
                placeholder='{"hello": "midbox"}'
                className="field-input font-mono leading-relaxed"
              />
            </label>
          )}

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Object Key Path</span>
            <input
              type="text"
              required
              value={uploadKey}
              onChange={(e) => setUploadKey(e.target.value)}
              placeholder="folder/config.json"
              className="field-input font-mono"
            />
          </label>

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Content-Type</span>
            <input
              type="text"
              value={uploadContentType}
              onChange={(e) => setUploadContentType(e.target.value)}
              placeholder="application/json"
              className="field-input font-mono"
            />
          </label>

          <div className="flex flex-col gap-2">
            <div className="flex items-center justify-between">
              <span className="text-[12px] font-medium text-muted">
                Custom Metadata (x-amz-meta-*)
              </span>
              <Button
                size="xs"
                onClick={() =>
                  setUploadMetaRows((prev) => [
                    ...prev,
                    { id: Date.now() + Math.random(), key: "", value: "" },
                  ])
                }
              >
                <Plus className="w-3 h-3" />
                <span>Add Header</span>
              </Button>
            </div>
            {uploadMetaRows.length > 0 && (
              <div className="flex flex-col gap-1.5">
                {uploadMetaRows.map((row) => (
                  <div key={row.id} className="flex items-center gap-1.5">
                    <input
                      type="text"
                      placeholder="owner"
                      value={row.key}
                      onChange={(e) =>
                        setUploadMetaRows((prev) =>
                          prev.map((r) =>
                            r.id === row.id ? { ...r, key: e.target.value } : r,
                          ),
                        )
                      }
                      className="field-input font-mono flex-1 text-[12px]"
                    />
                    <input
                      type="text"
                      placeholder="value"
                      value={row.value}
                      onChange={(e) =>
                        setUploadMetaRows((prev) =>
                          prev.map((r) =>
                            r.id === row.id ? { ...r, value: e.target.value } : r,
                          ),
                        )
                      }
                      className="field-input font-mono flex-1 text-[12px]"
                    />
                    <IconButton
                      subtle
                      onClick={() =>
                        setUploadMetaRows((prev) => prev.filter((r) => r.id !== row.id))
                      }
                      aria-label="Remove metadata row"
                    >
                      <Trash2 className="w-3.5 h-3.5" />
                    </IconButton>
                  </div>
                ))}
              </div>
            )}
          </div>
        </form>
      </SlideDrawer>

      {/* New Bucket SlideDrawer */}
      <SlideDrawer
        open={newBucketOpen}
        title="New Bucket"
        subtitle={endpoint}
        size="sm"
        onClose={() => {
          setNewBucketOpen(false);
          setBucketError(null);
        }}
        footer={
          <>
            <Button
              onClick={() => {
                setNewBucketOpen(false);
                setBucketError(null);
              }}
            >
              Cancel
            </Button>
            <Button
              type="submit"
              form="s3-new-bucket-form"
              variant="primary"
              disabled={creatingBucket}
            >
              {creatingBucket ? "Creating..." : "Create Bucket"}
            </Button>
          </>
        }
      >
        <form
          id="s3-new-bucket-form"
          onSubmit={(e) => void handleCreateBucket(e)}
          className="flex flex-col gap-3"
        >
          {bucketError && (
            <div
              role="alert"
              className="text-[12px] text-err bg-err-soft border border-err/25 px-3 py-2 rounded-[8px] break-words"
            >
              {bucketError}
            </div>
          )}
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">Bucket Name</span>
            <input
              autoFocus
              type="text"
              required
              value={newBucketName}
              onChange={(e) => {
                setNewBucketName(e.target.value);
                setBucketError(null);
              }}
              placeholder="my-app-assets"
              className={`field-input font-mono ${bucketError ? "!border-err" : ""}`}
            />
          </label>
          <p className="m-0 text-[12px] text-muted leading-relaxed">
            3–63 characters, lowercase letters, digits, hyphens (<code className="font-mono">-</code>
            ), or dots (<code className="font-mono">.</code>). Must start and end with a letter or
            digit.
          </p>
        </form>
      </SlideDrawer>

      {/* Delete Bucket Confirmation Modal */}
      <Modal
        open={deleteTarget !== null}
        title="Delete Bucket"
        onClose={() => setDeleteTarget(null)}
      >
        {deleteTarget && (
          <div className="px-[18px] py-4 flex flex-col gap-4">
            <p className="m-0 text-[13px] text-muted leading-relaxed">
              Delete bucket <strong className="font-mono text-ink">{deleteTarget.name}</strong> (
              {deleteTarget.object_count.toLocaleString()} objects,{" "}
              {formatBytes(deleteTarget.total_bytes)})?
            </p>
            {deleteTarget.object_count > 0 && (
              <label className="flex items-start gap-2.5 px-3 py-2.5 rounded-[8px] bg-err-soft text-err text-[12.5px] cursor-pointer">
                <input
                  type="checkbox"
                  checked={forceDelete}
                  onChange={(e) => setForceDelete(e.target.checked)}
                  className="mt-0.5"
                />
                <span>
                  Force delete all {deleteTarget.object_count.toLocaleString()} objects inside this
                  bucket permanently.
                </span>
              </label>
            )}
            <div className="flex items-center justify-end gap-2">
              <Button onClick={() => setDeleteTarget(null)}>Cancel</Button>
              <Button
                variant="danger"
                disabled={deletingBucket || (deleteTarget.object_count > 0 && !forceDelete)}
                onClick={() => void handleConfirmDeleteBucket()}
              >
                {deletingBucket ? "Deleting..." : "Delete Bucket"}
              </Button>
            </div>
          </div>
        )}
      </Modal>
    </>
  );
}
