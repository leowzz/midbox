import { useEffect, useRef, useState } from "react";
import { Plus, Trash2, Upload } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, IconButton, Modal, SlideDrawer } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { s3Messages } from "@/i18n/workbenches/s3";
import type { MetaPair, S3BucketInfo } from "./types";
import { inferMimeFromName, readFileAsBase64 } from "./utils";

interface S3UploadDrawerProps {
  open: boolean;
  selectedBucket: string;
  prefix: string;
  onClose: () => void;
  onUpload: (payload: {
    key: string;
    content_type: string;
    body?: string;
    body_base64?: string;
    metadata: Record<string, string>;
  }) => Promise<void>;
  onToast: (msg: string, isError?: boolean) => void;
}

export function S3UploadDrawer({
  open,
  selectedBucket,
  prefix,
  onClose,
  onUpload,
  onToast,
}: S3UploadDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(s3Messages);

  const [uploadMode, setUploadMode] = useState<"file" | "text">("file");
  const [uploadKey, setUploadKey] = useState("");
  const [uploadContentType, setUploadContentType] = useState("application/json");
  const [uploadText, setUploadText] = useState("");
  const [uploadFile, setUploadFile] = useState<File | null>(null);
  const [uploadDragOver, setUploadDragOver] = useState(false);
  const [uploadMetaRows, setUploadMetaRows] = useState<MetaPair[]>([]);
  const [uploading, setUploading] = useState(false);
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const wasOpenRef = useRef(false);

  useEffect(() => {
    if (open && !wasOpenRef.current) {
      setUploadMode("file");
      setUploadKey(prefix);
      setUploadContentType("application/json");
      setUploadText("");
      setUploadFile(null);
      setUploadMetaRows([]);
    }
    wasOpenRef.current = open;
  }, [open, prefix]);

  const applyPickedFile = (file: File) => {
    setUploadFile(file);
    setUploadKey(`${prefix}${file.name}`);
    setUploadContentType(file.type || inferMimeFromName(file.name));
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!selectedBucket) return;
    const key = uploadKey.trim().replace(/^\/+/, "");
    if (!key) {
      onToast(wt("toast.objectKeyRequired"), true);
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
          onToast(wt("toast.chooseFile"), true);
          return;
        }
        const b64 = await readFileAsBase64(uploadFile, wt("err.readFileFailed"));
        await onUpload({
          key,
          content_type: uploadContentType.trim() || inferMimeFromName(key),
          body_base64: b64,
          metadata,
        });
      } else {
        await onUpload({
          key,
          content_type: uploadContentType.trim() || inferMimeFromName(key),
          body: uploadText,
          metadata,
        });
      }
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setUploading(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={wt("upload.title")}
      subtitle={selectedBucket ? `s3://${selectedBucket}/${prefix}` : undefined}
      size="lg"
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button
            type="submit"
            form="s3-upload-form"
            variant="primary"
            disabled={uploading}
          >
            {uploading ? wt("upload.uploading") : wt("btn.uploadObject")}
          </Button>
        </>
      }
    >
      <form
        id="s3-upload-form"
        onSubmit={(e) => void handleSubmit(e)}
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
            {wt("upload.modeFile")}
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
            {wt("upload.modeText")}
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
                  {wt("upload.fileSelectedMeta", {
                    size: formatBytes(uploadFile.size),
                    type: uploadFile.type || "binary",
                  })}
                </span>
              </div>
            ) : (
              <div className="flex flex-col gap-0.5">
                <span className="text-[13px] font-medium text-ink">
                  {wt("upload.dropTitle")}
                </span>
                <span className="text-[11.5px] text-muted">
                  {wt("upload.dropDesc")}
                </span>
              </div>
            )}
          </div>
        ) : (
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("upload.payloadLabel")}</span>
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
          <span className="text-[12px] font-medium text-muted">{wt("upload.keyPathLabel")}</span>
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
          <span className="text-[12px] font-medium text-muted">{wt("upload.contentTypeLabel")}</span>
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
              {wt("upload.customMetadataLabel")}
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
              <span>{wt("upload.addHeader")}</span>
            </Button>
          </div>
          {uploadMetaRows.length > 0 && (
            <div className="flex flex-col gap-1.5">
              {uploadMetaRows.map((row) => (
                <div key={row.id} className="flex items-center gap-1.5">
                  <input
                    type="text"
                    placeholder={wt("upload.metaKeyPlaceholder")}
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
                    placeholder={wt("upload.metaValPlaceholder")}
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
                    aria-label={wt("upload.removeMetaAria")}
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
  );
}

interface S3NewBucketDrawerProps {
  open: boolean;
  endpoint: string;
  onClose: () => void;
  onCreateBucket: (bucketName: string) => Promise<void>;
  onToast: (msg: string, isError?: boolean) => void;
}

export function S3NewBucketDrawer({
  open,
  endpoint,
  onClose,
  onCreateBucket,
  onToast,
}: S3NewBucketDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(s3Messages);

  const [newBucketName, setNewBucketName] = useState("");
  const [bucketError, setBucketError] = useState<string | null>(null);
  const [creatingBucket, setCreatingBucket] = useState(false);

  const handleClose = () => {
    setBucketError(null);
    onClose();
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const rawName = newBucketName.trim();
    if (!rawName) {
      setBucketError(wt("err.bucketNameRequired"));
      return;
    }
    if (!/^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/.test(rawName)) {
      setBucketError(wt("err.bucketNameInvalid"));
      return;
    }
    setBucketError(null);
    setCreatingBucket(true);
    try {
      await onCreateBucket(rawName);
      setNewBucketName("");
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      setBucketError(msg);
      onToast(msg, true);
    } finally {
      setCreatingBucket(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={wt("newBucket.title")}
      subtitle={endpoint}
      size="sm"
      onClose={handleClose}
      footer={
        <>
          <Button onClick={handleClose}>{t("common.cancel")}</Button>
          <Button
            type="submit"
            form="s3-new-bucket-form"
            variant="primary"
            disabled={creatingBucket}
          >
            {creatingBucket ? wt("newBucket.creating") : wt("newBucket.createBtn")}
          </Button>
        </>
      }
    >
      <form
        id="s3-new-bucket-form"
        onSubmit={(e) => void handleSubmit(e)}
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
          <span className="text-[12px] font-medium text-muted">{wt("newBucket.nameLabel")}</span>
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
          {wt("newBucket.hintPrefix")}
          <code className="font-mono">-</code>
          {wt("newBucket.hintMid")}
          <code className="font-mono">.</code>
          {wt("newBucket.hintSuffix")}
        </p>
      </form>
    </SlideDrawer>
  );
}

interface S3DeleteBucketModalProps {
  target: S3BucketInfo | null;
  onClose: () => void;
  onConfirmDelete: (target: S3BucketInfo, force: boolean) => Promise<void>;
}

export function S3DeleteBucketModal({
  target,
  onClose,
  onConfirmDelete,
}: S3DeleteBucketModalProps) {
  const { t } = useI18n();
  const wt = useScopedT(s3Messages);

  const [forceDelete, setForceDelete] = useState(false);
  const [deletingBucket, setDeletingBucket] = useState(false);

  useEffect(() => {
    if (target) {
      setForceDelete(target.object_count > 0);
    }
  }, [target]);

  const handleConfirm = async () => {
    if (!target) return;
    setDeletingBucket(true);
    try {
      await onConfirmDelete(target, forceDelete);
    } finally {
      setDeletingBucket(false);
    }
  };

  return (
    <Modal open={target !== null} title={wt("deleteBucket.title")} onClose={onClose}>
      {target && (
        <div className="px-[18px] py-4 flex flex-col gap-4">
          <p className="m-0 text-[13px] text-muted leading-relaxed">
            {wt("deleteBucket.promptPrefix")}
            <strong className="font-mono text-ink">{target.name}</strong>
            {wt("deleteBucket.promptSuffix", {
              count: target.object_count.toLocaleString(),
              size: formatBytes(target.total_bytes),
            })}
          </p>
          {target.object_count > 0 && (
            <label className="flex items-start gap-2.5 px-3 py-2.5 rounded-[8px] bg-err-soft text-err text-[12.5px] cursor-pointer">
              <input
                type="checkbox"
                checked={forceDelete}
                onChange={(e) => setForceDelete(e.target.checked)}
                className="mt-0.5"
              />
              <span>
                {wt("deleteBucket.forceLabel", {
                  count: target.object_count.toLocaleString(),
                })}
              </span>
            </label>
          )}
          <div className="flex items-center justify-end gap-2">
            <Button onClick={onClose}>{t("common.cancel")}</Button>
            <Button
              variant="danger"
              disabled={deletingBucket || (target.object_count > 0 && !forceDelete)}
              onClick={() => void handleConfirm()}
            >
              {deletingBucket ? t("common.deleting") : wt("deleteBucket.confirmBtn")}
            </Button>
          </div>
        </div>
      )}
    </Modal>
  );
}
