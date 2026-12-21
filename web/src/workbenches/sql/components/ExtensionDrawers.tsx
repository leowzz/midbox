import { useEffect, useState } from "react";
import { Download, FolderInput, Loader2, Trash2 } from "lucide-react";
import { Button, Modal, SlideDrawer } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";

type InstallMode = "import" | "install";

interface ExtensionInstallDrawerProps {
  open: boolean;
  pgVersion: string;
  onClose: () => void;
  onImport: (params: { name?: string; from: string }) => Promise<void>;
  onInstall: (params: { name: string; url: string }) => Promise<void>;
}

export function ExtensionInstallDrawer({
  open,
  pgVersion,
  onClose,
  onImport,
  onInstall,
}: ExtensionInstallDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(sqlMessages);

  const [mode, setMode] = useState<InstallMode>("import");
  const [name, setName] = useState("");
  const [fromPath, setFromPath] = useState("");
  const [url, setUrl] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (open) {
      setError(null);
      setSubmitting(false);
    }
  }, [open]);

  const canSubmit =
    !submitting &&
    (mode === "import"
      ? fromPath.trim().length > 0
      : name.trim().length > 0 && url.trim().length > 0);

  const handleSubmit = async (e?: React.FormEvent) => {
    e?.preventDefault();
    if (!canSubmit) return;
    setSubmitting(true);
    setError(null);
    try {
      if (mode === "import") {
        await onImport({
          name: name.trim() || undefined,
          from: fromPath.trim(),
        });
      } else {
        await onInstall({
          name: name.trim(),
          url: url.trim(),
        });
      }
      setName("");
      setFromPath("");
      setUrl("");
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      onClose={onClose}
      title={wt("ext.drawerTitle")}
      subtitle={wt("ext.drawerSubtitle", { version: pgVersion })}
      size="sm"
      footer={
        <>
          <Button onClick={onClose} disabled={submitting}>
            {t("common.cancel")}
          </Button>
          <Button
            variant="primary"
            disabled={!canSubmit}
            onClick={() => void handleSubmit()}
          >
            {submitting ? (
              <Loader2 className="w-3.5 h-3.5 animate-spin" />
            ) : mode === "import" ? (
              <FolderInput className="w-3.5 h-3.5" />
            ) : (
              <Download className="w-3.5 h-3.5" />
            )}
            <span>
              {submitting
                ? wt("ext.submitting")
                : mode === "import"
                  ? wt("ext.submitImport")
                  : wt("ext.submitInstall")}
            </span>
          </Button>
        </>
      }
    >
      <form
        className="flex flex-col gap-4"
        onSubmit={(e) => void handleSubmit(e)}
      >
        <div className="inline-grid grid-cols-2 p-0.5 rounded-[7px] bg-subtle border border-line">
          <button
            type="button"
            onClick={() => {
              setMode("import");
              setError(null);
            }}
            className={`inline-flex items-center justify-center gap-1.5 h-8 rounded-[5px] text-[12px] font-medium transition-colors cursor-pointer ${
              mode === "import"
                ? "bg-surface text-ink shadow-xs"
                : "text-muted hover:text-ink"
            }`}
          >
            <FolderInput className="w-3.5 h-3.5" />
            <span>{wt("ext.modeImport")}</span>
          </button>
          <button
            type="button"
            onClick={() => {
              setMode("install");
              setError(null);
            }}
            className={`inline-flex items-center justify-center gap-1.5 h-8 rounded-[5px] text-[12px] font-medium transition-colors cursor-pointer ${
              mode === "install"
                ? "bg-surface text-ink shadow-xs"
                : "text-muted hover:text-ink"
            }`}
          >
            <Download className="w-3.5 h-3.5" />
            <span>{wt("ext.modeInstall")}</span>
          </button>
        </div>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-ink">
            {wt("ext.nameLabel")}
            {mode === "import" && (
              <span className="ml-1.5 font-normal text-faint">
                ({wt("ext.nameOptionalHint")})
              </span>
            )}
          </span>
          <input
            type="text"
            value={name}
            onChange={(e) => setName(e.target.value)}
            placeholder={wt("ext.namePlaceholder")}
            className="field-input font-mono text-[12.5px]"
            autoFocus={mode === "install"}
          />
        </label>

        {mode === "import" ? (
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-ink">
              {wt("ext.fromPathLabel")}
            </span>
            <input
              type="text"
              value={fromPath}
              onChange={(e) => setFromPath(e.target.value)}
              placeholder={wt("ext.fromPathPlaceholder")}
              className="field-input font-mono text-[12.5px]"
              autoFocus
            />
            <span className="text-[11px] text-faint">
              {wt("ext.fromPathHint")}
            </span>
          </label>
        ) : (
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-ink">
              {wt("ext.urlLabel")}
            </span>
            <input
              type="url"
              value={url}
              onChange={(e) => setUrl(e.target.value)}
              placeholder={wt("ext.urlPlaceholder")}
              className="field-input font-mono text-[12.5px]"
            />
            <span className="text-[11px] text-faint">{wt("ext.urlHint")}</span>
          </label>
        )}

        {error && (
          <div className="px-3 py-2 rounded-[6px] bg-err-bg border border-err-border text-err text-[12px] break-words">
            {error}
          </div>
        )}
      </form>
    </SlideDrawer>
  );
}

interface ExtensionDisableModalProps {
  name: string | null;
  database: string;
  onClose: () => void;
  onConfirm: (name: string, cascade: boolean) => Promise<void>;
}

export function ExtensionDisableModal({
  name,
  database,
  onClose,
  onConfirm,
}: ExtensionDisableModalProps) {
  const { t } = useI18n();
  const wt = useScopedT(sqlMessages);
  const [cascade, setCascade] = useState(false);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (name) {
      setCascade(false);
      setBusy(false);
    }
  }, [name]);

  const handleConfirm = async () => {
    if (!name || busy) return;
    setBusy(true);
    try {
      await onConfirm(name, cascade);
    } finally {
      setBusy(false);
    }
  };

  return (
    <Modal
      open={Boolean(name)}
      onClose={onClose}
      title={wt("ext.disableModalTitle")}
      maxWidth="max-w-md"
    >
      <div className="flex flex-col gap-3">
        <p className="text-[13px] text-ink leading-relaxed">
          {wt("ext.disableModalPrompt", {
            name: name ?? "",
            db: database,
          })}
        </p>
        <label className="flex items-start gap-2.5 p-2.5 rounded-[7px] bg-subtle border border-line cursor-pointer">
          <input
            type="checkbox"
            checked={cascade}
            onChange={(e) => setCascade(e.target.checked)}
            className="mt-0.5 accent-err"
          />
          <span className="flex flex-col gap-0.5">
            <span className="text-[12.5px] font-medium text-ink">
              {wt("ext.cascadeLabel")}
            </span>
            <span className="text-[11.5px] text-muted">
              {wt("ext.cascadeHint")}
            </span>
          </span>
        </label>
        <div className="flex items-center justify-end gap-2 pt-2">
          <Button onClick={onClose} disabled={busy}>
            {t("common.cancel")}
          </Button>
          <Button
            variant="danger"
            disabled={busy}
            onClick={() => void handleConfirm()}
          >
            {busy && <Loader2 className="w-3.5 h-3.5 animate-spin" />}
            <span>{busy ? wt("ext.disabling") : wt("ext.confirmDisable")}</span>
          </Button>
        </div>
      </div>
    </Modal>
  );
}

interface ExtensionRemoveOverlayModalProps {
  name: string | null;
  pgVersion: string;
  onClose: () => void;
  onConfirm: (name: string) => Promise<void>;
}

export function ExtensionRemoveOverlayModal({
  name,
  pgVersion,
  onClose,
  onConfirm,
}: ExtensionRemoveOverlayModalProps) {
  const { t } = useI18n();
  const wt = useScopedT(sqlMessages);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (name) setBusy(false);
  }, [name]);

  const handleConfirm = async () => {
    if (!name || busy) return;
    setBusy(true);
    try {
      await onConfirm(name);
    } finally {
      setBusy(false);
    }
  };

  return (
    <Modal
      open={Boolean(name)}
      onClose={onClose}
      title={wt("ext.removeModalTitle")}
      maxWidth="max-w-md"
    >
      <div className="flex flex-col gap-4">
        <p className="text-[13px] text-ink leading-relaxed">
          {wt("ext.removeModalPrompt", {
            name: name ?? "",
            version: pgVersion,
          })}
        </p>
        <div className="flex items-center justify-end gap-2">
          <Button onClick={onClose} disabled={busy}>
            {t("common.cancel")}
          </Button>
          <Button
            variant="danger"
            disabled={busy}
            onClick={() => void handleConfirm()}
          >
            {busy ? (
              <Loader2 className="w-3.5 h-3.5 animate-spin" />
            ) : (
              <Trash2 className="w-3.5 h-3.5" />
            )}
            <span>{busy ? wt("ext.removing") : wt("ext.confirmRemove")}</span>
          </Button>
        </div>
      </div>
    </Modal>
  );
}
