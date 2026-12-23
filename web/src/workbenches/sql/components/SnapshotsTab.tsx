import { useEffect, useState } from "react";
import {
  Camera,
  CheckCircle2,
  Info,
  Layers,
  Loader2,
  RefreshCw,
  RotateCcw,
  ShieldCheck,
  X,
} from "lucide-react";
import { Button, EmptyState, IconButton, Modal } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";
import type { SqlDialect } from "../dialect";
import type {
  SqlInspectFn,
  SqlOverview,
  SqlRuntimeStatusResult,
  SqlSnapshotApplyResult,
  SqlSnapshotCreateResult,
  SqlSnapshotEntry,
} from "../types";
import { isValidSnapshotName } from "../utils";
import { SnapshotCard } from "./SnapshotCard";

interface SnapshotsTabProps {
  dialect: SqlDialect;
  running: boolean;
  scopeKey: string;
  overview: SqlOverview | null;
  runtimeStatus: SqlRuntimeStatusResult | null;
  activeSnapshot: string;
  snapshots: SqlSnapshotEntry[];
  loading: boolean;
  inspect: SqlInspectFn;
  onRefreshSnapshots: () => Promise<void>;
  onAfterSnapshotCreate: () => Promise<void>;
  onAfterSnapshotApply: () => Promise<void>;
  onAfterSnapshotDelete: () => Promise<void>;
  onToast: (msg: string, isError?: boolean) => void;
}

interface RestoredNotice {
  name: string;
  durationMs: number;
  backupName?: string;
}

export function SnapshotsTab({
  dialect,
  running,
  scopeKey,
  overview,
  runtimeStatus,
  activeSnapshot,
  snapshots,
  loading,
  inspect,
  onRefreshSnapshots,
  onAfterSnapshotCreate,
  onAfterSnapshotApply,
  onAfterSnapshotDelete,
  onToast,
}: SnapshotsTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(sqlMessages);

  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [overwrite, setOverwrite] = useState(false);
  const [creating, setCreating] = useState(false);

  const [confirmApplyName, setConfirmApplyName] = useState<string | null>(null);
  const [applyingName, setApplyingName] = useState<string | null>(null);
  const [confirmDeleteName, setConfirmDeleteName] = useState<string | null>(null);
  const [deletingName, setDeletingName] = useState<string | null>(null);
  const [confirmResetClean, setConfirmResetClean] = useState(false);
  const [restoredNotice, setRestoredNotice] = useState<RestoredNotice | null>(null);

  useEffect(() => {
    if (!running) {
      setConfirmApplyName(null);
      setConfirmResetClean(false);
    }
  }, [running]);

  useEffect(() => {
    setRestoredNotice(null);
    setConfirmApplyName(null);
    setConfirmResetClean(false);
    setConfirmDeleteName(null);
  }, [scopeKey]);

  const trimmedName = name.trim();
  const nameValid = trimmedName.length > 0 && isValidSnapshotName(trimmedName);
  const busy = Boolean(creating || applyingName || deletingName);

  const cleanBaseline = snapshots.find((s) => s.name === "clean");
  const userSnapshots = snapshots.filter((s) => !s.system && s.name !== "_last");

  const handleCreate = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!running || !nameValid || busy) return;
    setCreating(true);
    try {
      const res = await inspect<SqlSnapshotCreateResult>("snapshots.create", {
        name: trimmedName,
        description: description.trim() || undefined,
        overwrite,
      });
      onToast(
        wt("toast.snapCreated", {
          name: res.snapshot?.name || trimmedName,
          ms: res.duration_ms ?? 0,
        }),
      );
      setName("");
      setDescription("");
      setOverwrite(false);
      await onAfterSnapshotCreate();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setCreating(false);
    }
  };

  const handleApply = async (targetName: string) => {
    if (!running || busy) return;
    setApplyingName(targetName);
    setConfirmApplyName(null);
    setConfirmResetClean(false);
    try {
      const res = await inspect<SqlSnapshotApplyResult>("snapshots.apply", {
        name: targetName,
      });
      const durationMs = res.duration_ms ?? 0;
      const appliedName = res.active_snapshot || res.snapshot?.name || targetName;
      setRestoredNotice({
        name: appliedName,
        durationMs,
        backupName: res.backup_name,
      });
      onToast(
        res.backup_name
          ? wt("toast.snapAppliedBackup", {
              name: appliedName,
              ms: durationMs,
              backup: res.backup_name,
            })
          : wt("toast.snapApplied", { name: appliedName, ms: durationMs }),
      );
      await onAfterSnapshotApply();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setApplyingName(null);
    }
  };

  const handleDelete = async (targetName: string) => {
    if (busy) return;
    setDeletingName(targetName);
    try {
      await inspect("snapshots.delete", { name: targetName });
      setConfirmDeleteName(null);
      onToast(wt("toast.snapDeleted", { name: targetName }));
      await onAfterSnapshotDelete();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setDeletingName(null);
    }
  };

  const versionLabel = dialect.formatVersion(
    overview?.version || runtimeStatus?.resolved?.version || runtimeStatus?.version,
  );
  const runtimeSource =
    overview?.runtime_source || runtimeStatus?.resolved?.source || "";

  return (
    <div className="flex-1 overflow-y-auto min-h-0">
      <div className="w-full max-w-[1040px] mx-auto flex flex-col gap-3.5 pb-4">
        {/* Hero Header & Summary Metrics */}
        <section className="bg-surface border border-line rounded-[12px] shadow-xs overflow-hidden">
          <div className="px-4 py-3.5 border-b border-line bg-subtle flex items-center justify-between gap-3 flex-wrap">
            <div className="flex items-center gap-2.5 min-w-0">
              <div className="w-8 h-8 rounded-[8px] bg-surface border border-line grid place-items-center text-ink shrink-0">
                <Layers className="w-4 h-4" />
              </div>
              <div className="min-w-0">
                <h2 className="m-0 text-[14px] font-semibold tracking-[-0.015em] text-ink">
                  {wt("snap.heroTitle")}
                </h2>
                <p className="m-0 text-[12px] text-muted">
                  {wt("snap.heroDesc", { engine: dialect.displayName })}
                </p>
              </div>
            </div>

            <div className="flex items-center gap-2 shrink-0">
              {cleanBaseline &&
                (confirmResetClean && running ? (
                  <div className="inline-flex items-center gap-1.5 px-2 py-1 rounded-[7px] bg-warn-soft border border-line">
                    <span className="text-[11.5px] font-medium text-warn">
                      {wt("snap.resetConfirm")}
                    </span>
                    <Button
                      size="xs"
                      variant="primary"
                      disabled={!running || busy}
                      onClick={() => void handleApply(cleanBaseline.name)}
                    >
                      {wt("snap.confirmApply")}
                    </Button>
                    <Button
                      size="xs"
                      variant="subtle"
                      onClick={() => setConfirmResetClean(false)}
                    >
                      {t("common.cancel")}
                    </Button>
                  </div>
                ) : (
                  <Button
                    size="sm"
                    disabled={!running || busy}
                    title={!running ? wt("snap.requiresRunning") : undefined}
                    onClick={() => setConfirmResetClean(true)}
                  >
                    <RotateCcw className="w-3.5 h-3.5" />
                    <span>{wt("snap.resetToClean")}</span>
                  </Button>
                ))}
              <IconButton
                subtle
                disabled={loading || busy}
                onClick={() => void onRefreshSnapshots()}
                title={t("common.refresh")}
                aria-label={t("common.refresh")}
              >
                <RefreshCw className={`w-3.5 h-3.5 ${loading ? "animate-spin" : ""}`} />
              </IconButton>
            </div>
          </div>

          <div className="grid grid-cols-2 lg:grid-cols-4 divide-y lg:divide-y-0 lg:divide-x divide-line">
            <div className="px-4 py-3 flex flex-col gap-0.5">
              <span className="text-[11px] font-medium text-faint">
                {wt("snap.statActive")}
              </span>
              <span className="font-mono text-[13.5px] font-semibold text-ink truncate">
                {activeSnapshot || wt("top.noActiveSnapshot")}
              </span>
            </div>
            <div className="px-4 py-3 flex flex-col gap-0.5">
              <span className="text-[11px] font-medium text-faint">
                {wt("snap.statTotal")}
              </span>
              <span className="font-mono text-[13.5px] font-semibold text-ink tnum">
                {snapshots.length}
              </span>
            </div>
            <div
              className="px-4 py-3 flex flex-col gap-0.5"
              title={overview?.bin_dir || runtimeStatus?.resolved?.bin_dir || undefined}
            >
              <span className="text-[11px] font-medium text-faint">
                {wt("snap.statRuntime", { engine: dialect.displayName })}
              </span>
              <span className="font-mono text-[13px] font-semibold text-ink truncate">
                {versionLabel}
                {runtimeSource ? (
                  <span className="text-[11px] font-normal text-muted ml-1.5">
                    ({runtimeSource})
                  </span>
                ) : null}
              </span>
            </div>
            <div className="px-4 py-3 flex flex-col gap-0.5">
              <span className="text-[11px] font-medium text-faint">
                {wt("snap.statBaseline")}
              </span>
              <span className="inline-flex items-center gap-1.5 text-[12.5px] font-medium">
                {cleanBaseline ? (
                  <>
                    <ShieldCheck className="w-3.5 h-3.5 text-ok shrink-0" />
                    <span className="text-ok">{wt("snap.baselineReady")}</span>
                  </>
                ) : (
                  <span className="text-muted">{wt("snap.baselineMissing")}</span>
                )}
              </span>
            </div>
          </div>
        </section>

        {/* Offline Notice Banner */}
        {!running && (
          <div
            role="status"
            className="px-3.5 py-2.5 rounded-[10px] bg-subtle border border-line flex items-center gap-2.5 text-[12px] text-muted"
          >
            <Info className="w-4 h-4 text-ink shrink-0" />
            <span>{wt("snap.offlineBanner", { engine: dialect.displayName })}</span>
          </div>
        )}

        {/* Restore Confirmation Banner */}
        {restoredNotice && (
          <div
            role="status"
            className="px-4 py-3 rounded-[10px] bg-ok-soft border border-ok/25 flex items-start justify-between gap-3"
          >
            <div className="flex items-start gap-2.5 min-w-0">
              <CheckCircle2 className="w-4 h-4 text-ok shrink-0 mt-0.5" />
              <div className="min-w-0">
                <div className="text-[13px] font-semibold text-ok tnum">
                  {wt("snap.restoredBanner", {
                    name: restoredNotice.name,
                    ms: restoredNotice.durationMs,
                  })}
                </div>
                {restoredNotice.backupName && (
                  <div className="text-[12px] text-ink/80 mt-0.5">
                    {wt("snap.restoredBackupNote", {
                      backup: restoredNotice.backupName,
                    })}
                  </div>
                )}
              </div>
            </div>
            <IconButton
              subtle
              onClick={() => setRestoredNotice(null)}
              title={wt("snap.dismiss")}
              aria-label={wt("snap.dismiss")}
            >
              <X className="w-3.5 h-3.5" />
            </IconButton>
          </div>
        )}

        {/* Create Snapshot Form */}
        <section className="bg-surface border border-line rounded-[12px] shadow-xs p-4">
          <div className="flex items-center justify-between gap-2 mb-3 flex-wrap">
            <div className="flex items-center gap-1.5 text-[12.5px] font-semibold text-ink">
              <Camera className="w-3.5 h-3.5 text-muted" />
              <span>{wt("snap.createTitle")}</span>
            </div>
            {!running && (
              <span className="text-[11.5px] text-faint">{wt("snap.requiresRunning")}</span>
            )}
          </div>
          <form onSubmit={(e) => void handleCreate(e)} className="flex flex-col gap-2.5">
            <div className="flex flex-col sm:flex-row items-stretch sm:items-center gap-2">
              <input
                type="text"
                value={name}
                onChange={(e) => setName(e.target.value)}
                placeholder={wt("snap.namePlaceholder")}
                disabled={!running || busy}
                className="field-input font-mono sm:w-[260px] shrink-0 text-[12.5px]"
              />
              <input
                type="text"
                value={description}
                onChange={(e) => setDescription(e.target.value)}
                placeholder={wt("snap.descPlaceholder")}
                disabled={!running || busy}
                className="field-input flex-1 min-w-0 text-[12.5px]"
              />
              <Button
                type="submit"
                variant="primary"
                disabled={!running || !nameValid || busy}
                title={!running ? wt("snap.requiresRunning") : undefined}
                className="shrink-0"
              >
                {creating ? (
                  <Loader2 className="w-3.5 h-3.5 animate-spin" />
                ) : (
                  <Camera className="w-3.5 h-3.5" />
                )}
                <span>{creating ? wt("snap.creating") : wt("snap.createBtn")}</span>
              </Button>
            </div>
            <div className="flex items-center justify-between gap-2 flex-wrap">
              <label className="inline-flex items-center gap-2 text-[12px] text-muted cursor-pointer select-none">
                <input
                  type="checkbox"
                  checked={overwrite}
                  onChange={(e) => setOverwrite(e.target.checked)}
                  disabled={!running || busy}
                  className="accent-[var(--accent)]"
                />
                <span>{wt("snap.overwriteLabel")}</span>
              </label>
              {trimmedName.length > 0 && !nameValid && (
                <span className="text-[11.5px] text-err">{wt("snap.nameInvalid")}</span>
              )}
            </div>
          </form>
        </section>

        {/* Snapshots List */}
        <section className="bg-surface border border-line rounded-[12px] shadow-xs overflow-hidden">
          <div className="flex items-center justify-between gap-2 px-4 py-2.5 border-b border-line bg-subtle">
            <span className="text-[12.5px] font-semibold text-ink">
              {wt("snap.listTitle")}
            </span>
            <span className="text-[11.5px] font-mono text-faint tnum">
              {wt("snap.listCount", { count: snapshots.length })}
            </span>
          </div>

          {snapshots.length === 0 ? (
            <EmptyState
              icon={<Layers className="w-4 h-4" />}
              title={wt("snap.emptyTitle")}
              description={wt("snap.emptyDesc")}
            />
          ) : (
            <div className="divide-y divide-line">
              {snapshots.map((snap) => (
                <SnapshotCard
                  key={snap.name}
                  snap={snap}
                  running={running}
                  isActive={Boolean(snap.active || snap.name === activeSnapshot)}
                  busy={busy}
                  isApplying={applyingName === snap.name}
                  isDeleting={deletingName === snap.name}
                  confirmingApply={confirmApplyName === snap.name}
                  onStartConfirmApply={() => {
                    setConfirmDeleteName(null);
                    setConfirmApplyName(snap.name);
                  }}
                  onCancelConfirmApply={() => setConfirmApplyName(null)}
                  onConfirmApply={() => void handleApply(snap.name)}
                  onRequestDelete={() => {
                    setConfirmApplyName(null);
                    setConfirmDeleteName(snap.name);
                  }}
                />
              ))}
            </div>
          )}

          {snapshots.length > 0 && userSnapshots.length === 0 && (
            <div className="px-4 py-2.5 border-t border-line bg-subtle text-[12px] text-muted">
              {wt("snap.onlyBaselineHint")}
            </div>
          )}
        </section>
      </div>

      <Modal
        open={Boolean(confirmDeleteName)}
        title={wt("snap.deleteModalTitle")}
        onClose={() => {
          if (!deletingName) setConfirmDeleteName(null);
        }}
      >
        <div className="p-[18px] flex flex-col gap-4">
          <p className="m-0 text-[13px] text-muted leading-relaxed">
            {confirmDeleteName ? wt("snap.deleteModalPrompt", { name: confirmDeleteName }) : ""}
          </p>
          <div className="flex items-center justify-end gap-2">
            <Button
              onClick={() => setConfirmDeleteName(null)}
              disabled={Boolean(deletingName)}
            >
              {t("common.cancel")}
            </Button>
            <Button
              variant="danger"
              disabled={Boolean(deletingName) || !confirmDeleteName}
              onClick={() => {
                if (confirmDeleteName) void handleDelete(confirmDeleteName);
              }}
            >
              {deletingName ? wt("snap.deleting") : wt("snap.confirmDelete")}
            </Button>
          </div>
        </div>
      </Modal>
    </div>
  );
}
