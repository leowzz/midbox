import {
  Check,
  Clock,
  HardDrive,
  Loader2,
  RotateCcw,
  ShieldCheck,
  Trash2,
  Zap,
} from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, IconButton } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";
import type { SqlSnapshotEntry } from "../types";
import { formatExactTime, formatSnapshotTime } from "../utils";

interface SnapshotCardProps {
  snap: SqlSnapshotEntry;
  isActive: boolean;
  busy: boolean;
  isApplying: boolean;
  isDeleting: boolean;
  confirmingApply: boolean;
  confirmingDelete: boolean;
  onStartConfirmApply: () => void;
  onCancelConfirmApply: () => void;
  onConfirmApply: () => void;
  onStartConfirmDelete: () => void;
  onCancelConfirmDelete: () => void;
  onConfirmDelete: () => void;
}

export function SnapshotCard({
  snap,
  isActive,
  busy,
  isApplying,
  isDeleting,
  confirmingApply,
  confirmingDelete,
  onStartConfirmApply,
  onCancelConfirmApply,
  onConfirmApply,
  onStartConfirmDelete,
  onCancelConfirmDelete,
  onConfirmDelete,
}: SnapshotCardProps) {
  const { t, locale } = useI18n();
  const wt = useScopedT(sqlMessages);

  const isClean = snap.name === "clean";
  const isAutoBackup = snap.name === "_last";
  const isCow = snap.clone_mode?.toLowerCase() === "cow";

  return (
    <div
      className={`px-4 py-3.5 flex flex-col md:flex-row md:items-center justify-between gap-3 transition-colors ${
        isActive ? "bg-subtle/70" : "hover:bg-hover/40"
      }`}
    >
      <div className="flex flex-col gap-1 min-w-0">
        <div className="flex items-center gap-2 flex-wrap">
          <span className="font-mono text-[13.5px] font-semibold text-ink">
            {snap.name}
          </span>

          {isActive && (
            <span className="inline-flex items-center gap-1 text-[10.5px] font-semibold px-2 py-[2px] rounded-full bg-ok-soft text-ok">
              <Check className="w-3 h-3" />
              <span>{wt("snap.badgeActive")}</span>
            </span>
          )}

          {isClean && (
            <span className="inline-flex items-center gap-1 text-[10.5px] font-medium px-2 py-[2px] rounded-[5px] bg-subtle border border-line text-ink">
              <ShieldCheck className="w-3 h-3 text-muted" />
              <span>{wt("snap.badgeBaseline")}</span>
            </span>
          )}

          {snap.system && !isClean && (
            <span className="text-[10.5px] font-medium px-1.5 py-[2px] rounded-[5px] bg-subtle border border-line text-muted">
              {wt("snap.badgeSystem")}
            </span>
          )}

          {isAutoBackup && (
            <span className="text-[10.5px] font-medium px-1.5 py-[2px] rounded-[5px] bg-warn-soft text-warn">
              {wt("snap.badgeBackup")}
            </span>
          )}

          <span
            className={`inline-flex items-center gap-1 text-[10.5px] font-mono px-1.5 py-[2px] rounded-[5px] ${
              isCow
                ? "badge-string font-semibold"
                : "bg-subtle border border-line text-muted"
            }`}
          >
            {isCow && <Zap className="w-2.5 h-2.5" />}
            <span>{isCow ? wt("snap.badgeCow") : wt("snap.badgeCopy")}</span>
          </span>
        </div>

        {snap.description && (
          <p className="m-0 text-[12.5px] text-muted leading-snug">
            {snap.description}
          </p>
        )}

        <div className="flex items-center gap-3 flex-wrap text-[11.5px] font-mono text-faint tnum">
          <span className="inline-flex items-center gap-1">
            <HardDrive className="w-3 h-3" />
            {formatBytes(snap.size_bytes ?? 0)}
          </span>
          <span
            className="inline-flex items-center gap-1"
            title={formatExactTime(snap.created_at)}
          >
            <Clock className="w-3 h-3" />
            {formatSnapshotTime(snap.created_at, locale)}
          </span>
          {snap.version && <span>PG {snap.version}</span>}
        </div>
      </div>

      <div className="flex items-center gap-2 shrink-0 flex-wrap">
        {confirmingApply ? (
          <div className="flex items-center gap-1.5 px-2.5 py-1 rounded-[7px] bg-subtle border border-line-strong">
            <span className="text-[11px] text-muted hidden sm:inline">
              {wt("snap.applyHint")}
            </span>
            <Button size="xs" variant="primary" disabled={busy} onClick={onConfirmApply}>
              {wt("snap.confirmApply")}
            </Button>
            <Button size="xs" variant="subtle" onClick={onCancelConfirmApply}>
              {t("common.cancel")}
            </Button>
          </div>
        ) : (
          <Button
            size="sm"
            variant={isActive ? "default" : "primary"}
            disabled={busy}
            onClick={onStartConfirmApply}
          >
            {isApplying ? (
              <Loader2 className="w-3.5 h-3.5 animate-spin" />
            ) : (
              <RotateCcw className="w-3.5 h-3.5" />
            )}
            <span>{isApplying ? wt("snap.applying") : wt("snap.applyBtn")}</span>
          </Button>
        )}

        {!snap.system &&
          (confirmingDelete ? (
            <div className="flex items-center gap-1">
              <Button size="xs" variant="danger" disabled={busy} onClick={onConfirmDelete}>
                {wt("snap.confirmDelete")}
              </Button>
              <Button size="xs" variant="subtle" onClick={onCancelConfirmDelete}>
                {t("common.cancel")}
              </Button>
            </div>
          ) : (
            <IconButton
              subtle
              disabled={busy}
              onClick={onStartConfirmDelete}
              title={t("common.delete")}
              aria-label={t("common.delete")}
            >
              {isDeleting ? (
                <Loader2 className="w-3.5 h-3.5 animate-spin" />
              ) : (
                <Trash2 className="w-3.5 h-3.5 text-err" />
              )}
            </IconButton>
          ))}
      </div>
    </div>
  );
}
