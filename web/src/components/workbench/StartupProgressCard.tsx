import { useState } from "react";
import {
  AlertTriangle,
  ArrowDownToLine,
  ChevronDown,
  ChevronRight,
  Copy,
  ExternalLink,
  FolderOpen,
  Gauge,
  Globe,
  Loader2,
  PackageOpen,
  Pause,
  Play,
  RotateCw,
  SlidersHorizontal,
  Terminal,
  X,
} from "lucide-react";
import { formatBytes, formatEta, formatSpeed } from "@/api/client";
import type { ServiceSnapshot, StartupAction, StartupProgress } from "@/api/types";
import { Button, IconButton } from "@/components/ui";
import { useScopedT } from "@/i18n";
import { startupMessages } from "@/i18n/messages/startup";

export interface StartupProgressCardProps {
  service: ServiceSnapshot;
  variant?: "panel" | "banner" | "mini";
  onCopy: (text: string) => void;
  onConfigure?: () => void;
  onStartupControl?: (type: string, action: StartupAction) => Promise<void>;
}

function resolvePhaseLabel(
  wt: (key: keyof typeof startupMessages.zh, params?: Record<string, string | number>) => string,
  phase: string,
): string {
  switch (phase) {
    case "connecting":
      return wt("phase.connecting");
    case "downloading":
      return wt("phase.downloading");
    case "paused":
      return wt("phase.paused");
    case "extracting":
      return wt("phase.extracting");
    case "initializing":
      return wt("phase.initializing");
    case "error":
      return wt("phase.error");
    default:
      return wt("phase.initializing");
  }
}

function getEffectiveProgress(service: ServiceSnapshot): StartupProgress | null {
  if (service.startup_progress) return service.startup_progress;
  if (service.state === "starting") {
    return {
      phase: "initializing",
      downloaded_bytes: 0,
      total_bytes: 0,
      percent: 0,
      speed_bytes_per_sec: 0,
      can_cancel: true,
    };
  }
  return null;
}

export function StartupProgressCard({
  service,
  variant = "panel",
  onCopy,
  onConfigure,
  onStartupControl,
}: StartupProgressCardProps) {
  const wt = useScopedT(startupMessages);
  const [busyAction, setBusyAction] = useState<StartupAction | null>(null);
  const [manualToggle, setManualToggle] = useState<boolean | null>(null);
  const prog = getEffectiveProgress(service);

  if (!prog) return null;

  const isActive =
    prog.phase === "connecting" ||
    prog.phase === "downloading" ||
    prog.phase === "extracting" ||
    prog.phase === "initializing";
  const isDownloading = prog.phase === "downloading";
  const isPaused = prog.phase === "paused";
  const isError = prog.phase === "error";
  const hasKnownTotal = prog.total_bytes > 0;
  const isIndeterminate =
    prog.phase === "connecting" ||
    prog.phase === "extracting" ||
    prog.phase === "initializing" ||
    (isDownloading && !hasKnownTotal);

  const clampedPercent = Math.max(0, Math.min(100, Number.isFinite(prog.percent) ? prog.percent : 0));
  const etaText = isDownloading ? formatEta(prog.eta_seconds) : "";
  const phaseLabel = resolvePhaseLabel(wt, prog.phase);

  const trigger = async (action: StartupAction) => {
    if (!onStartupControl || busyAction !== null) return;
    setBusyAction(action);
    try {
      await onStartupControl(service.meta.type, action);
    } finally {
      setBusyAction(null);
    }
  };

  const showPause = Boolean(onStartupControl && prog.can_pause && isActive);
  const showResume = Boolean(onStartupControl && isPaused && (prog.can_resume ?? true));
  const showRetry = Boolean(onStartupControl && isError && (prog.can_retry ?? true));
  const showCancel = Boolean(
    onStartupControl &&
      (prog.can_cancel || isActive || isPaused || (isError && prog.downloaded_bytes > 0)),
  );

  const barFillTone = isError
    ? "bg-err"
    : isPaused
      ? "bg-warn"
      : "bg-accent";

  const renderPhaseIcon = (sizeClass = "w-4 h-4") => {
    if (isError) return <AlertTriangle className={`${sizeClass} text-err shrink-0`} />;
    if (isPaused) return <Pause className={`${sizeClass} text-warn shrink-0`} />;
    if (prog.phase === "extracting") {
      return <PackageOpen className={`${sizeClass} text-ink animate-pulse shrink-0`} />;
    }
    if (isDownloading) {
      return (
        <span className="relative inline-flex items-center justify-center shrink-0">
          <Loader2 className={`${sizeClass} animate-spin text-ink`} />
        </span>
      );
    }
    return <Loader2 className={`${sizeClass} animate-spin text-warn shrink-0`} />;
  };

  const renderProgressBar = (heightClass = "h-2") => (
    <div
      className={`w-full ${heightClass} rounded-full bg-hover border border-line/70 overflow-hidden relative`}
      role="progressbar"
      aria-valuenow={isIndeterminate ? undefined : Math.round(clampedPercent)}
      aria-valuemin={0}
      aria-valuemax={100}
    >
      {isIndeterminate ? (
        <div className={`progress-indeterminate ${barFillTone} opacity-90`} />
      ) : (
        <div
          className={`h-full rounded-full relative overflow-hidden transition-[width] duration-300 ease-out ${barFillTone} ${
            isActive ? "progress-shimmer" : ""
          }`}
          style={{ width: `${Math.max(clampedPercent, prog.downloaded_bytes > 0 ? 2 : 0)}%` }}
        />
      )}
    </div>
  );

  const renderActions = (compact = false) => {
    if (!showPause && !showResume && !showRetry && !showCancel) return null;
    const btnSize = compact ? "xs" : "sm";
    return (
      <div className="flex items-center gap-1.5 shrink-0">
        {showPause && (
          <Button
            size={btnSize}
            disabled={busyAction !== null}
            onClick={() => void trigger("pause")}
          >
            {busyAction === "pause" ? (
              <Loader2 className="w-3 h-3 animate-spin" />
            ) : (
              <Pause className="w-3 h-3" />
            )}
            <span>{busyAction === "pause" ? wt("action.pausing") : wt("action.pause")}</span>
          </Button>
        )}
        {showResume && (
          <Button
            size={btnSize}
            variant="primary"
            disabled={busyAction !== null}
            onClick={() => void trigger("resume")}
          >
            {busyAction === "resume" ? (
              <Loader2 className="w-3 h-3 animate-spin" />
            ) : (
              <Play className="w-3 h-3 fill-current" />
            )}
            <span>{busyAction === "resume" ? wt("action.resuming") : wt("action.resume")}</span>
          </Button>
        )}
        {showRetry && (
          <Button
            size={btnSize}
            variant="primary"
            disabled={busyAction !== null}
            onClick={() => void trigger("retry")}
          >
            <RotateCw className={`w-3 h-3 ${busyAction === "retry" ? "animate-spin" : ""}`} />
            <span>{busyAction === "retry" ? wt("action.retrying") : wt("action.retry")}</span>
          </Button>
        )}
        {showCancel && (
          <Button
            size={btnSize}
            variant="danger"
            disabled={busyAction !== null}
            onClick={() => void trigger("cancel")}
          >
            {busyAction === "cancel" ? (
              <Loader2 className="w-3 h-3 animate-spin" />
            ) : (
              <X className="w-3 h-3" />
            )}
            <span>{busyAction === "cancel" ? wt("action.cancelling") : wt("action.cancel")}</span>
          </Button>
        )}
      </div>
    );
  };

  // Compact mini card embedded inside OverviewPage service cards
  if (variant === "mini") {
    return (
      <div className="rounded-[8px] border border-line bg-subtle px-3 py-2.5 flex flex-col gap-2 tnum">
        <div className="flex items-center justify-between gap-2">
          <div className="flex items-center gap-1.5 min-w-0">
            {renderPhaseIcon("w-3.5 h-3.5")}
            <span className="text-[12px] font-medium text-ink truncate">{phaseLabel}</span>
            {prog.version && (
              <span className="text-[10.5px] font-mono px-1.5 py-[1px] rounded bg-surface border border-line text-muted shrink-0">
                v{prog.version}
              </span>
            )}
            {prog.resumed && isDownloading && (
              <span className="text-[10px] font-medium px-1.5 py-[1px] rounded bg-ok-soft text-ok shrink-0">
                {wt("badge.resumed")}
              </span>
            )}
          </div>
          <span className="text-[11.5px] font-mono font-semibold text-ink shrink-0">
            {hasKnownTotal ? `${clampedPercent.toFixed(1)}%` : isDownloading ? formatBytes(prog.downloaded_bytes) : ""}
          </span>
        </div>

        {renderProgressBar("h-1.5")}

        <div className="flex items-center justify-between gap-2 text-[11px] font-mono text-muted flex-wrap">
          <div className="flex items-center gap-2.5 min-w-0">
            {hasKnownTotal ? (
              <span>
                {formatBytes(prog.downloaded_bytes)} / {formatBytes(prog.total_bytes)}
              </span>
            ) : prog.downloaded_bytes > 0 ? (
              <span>{formatBytes(prog.downloaded_bytes)}</span>
            ) : null}
            {isDownloading && prog.speed_bytes_per_sec > 0 && (
              <span className="inline-flex items-center gap-1 text-ink font-medium">
                <Gauge className="w-3 h-3 text-muted" />
                {formatSpeed(prog.speed_bytes_per_sec)}
              </span>
            )}
            {etaText && <span>{wt("label.eta", { eta: etaText })}</span>}
          </div>
          {renderActions(true)}
        </div>

        {prog.url && (
          <div className="flex items-center gap-1.5 text-[10.5px] font-mono text-faint min-w-0">
            <Globe className="w-3 h-3 shrink-0" />
            <span className="truncate flex-1" title={prog.url}>
              {prog.url}
            </span>
          </div>
        )}
      </div>
    );
  }

  // Horizontal banner shown above offline-allowed tabs (e.g. QuickStart / Snapshots)
  if (variant === "banner") {
    return (
      <div className="w-full rounded-[10px] border border-line bg-surface px-4 py-3 shadow-xs flex flex-col gap-2.5 shrink-0 tnum">
        <div className="flex items-center justify-between gap-3 flex-wrap">
          <div className="flex items-center gap-2 min-w-0 flex-wrap">
            {renderPhaseIcon("w-4 h-4")}
            <span className="text-[13px] font-semibold text-ink">{phaseLabel}</span>
            {prog.version && (
              <span className="text-[11px] font-mono px-1.5 py-0.5 rounded bg-subtle border border-line text-muted">
                v{prog.version}
              </span>
            )}
            {prog.resumed && isDownloading && (
              <span className="text-[11px] font-medium px-2 py-0.5 rounded-full bg-ok-soft text-ok">
                {wt("badge.resumed")}
              </span>
            )}
            {isPaused && (
              <span className="text-[11px] font-medium px-2 py-0.5 rounded-full bg-warn-soft text-warn">
                {wt("badge.paused")}
              </span>
            )}
            <span className="text-[12px] font-mono font-semibold text-ink">
              {hasKnownTotal
                ? `${clampedPercent.toFixed(1)}% · ${formatBytes(prog.downloaded_bytes)} / ${formatBytes(prog.total_bytes)}`
                : prog.downloaded_bytes > 0
                  ? formatBytes(prog.downloaded_bytes)
                  : ""}
            </span>
            {isDownloading && prog.speed_bytes_per_sec > 0 && (
              <span className="inline-flex items-center gap-1 text-[12px] font-mono font-medium text-ink px-2 py-0.5 rounded bg-subtle border border-line">
                <ArrowDownToLine className="w-3 h-3 text-muted" />
                {formatSpeed(prog.speed_bytes_per_sec)}
                {etaText ? ` · ${wt("label.eta", { eta: etaText })}` : ""}
              </span>
            )}
          </div>
          {renderActions(false)}
        </div>

        {renderProgressBar("h-2")}

        {prog.url && (
          <div className="flex items-center justify-between gap-2 text-[11.5px] font-mono text-muted bg-subtle border border-line rounded-[6px] px-2.5 py-1.5 min-w-0">
            <div className="flex items-center gap-1.5 min-w-0">
              <Globe className="w-3.5 h-3.5 text-faint shrink-0" />
              <span className="text-faint shrink-0">{wt("label.sourceUrl")}:</span>
              <span className="truncate text-ink/90" title={prog.url}>
                {prog.url}
              </span>
            </div>
            <IconButton
              subtle
              className="!w-6 !h-6 shrink-0"
              onClick={() => onCopy(prog.url!)}
              title={wt("action.copyUrl")}
              aria-label={wt("action.copyUrl")}
            >
              <Copy className="w-3 h-3" />
            </IconButton>
          </div>
        )}
      </div>
    );
  }

  // Full panel embedded inside the main WorkbenchShell state card
  return (
    <div className="rounded-[10px] border border-line bg-subtle p-4 flex flex-col gap-3 tnum">
      <div className="flex items-center justify-between gap-3 flex-wrap">
        <div className="flex items-center gap-2 min-w-0 flex-wrap">
          {renderPhaseIcon("w-4 h-4")}
          <span className="text-[13.5px] font-semibold text-ink">{phaseLabel}</span>
          {prog.version && (
            <span className="text-[11px] font-mono font-medium px-2 py-0.5 rounded-[6px] bg-surface border border-line text-muted">
              v{prog.version}
            </span>
          )}
          {prog.resumed && isDownloading && (
            <span className="text-[11px] font-medium px-2 py-0.5 rounded-full bg-ok-soft text-ok">
              {wt("badge.resumed")}
            </span>
          )}
          {isPaused && (
            <span className="text-[11px] font-medium px-2 py-0.5 rounded-full bg-warn-soft text-warn">
              {wt("badge.paused")}
            </span>
          )}
        </div>
        {renderActions(false)}
      </div>

      {renderProgressBar("h-2.5")}

      <div className="flex items-center justify-between gap-3 text-[12px] font-mono flex-wrap">
        <div className="flex items-center gap-2.5 text-ink">
          {hasKnownTotal ? (
            <>
              <span className="font-semibold">{clampedPercent.toFixed(1)}%</span>
              <span className="text-muted">
                {formatBytes(prog.downloaded_bytes)} / {formatBytes(prog.total_bytes)}
              </span>
            </>
          ) : prog.downloaded_bytes > 0 ? (
            <span className="text-muted">{formatBytes(prog.downloaded_bytes)}</span>
          ) : (
            <span className="text-muted font-sans text-[12px]">{wt("label.progressUnknown")}</span>
          )}
        </div>

        <div className="flex items-center gap-3 text-muted">
          {isDownloading && (
            <span className="inline-flex items-center gap-1.5 text-ink font-medium">
              <ArrowDownToLine className="w-3.5 h-3.5 text-muted" />
              <span>{wt("label.speed")}:</span>
              <span>{formatSpeed(prog.speed_bytes_per_sec)}</span>
            </span>
          )}
          {etaText && (
            <span className="text-muted">{wt("label.eta", { eta: etaText })}</span>
          )}
        </div>
      </div>

      {prog.url && (
        <div className="flex items-center justify-between gap-2 px-3 py-2 rounded-[8px] bg-surface border border-line min-w-0">
          <div className="flex items-center gap-2 min-w-0 text-[11.5px] font-mono">
            <Globe className="w-3.5 h-3.5 text-faint shrink-0" />
            <span className="text-faint shrink-0 font-sans">{wt("label.sourceUrl")}</span>
            <a
              href={prog.url}
              target="_blank"
              rel="noreferrer"
              className="text-ink hover:underline break-all line-clamp-2"
              title={prog.url}
            >
              {prog.url}
            </a>
          </div>
          <div className="flex items-center gap-1 shrink-0">
            <a
              href={prog.url}
              target="_blank"
              rel="noreferrer"
              title={wt("action.openUrl")}
              aria-label={wt("action.openUrl")}
              className="inline-flex items-center justify-center w-6 h-6 rounded-[6px] text-muted hover:text-ink hover:bg-hover transition-colors"
            >
              <ExternalLink className="w-3 h-3" />
            </a>
            <IconButton
              subtle
              className="!w-6 !h-6 shrink-0"
              onClick={() => onCopy(prog.url!)}
              title={wt("action.copyUrl")}
              aria-label={wt("action.copyUrl")}
            >
              <Copy className="w-3 h-3" />
            </IconButton>
          </div>
        </div>
      )}

      {isPaused && (
        <p className="m-0 text-[12px] text-muted">{wt("hint.paused")}</p>
      )}
      {isError && prog.downloaded_bytes > 0 && (
        <p className="m-0 text-[12px] text-muted">{wt("hint.errorResume")}</p>
      )}

      {(prog.import_command || prog.cache_dir || onConfigure) && (() => {
        const manualOpen = manualToggle ?? (isError || isPaused);
        return (
          <div className="rounded-[8px] border border-line bg-surface/70 overflow-hidden">
            <button
              type="button"
              onClick={() => setManualToggle(!manualOpen)}
              className="w-full px-3 py-2 flex items-center justify-between gap-2 text-[12px] font-medium text-muted hover:text-ink hover:bg-hover/60 transition-colors cursor-pointer bg-transparent border-0 text-left"
            >
              <span className="inline-flex items-center gap-1.5">
                {manualOpen ? (
                  <ChevronDown className="w-3.5 h-3.5 shrink-0" />
                ) : (
                  <ChevronRight className="w-3.5 h-3.5 shrink-0" />
                )}
                <span>{wt("manual.toggle")}</span>
              </span>
              {onConfigure && (
                <span className="text-[11px] text-faint font-normal">
                  {wt("manual.configureUrl")}
                </span>
              )}
            </button>

            {manualOpen && (
              <div className="px-3 pb-3 pt-1 border-t border-line/70 flex flex-col gap-2 text-[11.5px] text-muted">
                <p className="m-0 leading-relaxed">{wt("manual.stepDownload")}</p>
                {prog.import_command && (
                  <>
                    <p className="m-0 leading-relaxed">{wt("manual.stepImport")}</p>
                    <div className="flex items-center justify-between gap-2 px-2.5 py-1.5 rounded-[6px] bg-code border border-line font-mono text-[11px] text-ink min-w-0">
                      <div className="flex items-center gap-1.5 min-w-0">
                        <Terminal className="w-3 h-3 text-faint shrink-0" />
                        <code className="truncate select-all" title={prog.import_command}>
                          {prog.import_command}
                        </code>
                      </div>
                      <IconButton
                        subtle
                        className="!w-6 !h-6 shrink-0"
                        onClick={() => onCopy(prog.import_command!)}
                        title={wt("manual.copyCmd")}
                        aria-label={wt("manual.copyCmd")}
                      >
                        <Copy className="w-3 h-3" />
                      </IconButton>
                    </div>
                  </>
                )}
                <div className="flex items-center justify-between gap-2 flex-wrap pt-0.5">
                  {prog.cache_dir && (
                    <div className="flex items-center gap-1.5 min-w-0 text-[11px] font-mono text-faint">
                      <FolderOpen className="w-3 h-3 shrink-0" />
                      <span className="font-sans shrink-0">{wt("manual.cacheDirLabel")}:</span>
                      <span className="truncate text-muted select-all" title={prog.cache_dir}>
                        {prog.cache_dir}
                      </span>
                      <IconButton
                        subtle
                        className="!w-5 !h-5 shrink-0"
                        onClick={() => onCopy(prog.cache_dir!)}
                        title={wt("manual.copyPath")}
                        aria-label={wt("manual.copyPath")}
                      >
                        <Copy className="w-2.5 h-2.5" />
                      </IconButton>
                    </div>
                  )}
                  {onConfigure && (
                    <Button size="xs" onClick={onConfigure} className="ml-auto shrink-0">
                      <SlidersHorizontal className="w-3 h-3" />
                      <span>{wt("manual.configureUrl")}</span>
                    </Button>
                  )}
                </div>
              </div>
            )}
          </div>
        );
      })()}
    </div>
  );
}
