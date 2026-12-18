import { Activity, ArrowUpRight, Loader2, Play, SlidersHorizontal } from "lucide-react";
import type { ServiceSnapshot } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import { Button, StatusPill } from "@/components/ui";
import { useI18n } from "@/i18n";

export function OtlpStoppedGuard({
  otlp,
  actionBusy,
  onEnableAndStart,
  onConfigure,
  onOpenService,
}: {
  otlp: ServiceSnapshot | null;
  actionBusy: "enable-start" | "enable-self-mon" | null;
  onEnableAndStart: () => void;
  onConfigure: (svc: ServiceSnapshot) => void;
  onOpenService: (type: string, tab?: string) => void;
}) {
  const { t } = useI18n();
  const otlpAddr = otlp ? `${otlp.host}:${otlp.port}` : "127.0.0.1:4318";

  return (
    <div className="flex-1 overflow-y-auto px-4 py-6 md:px-8 md:py-10 grid place-items-center">
      <div className="w-full max-w-[520px] bg-surface border border-line rounded-[12px] p-6 shadow-sm flex flex-col gap-4">
        <div className="flex items-start justify-between gap-3">
          <div className="flex items-center gap-3 min-w-0">
            <div className="w-10 h-10 rounded-[10px] bg-subtle border border-line grid place-items-center shrink-0">
              <EngineLogo type="otlp" size={22} />
            </div>
            <div className="min-w-0">
              <h1 className="m-0 text-[16px] font-semibold tracking-[-0.02em] text-ink">
                {t("dashboard.title")}
              </h1>
              <div className="text-[12px] font-mono text-muted mt-0.5 tnum">
                {t("dashboard.guardStoppedSubtitle", { addr: otlpAddr })}
              </div>
            </div>
          </div>
          <StatusPill state={otlp?.state ?? "stopped"} />
        </div>

        <p className="m-0 text-[13px] text-muted leading-relaxed">
          {t("dashboard.guardStoppedDescPrefix")}
          <strong className="text-ink font-medium">
            {t("dashboard.guardStoppedDescHighlight")}
          </strong>
          {t("dashboard.guardStoppedDescSuffix")}
        </p>

        {otlp?.last_error && (
          <div className="text-[12px] text-err bg-err-soft px-3 py-2 rounded-[8px] font-mono break-words">
            {otlp.last_error}
          </div>
        )}

        <div className="flex items-center gap-2 flex-wrap pt-1">
          <Button
            variant="primary"
            disabled={actionBusy !== null || !otlp}
            onClick={onEnableAndStart}
          >
            {actionBusy === "enable-start" ? (
              <Loader2 className="w-3.5 h-3.5 animate-spin" />
            ) : (
              <Play className="w-3.5 h-3.5 fill-current" />
            )}
            <span>
              {actionBusy === "enable-start"
                ? t("dashboard.startingOtlp")
                : t("dashboard.enableAndStartOtlp")}
            </span>
          </Button>
          {otlp && (
            <Button onClick={() => onConfigure(otlp)}>
              <SlidersHorizontal className="w-3.5 h-3.5" />
              <span>{t("dashboard.configureOtlp")}</span>
            </Button>
          )}
          <Button variant="subtle" onClick={() => onOpenService("otlp")}>
            <span>{t("dashboard.openOtlp")}</span>
            <ArrowUpRight className="w-3.5 h-3.5" />
          </Button>
        </div>
      </div>
    </div>
  );
}

export function SelfMonitorDisabledGuard({
  otlp,
  actionBusy,
  onEnableSelfMonitor,
  onConfigure,
  onOpenService,
}: {
  otlp: ServiceSnapshot | null;
  actionBusy: "enable-start" | "enable-self-mon" | null;
  onEnableSelfMonitor: () => void;
  onConfigure: (svc: ServiceSnapshot) => void;
  onOpenService: (type: string, tab?: string) => void;
}) {
  const { t } = useI18n();
  const otlpAddr = otlp ? `${otlp.host}:${otlp.port}` : "127.0.0.1:4318";

  return (
    <div className="flex-1 overflow-y-auto px-4 py-6 md:px-8 md:py-10 grid place-items-center">
      <div className="w-full max-w-[520px] bg-surface border border-line rounded-[12px] p-6 shadow-sm flex flex-col gap-4">
        <div className="flex items-start justify-between gap-3">
          <div className="flex items-center gap-3 min-w-0">
            <div className="w-10 h-10 rounded-[10px] bg-subtle border border-line grid place-items-center shrink-0">
              <EngineLogo type="otlp" size={22} />
            </div>
            <div className="min-w-0">
              <h1 className="m-0 text-[16px] font-semibold tracking-[-0.02em] text-ink">
                {t("dashboard.guardDisabledTitle")}
              </h1>
              <div className="text-[12px] font-mono text-muted mt-0.5 tnum">
                {t("dashboard.guardDisabledSubtitle", { addr: otlpAddr })}
              </div>
            </div>
          </div>
          <StatusPill state="neutral" label={t("dashboard.guardDisabledBadge")} />
        </div>

        <p className="m-0 text-[13px] text-muted leading-relaxed">
          {t("dashboard.guardDisabledDescPrefix")}
          <strong className="text-ink font-medium">
            {t("dashboard.guardDisabledDescHighlight")}
          </strong>
          {t("dashboard.guardDisabledDescSuffix")}
        </p>

        <div className="flex items-center gap-2 flex-wrap pt-1">
          <Button
            variant="primary"
            disabled={actionBusy !== null}
            onClick={onEnableSelfMonitor}
          >
            {actionBusy === "enable-self-mon" ? (
              <Loader2 className="w-3.5 h-3.5 animate-spin" />
            ) : (
              <Activity className="w-3.5 h-3.5" />
            )}
            <span>
              {actionBusy === "enable-self-mon"
                ? t("dashboard.enabling")
                : t("dashboard.enableSelfMon")}
            </span>
          </Button>
          {otlp && (
            <Button onClick={() => onConfigure(otlp)}>
              <SlidersHorizontal className="w-3.5 h-3.5" />
              <span>{t("dashboard.configureOtlp")}</span>
            </Button>
          )}
          <Button variant="subtle" onClick={() => onOpenService("otlp")}>
            <span>{t("dashboard.openOtlp")}</span>
            <ArrowUpRight className="w-3.5 h-3.5" />
          </Button>
        </div>
      </div>
    </div>
  );
}
