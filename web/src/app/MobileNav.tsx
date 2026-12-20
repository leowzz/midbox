import { useEffect, useMemo, useRef } from "react";
import { Moon, Search, Sun } from "lucide-react";
import type { ProjectSummary, ServiceSnapshot } from "@/api/types";
import { MidBoxLogo } from "@/components/MidBoxLogo";
import { IconButton, StatusDot } from "@/components/ui";
import { useI18n } from "@/i18n";
import { getEngineVisual } from "@/workbenches/theme";
import { groupSidebarServices } from "./serviceGroups";

export function MobileBar({
  activeProject,
  projects,
  theme,
  onSelectProject,
  onOpenPalette,
  onToggleTheme,
  onToggleLocale,
}: {
  activeProject: string;
  projects: ProjectSummary[];
  theme: "light" | "dark";
  onSelectProject: (name: string) => void;
  onOpenPalette: () => void;
  onToggleTheme: () => void;
  onToggleLocale: () => void;
}) {
  const { locale, t } = useI18n();
  return (
    <div className="flex md:hidden items-center justify-between px-2 min-[380px]:px-4 py-2.5 bg-sidebar border-b border-line gap-2.5 shrink-0">
      <div className="flex items-center gap-2">
        <MidBoxLogo size={22} />
        <span className="hidden min-[380px]:inline font-semibold text-[14px] tracking-[-0.02em]">midbox</span>
      </div>
      <div className="flex min-w-0 flex-1 max-w-[300px] items-center gap-1.5">
        <select
          aria-label={t("nav.namespace")}
          value={activeProject}
          title={activeProject}
          onChange={(e) => onSelectProject(e.target.value)}
          className="field-input min-w-0 flex-1 truncate h-[29px] !py-0 !px-2 text-[12px]"
        >
          {projects.map((p) => (
            <option key={p.name} value={p.name}>
              {p.name} ({p.running_count})
            </option>
          ))}
        </select>
        <IconButton subtle onClick={onOpenPalette} aria-label={t("nav.quickJump")}>
          <Search className="w-3.5 h-3.5" />
        </IconButton>
        <IconButton
          subtle
          onClick={onToggleLocale}
          title={locale === "zh" ? t("lang.switchToEn") : t("lang.switchToZh")}
          aria-label={t("lang.toggleTitle")}
        >
          <span className="font-mono text-[10.5px] font-semibold leading-none">
            {t("lang.short")}
          </span>
        </IconButton>
        <IconButton subtle onClick={onToggleTheme} aria-label={t("nav.toggleTheme")}>
          {theme === "dark" ? <Sun className="w-3.5 h-3.5" /> : <Moon className="w-3.5 h-3.5" />}
        </IconButton>
      </div>
    </div>
  );
}

export function MobileNav({
  activeView,
  services,
  onSelectView,
}: {
  activeView: string;
  services: ServiceSnapshot[];
  onSelectView: (view: string) => void;
}) {
  const { t, statusLabel } = useI18n();
  const rail = useRef<HTMLElement>(null);
  const orderedServices = useMemo(
    () => groupSidebarServices(services).flatMap((g) => g.services),
    [services],
  );
  const otlpSvc = services.find((s) => s.meta.type === "otlp");
  const selfMonitorLive =
    otlpSvc?.state === "running" &&
    otlpSvc.options?.self_monitor !== false &&
    otlpSvc.metrics?.extra?.self_monitor !== false;

  // Re-center only on navigation or initial service discovery, not on polls.
  useEffect(() => {
    rail.current?.querySelector('[aria-current="page"]')?.scrollIntoView({ inline: "nearest", block: "nearest" });
  }, [activeView, services.length]);

  return (
    <nav ref={rail} aria-label={t("nav.main")} className="flex md:hidden items-center gap-1 px-2.5 pt-1.5 pb-[max(6px,env(safe-area-inset-bottom))] bg-surface border-t border-line overflow-x-auto shrink-0">
      <button
        type="button"
        aria-current={activeView === "overview" ? "page" : undefined}
        onClick={() => onSelectView("overview")}
        className={`py-2 px-3 rounded-[7px] text-[12.5px] whitespace-nowrap cursor-pointer border-0 shrink-0 ${
          activeView === "overview"
            ? "bg-hover text-ink font-semibold"
            : "bg-transparent text-muted font-medium"
        }`}
      >
        {t("nav.overview")}
      </button>
      <button
        type="button"
        aria-current={activeView === "dashboard" ? "page" : undefined}
        onClick={() => onSelectView("dashboard")}
        className={`inline-flex items-center gap-1.5 py-2 px-3 rounded-[7px] text-[12.5px] whitespace-nowrap cursor-pointer border-0 shrink-0 ${
          activeView === "dashboard"
            ? "bg-hover text-ink font-semibold"
            : "bg-transparent text-muted font-medium"
        }`}
      >
        {selfMonitorLive && <StatusDot state="running" />}
        <span>{t("nav.dashboard")}</span>
      </button>
      {orderedServices.map((s) => (
        <button
          key={s.meta.type}
          type="button"
          aria-current={activeView === s.meta.type ? "page" : undefined}
          aria-label={`${s.meta.display_name} · ${statusLabel(s.state)} · :${s.port}`}
          onClick={() => onSelectView(s.meta.type)}
          className={`inline-flex items-center gap-1.5 py-2 px-3 rounded-[7px] text-[12.5px] whitespace-nowrap cursor-pointer border-0 shrink-0 ${
            activeView === s.meta.type
              ? "bg-hover text-ink font-semibold"
              : "bg-transparent text-muted font-medium"
          }`}
        >
          <StatusDot state={s.state} />
          <span>{getEngineVisual(s.meta.type).navLabel ?? s.meta.display_name}</span>
        </button>
      ))}
      <button
        type="button"
        aria-current={activeView === "catalog" ? "page" : undefined}
        onClick={() => onSelectView("catalog")}
        className={`py-2 px-3 rounded-[7px] text-[12.5px] whitespace-nowrap cursor-pointer border-0 shrink-0 ${
          activeView === "catalog"
            ? "bg-hover text-ink font-semibold"
            : "bg-transparent text-muted font-medium"
        }`}
      >
        {t("nav.catalogShort")}
      </button>
    </nav>
  );
}
