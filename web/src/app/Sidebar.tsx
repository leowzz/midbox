import { useEffect, useMemo, useRef, useState } from "react";
import {
  Activity,
  Box,
  Check,
  ChevronDown,
  ChevronRight,
  FolderCog,
  LayoutGrid,
  Moon,
  PanelLeftClose,
  PanelLeftOpen,
  Plus,
  Search,
  Sun,
} from "lucide-react";
import type { ProjectSummary, ServiceSnapshot } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import { IconButton, StatusDot } from "@/components/ui";
import { useI18n } from "@/i18n";
import { getEngineVisual } from "@/workbenches/theme";
import { groupSidebarServices, type ServiceGroupId } from "./serviceGroups";

const COLLAPSED_GROUPS_KEY = "midbox.sidebar.collapsedGroups";

function readCollapsedGroups(): Record<string, boolean> {
  try {
    const raw = localStorage.getItem(COLLAPSED_GROUPS_KEY);
    if (!raw) return {};
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" ? (parsed as Record<string, boolean>) : {};
  } catch {
    return {};
  }
}

interface SidebarProps {
  version: string;
  activeView: string;
  activeProject: string;
  projects: ProjectSummary[];
  services: ServiceSnapshot[];
  dataDir: string;
  theme: "light" | "dark";
  collapsed: boolean;
  onToggleCollapse: () => void;
  onSelectView: (view: string) => void;
  onSelectProject: (name: string) => void;
  onNewProject: () => void;
  onManageNamespaces: () => void;
  onCopyDataDir: () => void;
  onOpenPalette: () => void;
  onToggleTheme: () => void;
  onToggleLocale: () => void;
}

export function Sidebar({
  version,
  activeView,
  activeProject,
  projects,
  services,
  dataDir,
  theme,
  collapsed,
  onToggleCollapse,
  onSelectView,
  onSelectProject,
  onNewProject,
  onManageNamespaces,
  onCopyDataDir,
  onOpenPalette,
  onToggleTheme,
  onToggleLocale,
}: SidebarProps) {
  const { locale, t, statusLabel } = useI18n();
  const [wsPopoverOpen, setWsPopoverOpen] = useState(false);
  const [collapsedGroups, setCollapsedGroups] = useState<Record<string, boolean>>(readCollapsedGroups);
  const wsPopoverRef = useRef<HTMLDivElement | null>(null);
  const serviceGroups = useMemo(() => groupSidebarServices(services), [services]);
  const otlpSvc = services.find((s) => s.meta.type === "otlp");
  const selfMonitorLive =
    otlpSvc?.state === "running" &&
    otlpSvc.options?.self_monitor !== false &&
    otlpSvc.metrics?.extra?.self_monitor !== false;

  const toggleGroup = (id: ServiceGroupId) => {
    setCollapsedGroups((prev) => {
      const next = { ...prev, [id]: !prev[id] };
      try {
        localStorage.setItem(COLLAPSED_GROUPS_KEY, JSON.stringify(next));
      } catch {
        // ignore storage quota errors
      }
      return next;
    });
  };

  useEffect(() => {
    if (!wsPopoverOpen) return;
    const onDown = (e: MouseEvent) => {
      if (wsPopoverRef.current && !wsPopoverRef.current.contains(e.target as Node)) {
        setWsPopoverOpen(false);
      }
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") setWsPopoverOpen(false);
    };
    document.addEventListener("mousedown", onDown);
    document.addEventListener("keydown", onKey);
    return () => {
      document.removeEventListener("mousedown", onDown);
      document.removeEventListener("keydown", onKey);
    };
  }, [wsPopoverOpen]);

  useEffect(() => {
    if (!collapsed) setWsPopoverOpen(false);
  }, [collapsed]);

  const navBtnCls = (active: boolean) =>
    `flex items-center justify-between gap-2 w-full px-2.5 py-[7px] rounded-[7px] text-[13px] font-medium cursor-pointer border transition-colors text-left ${
      active
        ? "bg-surface text-ink border-line shadow-xs"
        : "bg-transparent text-muted border-transparent hover:bg-hover hover:text-ink"
    }`;

  const railBtnCls = (active: boolean) =>
    `relative w-9 h-9 rounded-[8px] grid place-items-center cursor-pointer border transition-colors ${
      active
        ? "bg-surface text-ink border-line shadow-xs"
        : "bg-transparent text-muted border-transparent hover:bg-hover hover:text-ink"
    }`;

  if (collapsed) {
    const wsBadge = activeProject.slice(0, 2).toUpperCase();
    return (
      <aside className="hidden md:flex flex-col items-center w-[56px] shrink-0 bg-sidebar border-r border-line py-3 gap-2.5 min-h-0 transition-[width] duration-150 ease-out relative z-20">
        <button
          type="button"
          onClick={() => onSelectView("overview")}
          title={t("nav.brandTitle", { version })}
          className="w-7 h-7 rounded-[7px] bg-accent text-accent-fg font-bold text-[13px] tracking-[-0.04em] grid place-items-center shrink-0 cursor-pointer border-0"
        >
          M
        </button>

        {/* Compact Namespace Popover Trigger */}
        <div ref={wsPopoverRef} className="relative">
          <button
            type="button"
            onClick={() => setWsPopoverOpen((v) => !v)}
            title={t("nav.namespaceSwitchTitle", { name: activeProject })}
            aria-label={t("nav.namespaceSwitchAria", { name: activeProject })}
            className="w-9 h-7 rounded-[7px] border border-line bg-surface text-ink font-mono text-[10.5px] font-semibold tracking-[0.03em] shadow-xs cursor-pointer hover:border-line-strong transition-colors"
          >
            {wsBadge}
          </button>

          {wsPopoverOpen && (
            <div className="absolute left-[46px] top-0 w-[200px] bg-surface border border-line-strong rounded-[10px] shadow-md p-1.5 z-40 flex flex-col gap-0.5">
              <div className="px-2 py-1 text-[10px] font-semibold uppercase tracking-[0.06em] text-faint">
                {t("nav.namespace")}
              </div>
              {projects.map((p) => {
                const active = p.name === activeProject;
                return (
                  <button
                    key={p.name}
                    type="button"
                    onClick={() => {
                      setWsPopoverOpen(false);
                      onSelectProject(p.name);
                    }}
                    className={`w-full flex items-center justify-between gap-2 px-2 py-1.5 rounded-[6px] text-[12.5px] cursor-pointer border-0 text-left transition-colors ${
                      active ? "bg-hover text-ink font-semibold" : "bg-transparent text-muted hover:bg-hover hover:text-ink"
                    }`}
                  >
                    <span className="truncate">{p.name}</span>
                    <span className="inline-flex items-center gap-1.5 shrink-0">
                      <span className="text-[10.5px] font-mono text-faint tnum">
                        {p.running_count}
                      </span>
                      {active && <Check className="w-3 h-3 text-ink" />}
                    </span>
                  </button>
                );
              })}
              <div className="h-px bg-line my-1" />
              <button
                type="button"
                onClick={() => {
                  setWsPopoverOpen(false);
                  onManageNamespaces();
                }}
                className="w-full flex items-center gap-1.5 px-2 py-1.5 rounded-[6px] text-[12px] text-muted hover:text-ink hover:bg-hover cursor-pointer border-0 bg-transparent text-left transition-colors"
              >
                <FolderCog className="w-3.5 h-3.5" />
                <span>{t("nav.manageNamespaces")}</span>
              </button>
              <button
                type="button"
                onClick={() => {
                  setWsPopoverOpen(false);
                  onNewProject();
                }}
                className="w-full flex items-center gap-1.5 px-2 py-1.5 rounded-[6px] text-[12px] text-muted hover:text-ink hover:bg-hover cursor-pointer border-0 bg-transparent text-left transition-colors"
              >
                <Plus className="w-3.5 h-3.5" />
                <span>{t("nav.newNamespace")}</span>
              </button>
            </div>
          )}
        </div>

        <div className="w-6 h-px bg-line my-0.5" />

        <nav
          className="flex flex-col items-center gap-1.5 flex-1 overflow-y-auto min-h-0 w-full px-2"
          aria-label={t("nav.main")}
        >
          <button
            type="button"
            onClick={() => onSelectView("overview")}
            title={t("nav.overview")}
            aria-label={t("nav.overview")}
            className={railBtnCls(activeView === "overview")}
          >
            <LayoutGrid className="w-[15px] h-[15px]" />
          </button>

          <button
            type="button"
            onClick={() => onSelectView("dashboard")}
            title={selfMonitorLive ? t("nav.dashboardLive") : t("nav.dashboard")}
            aria-label={t("nav.dashboard")}
            className={railBtnCls(activeView === "dashboard")}
          >
            <Activity className="w-[15px] h-[15px]" />
            <span
              className={`absolute right-1 bottom-1 w-1.5 h-1.5 rounded-full ${
                selfMonitorLive ? "bg-ok-dot" : "bg-line-strong"
              }`}
            />
          </button>

          {serviceGroups.map((group, groupIdx) => (
            <div
              key={group.id}
              className={`flex flex-col items-center gap-1.5 ${groupIdx > 0 ? "pt-1.5" : ""}`}
            >
              {group.services.map((s) => {
                const active = activeView === s.meta.type;
                const liveDot =
                  s.state === "running"
                    ? "bg-ok-dot"
                    : s.state === "error"
                      ? "bg-err"
                      : "bg-line-strong";
                return (
                  <button
                    key={s.meta.type}
                    type="button"
                    onClick={() => onSelectView(s.meta.type)}
                    title={`${s.meta.display_name} (:${s.port} · ${statusLabel(s.state)})`}
                    aria-label={s.meta.display_name}
                    className={railBtnCls(active)}
                  >
                    <EngineLogo type={s.meta.type} size={18} />
                    <span
                      className={`absolute right-1 bottom-1 w-1.5 h-1.5 rounded-full ${liveDot}`}
                    />
                  </button>
                );
              })}
            </div>
          ))}

          <div className="w-6 h-px bg-line my-0.5" />

          <button
            type="button"
            onClick={() => onSelectView("catalog")}
            title={t("nav.catalog")}
            aria-label={t("nav.catalog")}
            className={railBtnCls(activeView === "catalog")}
          >
            <Box className="w-[15px] h-[15px]" />
          </button>
        </nav>

        <div className="pt-2 border-t border-line flex flex-col items-center gap-1.5 w-full px-2">
          <IconButton
            subtle
            onClick={onOpenPalette}
            title={t("nav.quickActionsTitle")}
            aria-label={t("nav.quickActionsAria")}
          >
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
          <IconButton
            subtle
            onClick={onToggleTheme}
            title={t("nav.toggleTheme")}
            aria-label={t("nav.toggleTheme")}
          >
            {theme === "dark" ? <Sun className="w-3.5 h-3.5" /> : <Moon className="w-3.5 h-3.5" />}
          </IconButton>
          <IconButton
            subtle
            onClick={onToggleCollapse}
            title={t("nav.expandSidebar")}
            aria-label={t("nav.expandSidebarAria")}
          >
            <PanelLeftOpen className="w-3.5 h-3.5" />
          </IconButton>
        </div>
      </aside>
    );
  }

  return (
    <aside className="hidden md:flex flex-col w-[220px] shrink-0 bg-sidebar border-r border-line px-3 pt-3.5 pb-3 gap-3.5 min-h-0 transition-[width] duration-150 ease-out">
      <div className="flex items-center justify-between px-1 py-0.5">
        <button
          type="button"
          onClick={() => onSelectView("overview")}
          className="flex items-center gap-2 bg-transparent border-0 p-0 cursor-pointer text-ink"
        >
          <div className="w-6 h-6 rounded-[7px] bg-accent text-accent-fg font-bold text-[13px] tracking-[-0.04em] grid place-items-center shrink-0">
            M
          </div>
          <span className="font-semibold text-[14.5px] tracking-[-0.025em]">midbox</span>
          <span className="text-[10.5px] text-faint font-mono tnum">v{version}</span>
        </button>
        <IconButton
          subtle
          onClick={onToggleCollapse}
          title={t("nav.collapseSidebar")}
          aria-label={t("nav.collapseSidebarAria")}
        >
          <PanelLeftClose className="w-3.5 h-3.5" />
        </IconButton>
      </div>

      <div className="flex items-center gap-1.5">
        <select
          aria-label={t("nav.namespace")}
          value={activeProject}
          onChange={(e) => onSelectProject(e.target.value)}
          className="field-input flex-1 min-w-0 h-[31px] !py-0 !px-2 text-[12.5px] font-medium shadow-xs"
        >
          {projects.map((p) => (
            <option key={p.name} value={p.name}>
              {p.name} ({p.running_count})
            </option>
          ))}
        </select>
        <IconButton
          onClick={onManageNamespaces}
          title={t("nav.manageNamespaces")}
          aria-label={t("nav.manageNamespaces")}
        >
          <FolderCog className="w-3.5 h-3.5" />
        </IconButton>
        <IconButton
          onClick={onNewProject}
          title={t("nav.newNamespace")}
          aria-label={t("nav.newNamespace")}
        >
          <Plus className="w-3.5 h-3.5" />
        </IconButton>
      </div>

      <nav
        className="flex flex-col gap-0.5 flex-1 overflow-y-auto min-h-0"
        aria-label={t("nav.main")}
      >
        <button
          type="button"
          onClick={() => onSelectView("overview")}
          className={navBtnCls(activeView === "overview")}
        >
          <span className="flex items-center gap-2 min-w-0">
            <LayoutGrid className="w-[15px] h-[15px] shrink-0 opacity-80" />
            <span>{t("nav.overview")}</span>
          </span>
        </button>

        <button
          type="button"
          onClick={() => onSelectView("dashboard")}
          className={navBtnCls(activeView === "dashboard")}
        >
          <span className="flex items-center gap-2 min-w-0">
            <Activity className="w-[15px] h-[15px] shrink-0 opacity-80" />
            <span>{t("nav.dashboard")}</span>
          </span>
          {selfMonitorLive && <StatusDot state="running" />}
        </button>

        {serviceGroups.map((group) => {
          const isCollapsed = !!collapsedGroups[group.id];
          const hasActive = group.services.some((s) => s.meta.type === activeView);
          return (
            <div key={group.id} className="pt-2.5">
              <button
                type="button"
                onClick={() => toggleGroup(group.id)}
                aria-expanded={!isCollapsed}
                className="flex items-center justify-between gap-1.5 w-full px-2 py-1 rounded-[5px] bg-transparent border-0 cursor-pointer text-[10.5px] font-semibold uppercase tracking-[0.06em] text-faint hover:text-muted transition-colors"
              >
                <span className="inline-flex items-center gap-1 min-w-0">
                  {isCollapsed ? (
                    <ChevronRight className="w-3 h-3 shrink-0 opacity-75" />
                  ) : (
                    <ChevronDown className="w-3 h-3 shrink-0 opacity-75" />
                  )}
                  <span className="truncate">{t(group.labelKey)}</span>
                </span>
                <span className="inline-flex items-center gap-1.5 font-mono text-[10px] tnum shrink-0">
                  {isCollapsed && hasActive && (
                    <span className="w-1.5 h-1.5 rounded-full bg-accent" />
                  )}
                  <span className={group.runningCount > 0 ? "text-muted" : "text-faint"}>
                    {group.runningCount}/{group.services.length}
                  </span>
                </span>
              </button>

              {!isCollapsed && (
                <div className="flex flex-col gap-0.5 mt-0.5">
                  {group.services.map((s) => {
                    const label = getEngineVisual(s.meta.type).navLabel ?? s.meta.display_name;
                    return (
                      <button
                        key={s.meta.type}
                        type="button"
                        onClick={() => onSelectView(s.meta.type)}
                        title={`${s.meta.display_name} (:${s.port})`}
                        className={navBtnCls(activeView === s.meta.type)}
                      >
                        <span className="flex items-center gap-2 min-w-0">
                          <EngineLogo type={s.meta.type} size={15} />
                          <span className="truncate">{label}</span>
                        </span>
                        <span className="inline-flex items-center gap-1.5 shrink-0">
                          <span className="text-[11px] text-faint font-mono tnum">:{s.port}</span>
                          <StatusDot state={s.state} />
                        </span>
                      </button>
                    );
                  })}
                </div>
              )}
            </div>
          );
        })}

        <div className="text-[10.5px] font-semibold uppercase tracking-[0.06em] text-faint px-2 pt-3 pb-1">
          {t("nav.platform")}
        </div>
        <button
          type="button"
          onClick={() => onSelectView("catalog")}
          className={navBtnCls(activeView === "catalog")}
        >
          <span className="flex items-center gap-2 min-w-0">
            <Box className="w-[15px] h-[15px] shrink-0 opacity-80" />
            <span>{t("nav.catalog")}</span>
          </span>
        </button>
      </nav>

      <div className="pt-2.5 border-t border-line flex flex-col gap-2">
        <button
          type="button"
          onClick={onCopyDataDir}
          title={dataDir ? t("nav.copyDataDirTitle", { dir: dataDir }) : t("nav.dataDir")}
          className="w-full text-left px-1.5 py-1 rounded-[6px] hover:bg-hover transition-colors cursor-pointer bg-transparent border-0"
        >
          <div className="text-[10.5px] text-faint">{t("nav.dataDir")}</div>
          <code className="block text-[11px] text-muted font-mono truncate">{dataDir || "-"}</code>
        </button>

        <div className="flex items-center justify-between gap-1.5">
          <button
            type="button"
            onClick={onOpenPalette}
            title={t("nav.quickActionsTitle")}
            className="flex-1 h-7 rounded-[7px] border border-line bg-surface text-muted text-[11.5px] px-2 inline-flex items-center gap-1.5 shadow-xs cursor-pointer hover:text-ink hover:border-line-strong transition-colors min-w-0"
          >
            <span className="font-mono shrink-0">⌘K</span>
            <span className="truncate">{t("nav.quickJump")}</span>
          </button>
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
          <IconButton
            subtle
            onClick={onToggleTheme}
            title={t("nav.toggleTheme")}
            aria-label={t("nav.toggleTheme")}
          >
            {theme === "dark" ? <Sun className="w-3.5 h-3.5" /> : <Moon className="w-3.5 h-3.5" />}
          </IconButton>
        </div>
      </div>
    </aside>
  );
}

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
    <div className="flex md:hidden items-center justify-between px-4 py-2.5 bg-sidebar border-b border-line gap-2.5 shrink-0">
      <div className="flex items-center gap-2">
        <div className="w-[22px] h-[22px] rounded-[6px] bg-accent text-accent-fg font-bold text-[12px] grid place-items-center">
          M
        </div>
        <span className="font-semibold text-[14px] tracking-[-0.02em]">midbox</span>
      </div>
      <div className="flex items-center gap-1.5">
        <select
          aria-label={t("nav.namespace")}
          value={activeProject}
          onChange={(e) => onSelectProject(e.target.value)}
          className="field-input w-[116px] h-[29px] !py-0 !px-2 text-[12px]"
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
  const { t } = useI18n();
  const orderedServices = useMemo(
    () => groupSidebarServices(services).flatMap((g) => g.services),
    [services],
  );
  const otlpSvc = services.find((s) => s.meta.type === "otlp");
  const selfMonitorLive =
    otlpSvc?.state === "running" &&
    otlpSvc.options?.self_monitor !== false &&
    otlpSvc.metrics?.extra?.self_monitor !== false;

  return (
    <nav className="flex md:hidden items-center gap-1 px-2.5 py-1.5 bg-surface border-t border-line overflow-x-auto shrink-0">
      <button
        type="button"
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
