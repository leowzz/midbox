import { Box, LayoutGrid, Moon, Plus, Sun } from "lucide-react";
import type { ProjectSummary, ServiceSnapshot } from "@/api/types";
import { IconButton, StatusDot } from "@/components/ui";

interface SidebarProps {
  version: string;
  activeView: string;
  activeProject: string;
  projects: ProjectSummary[];
  services: ServiceSnapshot[];
  dataDir: string;
  theme: "light" | "dark";
  onSelectView: (view: string) => void;
  onSelectProject: (name: string) => void;
  onNewProject: () => void;
  onCopyDataDir: () => void;
  onOpenPalette: () => void;
  onToggleTheme: () => void;
}

export function Sidebar({
  version,
  activeView,
  activeProject,
  projects,
  services,
  dataDir,
  theme,
  onSelectView,
  onSelectProject,
  onNewProject,
  onCopyDataDir,
  onOpenPalette,
  onToggleTheme,
}: SidebarProps) {
  const navBtnCls = (active: boolean) =>
    `flex items-center justify-between gap-2 w-full px-2.5 py-[7px] rounded-[7px] text-[13px] font-medium cursor-pointer border transition-colors text-left ${
      active
        ? "bg-surface text-ink border-line shadow-xs"
        : "bg-transparent text-muted border-transparent hover:bg-hover hover:text-ink"
    }`;

  return (
    <aside className="hidden md:flex flex-col bg-sidebar border-r border-line px-3 pt-4 pb-3 gap-3.5 min-h-0">
      <div className="flex items-center justify-between px-1.5 py-0.5">
        <div className="flex items-center gap-2">
          <div className="w-6 h-6 rounded-[7px] bg-accent text-accent-fg font-bold text-[13px] tracking-[-0.04em] grid place-items-center shrink-0">
            M
          </div>
          <span className="font-semibold text-[14.5px] tracking-[-0.025em]">midbox</span>
        </div>
        <span className="text-[11px] text-faint font-mono tnum">v{version}</span>
      </div>

      <div className="flex items-center gap-1.5">
        <select
          aria-label="Workspace"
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
        <IconButton onClick={onNewProject} title="New workspace" aria-label="New workspace">
          <Plus className="w-3.5 h-3.5" />
        </IconButton>
      </div>

      <nav className="flex flex-col gap-0.5 flex-1 overflow-y-auto min-h-0" aria-label="Main navigation">
        <button
          type="button"
          onClick={() => onSelectView("overview")}
          className={navBtnCls(activeView === "overview")}
        >
          <span className="flex items-center gap-2 min-w-0">
            <LayoutGrid className="w-[15px] h-[15px] shrink-0 opacity-80" />
            <span>Overview</span>
          </span>
        </button>

        <div className="text-[10.5px] font-semibold uppercase tracking-[0.06em] text-faint px-2 pt-3 pb-1">
          Services
        </div>
        <div className="flex flex-col gap-0.5">
          {services.map((s) => (
            <button
              key={s.meta.type}
              type="button"
              onClick={() => onSelectView(s.meta.type)}
              className={navBtnCls(activeView === s.meta.type)}
            >
              <span className="flex items-center gap-2 min-w-0">
                <StatusDot state={s.state} />
                <span className="truncate">{s.meta.display_name}</span>
              </span>
              <span className="text-[11px] text-faint font-mono tnum shrink-0">:{s.port}</span>
            </button>
          ))}
        </div>

        <div className="text-[10.5px] font-semibold uppercase tracking-[0.06em] text-faint px-2 pt-3 pb-1">
          Platform
        </div>
        <button
          type="button"
          onClick={() => onSelectView("catalog")}
          className={navBtnCls(activeView === "catalog")}
        >
          <span className="flex items-center gap-2 min-w-0">
            <Box className="w-[15px] h-[15px] shrink-0 opacity-80" />
            <span>Engine Catalog</span>
          </span>
        </button>
      </nav>

      <div className="pt-2.5 border-t border-line flex flex-col gap-2">
        <button
          type="button"
          onClick={onCopyDataDir}
          title={dataDir ? `Copy: ${dataDir}` : "Data directory"}
          className="w-full text-left px-1.5 py-1 rounded-[6px] hover:bg-hover transition-colors cursor-pointer"
        >
          <div className="text-[10.5px] text-faint">Data Dir</div>
          <code className="block text-[11px] text-muted font-mono truncate">{dataDir || "-"}</code>
        </button>

        <div className="flex items-center justify-between gap-1.5">
          <button
            type="button"
            onClick={onOpenPalette}
            title="Quick actions (⌘K)"
            className="flex-1 h-7 rounded-[7px] border border-line bg-surface text-muted text-[11.5px] px-2 inline-flex items-center gap-1.5 shadow-xs cursor-pointer hover:text-ink hover:border-line-strong transition-colors"
          >
            <span className="font-mono">⌘K</span>
            <span>Quick jump</span>
          </button>
          <IconButton subtle onClick={onToggleTheme} title="Toggle theme" aria-label="Toggle theme">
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
  onToggleTheme,
}: {
  activeProject: string;
  projects: ProjectSummary[];
  theme: "light" | "dark";
  onSelectProject: (name: string) => void;
  onToggleTheme: () => void;
}) {
  return (
    <div className="flex md:hidden items-center justify-between px-4 py-2.5 bg-sidebar border-b border-line gap-2.5">
      <div className="flex items-center gap-2">
        <div className="w-[22px] h-[22px] rounded-[6px] bg-accent text-accent-fg font-bold text-[12px] grid place-items-center">
          M
        </div>
        <span className="font-semibold text-[14px] tracking-[-0.02em]">midbox</span>
      </div>
      <div className="flex items-center gap-1.5">
        <select
          aria-label="Workspace"
          value={activeProject}
          onChange={(e) => onSelectProject(e.target.value)}
          className="field-input w-[124px] h-[29px] !py-0 !px-2 text-[12px]"
        >
          {projects.map((p) => (
            <option key={p.name} value={p.name}>
              {p.name} ({p.running_count})
            </option>
          ))}
        </select>
        <IconButton subtle onClick={onToggleTheme} aria-label="Toggle theme">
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
  const firstSvc = services[0];
  const tabs = [
    { id: "overview", label: "Overview" },
    ...(firstSvc ? [{ id: firstSvc.meta.type, label: firstSvc.meta.display_name }] : []),
    { id: "catalog", label: "Catalog" },
  ];
  return (
    <nav className="grid md:hidden grid-cols-3 gap-1 px-2.5 py-1.5 bg-surface border-t border-line">
      {tabs.map((t) => (
        <button
          key={t.id}
          type="button"
          onClick={() => onSelectView(t.id)}
          className={`py-2 px-1.5 rounded-[7px] text-[12.5px] cursor-pointer ${
            activeView === t.id ? "bg-hover text-ink font-semibold" : "text-muted font-medium"
          }`}
        >
          {t.label}
        </button>
      ))}
    </nav>
  );
}
