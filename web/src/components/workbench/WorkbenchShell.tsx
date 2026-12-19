import { useEffect, useRef, useState, type ReactNode } from "react";
import {
  ChevronDown,
  ChevronUp,
  Loader2,
  Play,
  RotateCw,
  SlidersHorizontal,
  Square,
  Terminal,
} from "lucide-react";
import type { ServiceSnapshot, StartupAction } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import {
  AddrChip,
  Button,
  IconButton,
  Kbd,
  SegmentedTabs,
  StatusPill,
  type SegmentedTabItem,
} from "@/components/ui";
import { useI18n } from "@/i18n";
import { StartupProgressCard } from "./StartupProgressCard";

export interface WorkbenchDockConfig {
  title: string;
  summary?: string;
  open: boolean;
  onToggle: () => void;
  collapsedBar?: ReactNode;
  children: ReactNode;
  defaultHeight?: number;
}

interface WorkbenchShellProps {
  service: ServiceSnapshot;
  tabs?: SegmentedTabItem[];
  activeTab?: string;
  onTabChange?: (id: string) => void;
  headerMeta?: ReactNode;
  contextSlot?: ReactNode;
  actions?: ReactNode;
  dock?: WorkbenchDockConfig;
  allowWhenStopped?: boolean;
  onCopy: (text: string) => void;
  onConfigure: (service: ServiceSnapshot) => void;
  onServiceAction: (type: string, action: "start" | "stop" | "restart") => Promise<void>;
  onStartupControl?: (type: string, action: StartupAction) => Promise<void>;
  children: ReactNode;
}

export function WorkbenchShell({
  service,
  tabs,
  activeTab,
  onTabChange,
  headerMeta,
  contextSlot,
  actions,
  dock,
  allowWhenStopped = false,
  onCopy,
  onConfigure,
  onServiceAction,
  onStartupControl,
  children,
}: WorkbenchShellProps) {
  const { t } = useI18n();
  const running = service.state === "running";
  const addr = `${service.host}:${service.port}`;

  const [busyAction, setBusyAction] = useState<"start" | "stop" | "restart" | null>(null);
  const [dockHeight, setDockHeight] = useState(dock?.defaultHeight ?? 230);
  const draggingDockRef = useRef(false);
  const dockSectionRef = useRef<HTMLElement | null>(null);
  const prevDockOpenRef = useRef(Boolean(dock?.open));
  const dockToggleRef = useRef(dock?.onToggle);
  dockToggleRef.current = dock?.onToggle;

  useEffect(() => {
    setBusyAction(null);
  }, [service.project, service.meta.type]);

  const starting =
    service.state === "starting" || busyAction === "start" || busyAction === "restart";
  const restarting = busyAction === "restart";
  const stopping = busyAction === "stop";

  const triggerServiceAction = async (action: "start" | "stop" | "restart") => {
    if (busyAction !== null) return;
    if (action === "start" && service.state === "starting") return;
    setBusyAction(action);
    try {
      await onServiceAction(service.meta.type, action);
    } finally {
      setBusyAction(null);
    }
  };

  const hasDock = Boolean(dock);
  const isDockOpen = Boolean(dock?.open);
  const showSubbar = running && Boolean(contextSlot || actions);

  // Global ⌘J / Ctrl+J toggles BottomDock when provided
  useEffect(() => {
    if (!hasDock || !running) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "j") {
        e.preventDefault();
        dockToggleRef.current?.();
      }
    };
    document.addEventListener("keydown", onKeyDown);
    return () => document.removeEventListener("keydown", onKeyDown);
  }, [hasDock, running]);

  // Focus the dock's primary input whenever the dock opens (via ⌘J or button click)
  useEffect(() => {
    if (isDockOpen && !prevDockOpenRef.current && running) {
      requestAnimationFrame(() => {
        const container = dockSectionRef.current;
        if (!container) return;
        const target =
          container.querySelector<HTMLElement>("[data-dock-focus]") ??
          container.querySelector<HTMLInputElement>("input:not([type='hidden']):not([disabled])");
        target?.focus();
      });
    }
    prevDockOpenRef.current = isDockOpen;
  }, [isDockOpen, running]);

  const startDockResize = (e: React.MouseEvent) => {
    e.preventDefault();
    draggingDockRef.current = true;
    const startY = e.clientY;
    const startH = dockHeight;
    const prevSelect = document.body.style.userSelect;
    document.body.style.userSelect = "none";

    const onMove = (ev: MouseEvent) => {
      if (!draggingDockRef.current) return;
      const next = Math.min(460, Math.max(130, startH + (startY - ev.clientY)));
      setDockHeight(next);
    };
    const onUp = () => {
      draggingDockRef.current = false;
      document.body.style.userSelect = prevSelect;
      window.removeEventListener("mousemove", onMove);
      window.removeEventListener("mouseup", onUp);
    };
    window.addEventListener("mousemove", onMove);
    window.addEventListener("mouseup", onUp);
  };

  return (
    <div className="flex-1 flex flex-col min-w-0 min-h-0 overflow-hidden bg-canvas">
      {/* L1: Unified Service Header (identity, navigation, lifecycle only) */}
      <header className="min-h-[50px] px-4 md:px-5 py-2 border-b border-line bg-surface flex items-center justify-between gap-2.5 flex-wrap shrink-0 max-w-full overflow-x-hidden">
        <div className="flex items-center gap-2.5 flex-wrap min-w-0 max-w-full">
          <div className="flex items-center gap-2 min-w-0">
            <EngineLogo type={service.meta.type} size={20} />
            <h1 className="m-0 text-[15.5px] font-semibold tracking-[-0.02em] text-ink truncate">
              {service.meta.display_name}
            </h1>
          </div>
          <StatusPill state={starting && !running ? "starting" : service.state} />
          <AddrChip addr={addr} onCopy={onCopy} />
          {headerMeta}
          {tabs && tabs.length > 0 && activeTab && onTabChange && (
            <SegmentedTabs items={tabs} value={activeTab} onChange={onTabChange} />
          )}
        </div>

        <div className="flex items-center gap-2 flex-wrap min-w-0 max-w-full">
          <IconButton
            subtle
            disabled={starting || stopping}
            onClick={() => onConfigure(service)}
            title={t("wb.configureService", { name: service.meta.display_name })}
            aria-label={t("wb.configureService", { name: service.meta.display_name })}
          >
            <SlidersHorizontal className="w-3.5 h-3.5" />
          </IconButton>
          {running ? (
            <>
              <Button
                size="sm"
                disabled={starting || stopping}
                onClick={() => void triggerServiceAction("restart")}
                title={t("wb.restartService", { name: service.meta.display_name })}
                aria-label={t("wb.restartService", { name: service.meta.display_name })}
              >
                <RotateCw className={`w-3.5 h-3.5 ${restarting ? "animate-spin" : ""}`} />
                <span>{restarting ? t("wb.restartingBtn") : t("common.restart")}</span>
              </Button>
              <Button
                size="sm"
                variant="danger"
                disabled={starting || stopping}
                onClick={() => void triggerServiceAction("stop")}
              >
                {stopping ? (
                  <Loader2 className="w-3 h-3 animate-spin" />
                ) : (
                  <Square className="w-3 h-3 fill-current" />
                )}
                <span>{stopping ? t("wb.stoppingBtn") : t("common.stop")}</span>
              </Button>
            </>
          ) : (
            <Button
              size="sm"
              variant="primary"
              disabled={starting}
              onClick={() => void triggerServiceAction("start")}
            >
              {starting ? (
                <Loader2 className="w-3 h-3 animate-spin" />
              ) : (
                <Play className="w-3 h-3 fill-current" />
              )}
              <span>{starting ? t("wb.startingBtn") : t("common.start")}</span>
            </Button>
          )}
        </div>
      </header>

      {/* L2: Workspace Data Context & Action Strip */}
      {showSubbar && (
        <div className="min-h-[42px] px-4 md:px-5 py-1.5 border-b border-line bg-subtle flex items-center justify-between gap-2.5 flex-wrap shrink-0 max-w-full overflow-x-hidden">
          {contextSlot ? (
            <div className="flex items-center gap-2 flex-wrap min-w-0 max-w-full">
              {contextSlot}
            </div>
          ) : (
            <div />
          )}
          {actions && (
            <div className="flex items-center gap-1.5 flex-wrap min-w-0 max-w-full ml-auto">
              {actions}
            </div>
          )}
        </div>
      )}

      {/* Main Workbench Canvas */}
      <div className="flex-1 flex flex-col min-w-0 min-h-0 overflow-hidden p-3.5 md:p-4 gap-3">
        {!running && !allowWhenStopped ? (
          <div className="w-full max-w-[760px] mx-auto mt-6 bg-surface border border-line rounded-[12px] p-6 shadow-sm flex flex-col gap-4">
            <div className="flex items-start justify-between gap-4 flex-wrap">
              <div className="min-w-0">
                <div className="flex items-center gap-2">
                  <EngineLogo type={service.meta.type} size={20} />
                  <strong className="text-[15px] font-semibold text-ink">
                    {starting
                      ? t("wb.isStarting", { name: service.meta.display_name })
                      : service.state === "error"
                        ? t("wb.failedToStart", { name: service.meta.display_name })
                        : t("wb.isStopped", { name: service.meta.display_name })}
                  </strong>
                  {starting && (
                    <Loader2 className="w-4 h-4 animate-spin text-warn shrink-0" />
                  )}
                </div>
                <p className="m-0 mt-1 text-muted text-[13px]">
                  {starting
                    ? t("wb.startingHint", { protocol: service.meta.protocol, addr })
                    : service.state === "error"
                      ? t("wb.errorHint", { protocol: service.meta.protocol, addr })
                      : t("wb.stoppedHint", { protocol: service.meta.protocol, addr })}
                </p>
              </div>
              <div className="flex items-center gap-2">
                <Button disabled={starting} onClick={() => onConfigure(service)}>
                  {t("common.configure")}
                </Button>
                {!service.startup_progress && (
                  <Button
                    variant="primary"
                    disabled={starting}
                    onClick={() => void triggerServiceAction("start")}
                  >
                    {starting && <Loader2 className="w-3.5 h-3.5 animate-spin" />}
                    <span>
                      {starting
                        ? t("wb.startingBtn")
                        : service.state === "error"
                          ? t("wb.retryStart")
                          : t("wb.startService", { name: service.meta.display_name })}
                    </span>
                  </Button>
                )}
              </div>
            </div>
            {(starting || Boolean(service.startup_progress)) && (
              <StartupProgressCard
                service={service}
                variant="panel"
                onCopy={onCopy}
                onConfigure={() => onConfigure(service)}
                onStartupControl={onStartupControl}
              />
            )}
            {!starting && service.last_error && (
              <div className="text-[12px] text-err bg-err-soft px-3 py-2.5 rounded-[8px] font-mono break-words flex items-center justify-between gap-2.5">
                <span className="min-w-0">{service.last_error}</span>
                {/already in use|port/i.test(service.last_error) && (
                  <Button
                    size="xs"
                    onClick={() => onConfigure(service)}
                    className="shrink-0 font-sans"
                  >
                    {t("common.changePort")}
                  </Button>
                )}
              </div>
            )}
          </div>
        ) : (
          <>
            {!running && (starting || Boolean(service.startup_progress)) && (
              <StartupProgressCard
                service={service}
                variant="banner"
                onCopy={onCopy}
                onConfigure={() => onConfigure(service)}
                onStartupControl={onStartupControl}
              />
            )}
            {children}
          </>
        )}
      </div>

      {/* Collapsible BottomDock (⌘J) */}
      {dock && running && (
        <section
          ref={dockSectionRef}
          aria-label={dock.title}
          className="border-t border-line bg-surface shrink-0 flex flex-col"
        >
          {dock.open ? (
            <>
              <div
                onMouseDown={startDockResize}
                title={t("wb.dragResizeConsole")}
                className="h-1 cursor-row-resize hover:bg-line-strong/70 transition-colors"
              />
              <div className="flex items-center justify-between gap-2 px-3.5 py-1.5 border-b border-line bg-subtle">
                <div className="flex items-center gap-2 min-w-0">
                  <Terminal className="w-3.5 h-3.5 text-muted shrink-0" />
                  <span className="text-[11.5px] font-semibold text-ink">{dock.title}</span>
                  {dock.summary && (
                    <span className="text-[11px] font-mono text-faint truncate">
                      {dock.summary}
                    </span>
                  )}
                </div>
                <button
                  type="button"
                  onClick={dock.onToggle}
                  className="inline-flex items-center gap-1.5 text-[11px] text-muted hover:text-ink cursor-pointer bg-transparent border-0 px-1.5 py-0.5 rounded-[5px] hover:bg-hover transition-colors"
                >
                  <Kbd>⌘J</Kbd>
                  <ChevronDown className="w-3.5 h-3.5" />
                </button>
              </div>
              <div
                style={{ height: `${dockHeight}px` }}
                className="flex flex-col min-h-0 overflow-hidden bg-code"
              >
                {dock.children}
              </div>
            </>
          ) : (
            <div className="min-h-[36px] flex items-center justify-between gap-2 px-3.5 py-1 bg-subtle">
              <div className="flex-1 min-w-0">
                {dock.collapsedBar ?? (
                  <button
                    type="button"
                    onClick={dock.onToggle}
                    className="w-full flex items-center gap-2 text-left bg-transparent border-0 cursor-pointer text-[12px] text-muted hover:text-ink py-1"
                  >
                    <Terminal className="w-3.5 h-3.5 shrink-0" />
                    <span className="font-medium">{dock.title}</span>
                    {dock.summary && (
                      <span className="font-mono text-[11px] text-faint truncate">
                        {dock.summary}
                      </span>
                    )}
                  </button>
                )}
              </div>
              <button
                type="button"
                onClick={dock.onToggle}
                title={t("wb.expandConsole")}
                className="inline-flex items-center gap-1.5 text-[11px] text-muted hover:text-ink cursor-pointer bg-transparent border-0 px-1.5 py-1 rounded-[5px] hover:bg-hover transition-colors shrink-0"
              >
                <Kbd>⌘J</Kbd>
                <ChevronUp className="w-3.5 h-3.5" />
              </button>
            </div>
          )}
        </section>
      )}
    </div>
  );
}
