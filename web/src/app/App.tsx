import { lazy, Suspense, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { api } from "@/api/client";
import type {
  OrphanedProjectData,
  OverviewResponse,
  ProjectSummary,
  ServiceSnapshot,
  StartupAction,
} from "@/api/types";
import { Toast } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { namespaceDataMessages } from "@/i18n/messages/namespaceData";
import { scenarioNavMessages } from "@/i18n/messages/scenarioNav";
import { resolveWorkbench } from "@/workbenches/registry";
import { CatalogPage } from "./CatalogPage";
import { CommandPalette, type PaletteItem } from "./CommandPalette";
import { DashboardPage } from "./DashboardPage";
import { NamespaceManagerDrawer, NewWorkspaceModal, ServiceConfigDrawer } from "./Modals";
import { MobileBar, MobileNav } from "./MobileNav";
import { OverviewPage } from "./OverviewPage";
import { Sidebar } from "./Sidebar";
import { bulkCommands, useBulkActions } from "./useBulkActions";
import { useOverviewControls } from "./overview/useOverviewControls";
import { useConsoleRoute } from "./useConsoleRoute";

const DeploymentChecks = lazy(() => import("./DeploymentChecks"));
const ScenariosPage = lazy(() => import("./scenarios/ScenariosPage"));

function readInitialTheme(): "light" | "dark" {
  try {
    return localStorage.getItem("midbox-theme") === "dark" ? "dark" : "light";
  } catch {
    return "light";
  }
}

function readInitialSidebarCollapsed(): boolean {
  try {
    return localStorage.getItem("midbox-sidebar-collapsed") === "true";
  } catch {
    return false;
  }
}

export function App() {
  const { locale, toggleLocale, t, statusLabel } = useI18n();
  const dt = useScopedT(namespaceDataMessages);
  const st = useScopedT(scenarioNavMessages);
  const [theme, setTheme] = useState<"light" | "dark">(readInitialTheme);
  const { route, navigate, openView, followActivatedProject } = useConsoleRoute();
  const view = route.view;
  const navView = view === "scenarios" ? "webhook" : view;
  const workbenchTab = route.tab;
  const [sidebarCollapsed, setSidebarCollapsed] = useState<boolean>(readInitialSidebarCollapsed);

  const [overview, setOverview] = useState<OverviewResponse | null>(null);
  const [activeProject, setActiveProject] = useState("");
  const [projects, setProjects] = useState<ProjectSummary[]>([]);
  const [services, setServices] = useState<ServiceSnapshot[]>([]);

  const [configTarget, setConfigTarget] = useState<ServiceSnapshot | null>(null);
  const [newProjOpen, setNewProjOpen] = useState(false);
  const [nsManagerOpen, setNsManagerOpen] = useState(false);
  const [paletteOpen, setPaletteOpen] = useState(false);
  const [serviceLoad, setServiceLoad] = useState<"loading" | "ready" | "failed">("loading");
  const [stopRevision, setStopRevision] = useState("");
  const [checksOpen, setChecksOpen] = useState(false);

  const [toastState, setToastState] = useState<{ msg: string | null; isError: boolean }>({
    msg: null,
    isError: false,
  });
  const toastTimerRef = useRef<number | undefined>(undefined);

  useEffect(() => {
    try {
      localStorage.setItem("midbox-sidebar-collapsed", String(sidebarCollapsed));
    } catch {
      // ignore storage errors
    }
  }, [sidebarCollapsed]);

  const showToast = useCallback((msg: string, isError = false) => {
    setToastState({ msg, isError });
    window.clearTimeout(toastTimerRef.current);
    toastTimerRef.current = window.setTimeout(() => {
      setToastState({ msg: null, isError: false });
    }, isError ? 5200 : 2600);
  }, []);

  const copyText = useCallback(
    async (text: string, label?: string) => {
      const compactLabel =
        label || (text.length > 64 ? t("common.copied") : t("common.copiedItem", { item: text }));
      try {
        await navigator.clipboard.writeText(text);
        showToast(compactLabel);
      } catch {
        showToast(t("common.copyFailed"), true);
      }
    },
    [showToast, t],
  );

  useEffect(() => {
    document.documentElement.setAttribute("data-theme", theme);
    try {
      localStorage.setItem("midbox-theme", theme);
    } catch {
      // ignore storage errors
    }
  }, [theme]);

  const toggleTheme = useCallback(() => {
    setTheme((t) => (t === "light" ? "dark" : "light"));
  }, []);

  const toggleSidebar = useCallback(() => {
    setSidebarCollapsed((c) => !c);
  }, []);

  const refreshSeq = useRef(0);
  const applied = useRef({ projects: 0, services: 0, active: "" });
  const refreshAll = useCallback(async () => {
    const seq = ++refreshSeq.current;
    const last = applied.current;
    try {
      const [ov, projRes] = await Promise.all([api.overview(), api.listProjects()]);
      if (seq < last.projects) return;
      last.projects = seq;
      // Never pair a new namespace with snapshots from its predecessor.
      if (last.active !== projRes.active) {
        last.active = projRes.active;
        last.services = seq;
        setServiceLoad("loading");
        setStopRevision("");
        setConfigTarget(null);
        setServices([]);
      }
      if (ov.active_project !== projRes.active) throw new Error(t("app.refreshFailed"));
      setOverview(ov);
      setActiveProject(projRes.active);
      setProjects(projRes.projects || []);
      const svcRes = await api.listServices(projRes.active);
      if (seq < last.services) return;
      last.services = seq;
      if (svcRes.project !== projRes.active || !Array.isArray(svcRes.services)) {
        throw new Error(t("app.refreshFailed"));
      }
      setServices(svcRes.services);
      setStopRevision(svcRes.stop_revision || "");
      setServiceLoad("ready");
    } catch (err) {
      if (seq < last.projects || seq < last.services) return;
      last.services = seq;
      setServiceLoad("failed");
      showToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [showToast, t]);

  const hasStartingService = useMemo(
    () => services.some((s) => s.state === "starting"),
    [services],
  );

  useEffect(() => {
    void refreshAll();
    const poll = () => {
      if (!document.hidden) {
        void refreshAll();
      }
    };
    const intervalMs = hasStartingService ? 500 : 3000;
    const id = window.setInterval(poll, intervalMs);
    document.addEventListener("visibilitychange", poll);
    return () => {
      window.clearInterval(id);
      document.removeEventListener("visibilitychange", poll);
    };
  }, [refreshAll, hasStartingService]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.isComposing || e.repeat) return;
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        if (!paletteOpen && document.querySelector('[role="dialog"]')) return;
        e.preventDefault();
        setPaletteOpen((open) => !open);
      } else if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "b") {
        e.preventDefault();
        setSidebarCollapsed((c) => !c);
      }
    };
    document.addEventListener("keydown", onKeyDown);
    return () => document.removeEventListener("keydown", onKeyDown);
  }, [paletteOpen]);

  const handleActivateProject = useCallback(
    async (name: string) => {
      try {
        await api.activateProject(name);
        await refreshAll();
        followActivatedProject();
        showToast(t("app.namespaceSwitched", { name }));
      } catch (err) {
        showToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [followActivatedProject, refreshAll, showToast, t],
  );

  const handleCreateProject = useCallback(
    async (name: string, description: string, enabledServices: string[]) => {
      try {
        await api.createProject({
          name,
          description,
          activate: true,
          enabled_services: enabledServices,
        });
        showToast(t("app.namespaceCreated", { name }));
        await refreshAll();
        followActivatedProject();
      } catch (err) {
        showToast(err instanceof Error ? err.message : String(err), true);
        throw err;
      }
    },
    [followActivatedProject, refreshAll, showToast, t],
  );

  const handleUpdateProject = useCallback(
    async (
      name: string,
      payload: { description: string; enabled_services: string[]; sync_running: boolean },
    ) => {
      try {
        await api.updateProject(name, payload);
        showToast(t("app.namespaceSaved", { name }));
        await refreshAll();
      } catch (err) {
        showToast(err instanceof Error ? err.message : String(err), true);
        throw err;
      }
    },
    [refreshAll, showToast, t],
  );

  const handleDeleteProject = useCallback(
    async (name: string, purge: boolean) => {
      try {
        await api.deleteProject(name, purge);
        showToast(t("app.namespaceDeleted", { name }));
        await refreshAll();
      } catch (err) {
        showToast(err instanceof Error ? err.message : String(err), true);
        throw err;
      }
    },
    [refreshAll, showToast, t],
  );

  const handleRestoreOrphanedData = useCallback(
    async (item: OrphanedProjectData) => {
      try {
        await api.createProject({
          name: item.name,
          description: "",
          activate: false,
          enabled_services: item.services ?? [],
        });
        showToast(dt("orphaned.restoredToast", { name: item.name }));
        await refreshAll();
      } catch (err) {
        showToast(err instanceof Error ? err.message : String(err), true);
        throw err;
      }
    },
    [dt, refreshAll, showToast],
  );

  const handleDeleteOrphanedData = useCallback(
    async (name: string) => {
      try {
        await api.deleteOrphanedProjectData(name);
        showToast(dt("orphaned.deletedToast", { name }));
        await refreshAll();
      } catch (err) {
        showToast(err instanceof Error ? err.message : String(err), true);
        throw err;
      }
    },
    [dt, refreshAll, showToast],
  );

  const handleServiceAction = useCallback(
    async (type: string, action: "start" | "stop" | "restart") => {
      const target = services.find((s) => s.meta.type === type);
      const useAsync = Boolean(target?.meta.managed_runtime) && action !== "stop";
      try {
        const res = await api.serviceAction(activeProject, type, action, useAsync);
        if (res.status !== "starting") {
          const actionLabel =
            action === "start"
              ? t("app.actionStart")
              : action === "stop"
                ? t("app.actionStop")
                : t("app.actionRestart");
          showToast(t("app.serviceActionOk", { type, action: actionLabel }));
        }
        await refreshAll();
      } catch (err) {
        showToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [activeProject, refreshAll, services, showToast, t],
  );

  const handleStartupControl = useCallback(
    async (type: string, action: StartupAction) => {
      try {
        await api.startupControl(activeProject, type, action);
        await refreshAll();
      } catch (err) {
        showToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [activeProject, refreshAll, showToast],
  );

  const { filter, setFilter, pending, act } = useOverviewControls(
    activeProject, view === "overview", handleServiceAction, handleStartupControl,
  );
  const { bulkBusy, canStartAll, canStopAll, handleBulkServiceAction, confirmation } = useBulkActions(
    activeProject, services, serviceLoad === "ready", stopRevision, filter, pending.size, refreshAll, showToast,
  );

  const handleSaveConfig = useCallback(
    async (
      type: string,
      payload: { host: string; port: number; options: Record<string, unknown> },
    ) => {
      const current = services.find((s) => s.meta.type === type);
      const wasRunning = current?.state === "running";
      const isManaged = Boolean(current?.meta.managed_runtime);
      const dataDirOptChanged = Boolean(
        current?.meta.options?.some(
          (opt) =>
            opt.affects_data_dir &&
            String(payload.options?.[opt.key] ?? "") !==
              String(current.options?.[opt.key] ?? opt.default ?? ""),
        ),
      );
      try {
        await api.updateServiceConfig(activeProject, type, payload, isManaged);
        if (!wasRunning && isManaged && dataDirOptChanged) {
          await api.serviceAction(activeProject, type, "start", true);
        }
        showToast(
          wasRunning || (isManaged && dataDirOptChanged)
            ? t("app.configSavedRestarted")
            : t("app.configSaved"),
        );
        await refreshAll();
      } catch (err) {
        showToast(err instanceof Error ? err.message : String(err), true);
        await refreshAll();
        throw err;
      }
    },
    [activeProject, refreshAll, services, showToast, t],
  );

  const paletteItems = useMemo<PaletteItem[]>(() => {
    const items: PaletteItem[] = [
      {
        id: "v-overview",
        label: t("palette.goOverview"),
        hint: t("palette.hintView"),
        keywords: "overview control plane 总览 控制平面",
        run: () => openView("overview"),
      },
      {
        id: "v-dashboard",
        label: t("palette.goDashboard"),
        hint: t("palette.hintView"),
        keywords: "dashboard otlp metrics monitoring self telemetry 监控 仪表盘",
        run: () => openView("dashboard"),
      },
      {
        id: "v-catalog",
        label: t("palette.goCatalog"),
        hint: t("palette.hintView"),
        keywords: "catalog engine 目录 引擎",
        run: () => openView("catalog"),
      },
      {
        id: "a-sidebar",
        label: sidebarCollapsed ? t("palette.expandSidebar") : t("palette.collapseSidebar"),
        hint: "⌘B",
        keywords: "sidebar rail collapse expand 侧边栏 折叠 展开",
        run: toggleSidebar,
      },
      {
        id: "a-refresh",
        label: t("palette.refreshMetrics"),
        hint: t("palette.hintAction"),
        keywords: "refresh metrics 刷新 指标",
        run: () => void refreshAll(),
      },
      ...bulkCommands(t, activeProject, canStartAll, canStopAll, handleBulkServiceAction),
      {
        id: "a-manage-ns",
        label: t("palette.manageNamespaces"),
        hint: t("palette.hintDrawer"),
        keywords: "namespace manage project 命名空间 管理",
        run: () => setNsManagerOpen(true),
      },
      {
        id: "a-new-ws",
        label: t("palette.newNamespace"),
        hint: t("palette.hintAction"),
        keywords: "new namespace create 新建 命名空间",
        run: () => setNewProjOpen(true),
      },
      {
        id: "a-theme",
        label: t("palette.toggleTheme"),
        hint: t("palette.hintTheme"),
        keywords: "theme dark light 主题 深色 浅色",
        run: toggleTheme,
      },
      {
        id: "a-lang",
        label: t("palette.toggleLanguage"),
        hint: t("palette.hintLang"),
        keywords: "language locale i18n chinese english 语言 中文 英文",
        run: toggleLocale,
      },
    ];

    for (const s of services) {
      const running = s.state === "running";
      items.push({
        id: `open-${s.meta.type}`,
        label: t("palette.openWorkbench", { name: s.meta.display_name }),
        hint: `${statusLabel(s.state)} · :${s.port}`,
        keywords: `${s.meta.type} ${s.meta.display_name} ${s.host}:${s.port} workbench 打开 工作台`,
        run: () => openView(s.meta.type),
      });
      items.push({
        id: `quickstart-${s.meta.type}`,
        label: t("palette.openQuickStart", { name: s.meta.display_name }),
        hint: t("palette.hintQuickStart"),
        keywords: `${s.meta.type} quickstart runtime 快速上手 运行时`,
        run: () => openView(s.meta.type, "runtime"),
      });
      items.push({
        id: `toggle-${s.meta.type}`,
        label: running
          ? t("palette.stopService", { name: s.meta.display_name })
          : t("palette.startService", { name: s.meta.display_name }),
        disabled: serviceLoad !== "ready" || !!bulkBusy || pending.has(s.meta.type) || s.state === "starting",
        hint: `:${s.port}`,
        keywords: `${s.meta.type} start stop 启动 停止`,
        run: () => void act(s.meta.type, running ? "stop" : "start"),
      });
      items.push({
        id: `cfg-${s.meta.type}`,
        label: t("palette.configureService", { name: s.meta.display_name }),
        disabled: serviceLoad !== "ready",
        hint: t("palette.hintDrawer"),
        keywords: `${s.meta.type} configure config 配置`,
        run: () => setConfigTarget(s),
      });
    }

    // Searchable as an example, never promoted to a top-level destination.
    items.push({
      id: "webhook-notification-retry", label: st("go"), hint: st("hint"), searchOnly: true,
      keywords: "webhook scenario regression example retry replay 重试 回归 去重 合成 重放",
      run: () => openView("webhook", "examples"),
    });

    for (const p of projects) {
      if (p.name !== activeProject) {
        items.push({
          id: `ws-${p.name}`,
          label: t("palette.switchNamespace", { name: p.name }),
          hint: t("palette.hintNamespace"),
          keywords: `switch namespace ${p.name} 切换 命名空间`,
          run: () => void handleActivateProject(p.name),
        });
      }
    }
    return items;
  }, [
    activeProject,
    handleActivateProject,
    handleBulkServiceAction,
    bulkBusy,
    serviceLoad,
    statusLabel,
    canStartAll,
    canStopAll,
    pending,
    act,
    openView,
    projects,
    refreshAll,
    services,
    sidebarCollapsed,
    st,
    t,
    toggleLocale,
    toggleSidebar,
    toggleTheme,
  ]);

  const activeService = useMemo(
    () => services.find((s) => s.meta.type === view) ?? null,
    [services, view],
  );

  const availableMetas = useMemo(() => services.map((s) => s.meta), [services]);
  const existingProjectNames = useMemo(() => projects.map((p) => p.name), [projects]);
  const runningServiceCount = useMemo(
    () => services.filter((s) => s.state === "running").length,
    [services],
  );

  // Redirect invalid deep-linked service URLs back to Overview once services load.
  useEffect(() => {
    if (
      services.length > 0 &&
      view !== "overview" &&
      view !== "dashboard" &&
      view !== "scenarios" &&
      view !== "catalog" &&
      !activeService
    ) {
      navigate("overview", undefined, true);
    }
  }, [services.length, view, activeService, navigate]);

  // Keep browser tab title aligned with current view for readable Back/Forward history.
  useEffect(() => {
    if (view === "overview") {
      document.title = t("title.overview", { project: activeProject });
    } else if (view === "dashboard") {
      document.title = t("title.dashboard");
    } else if (view === "scenarios") {
      document.title = st("title");
    } else if (view === "catalog") {
      document.title = t("title.catalog");
    } else if (activeService) {
      document.title = t("title.service", { name: activeService.meta.display_name });
    }
  }, [view, activeProject, activeService, t, st, locale]);

  const ActiveWorkbench = activeService ? resolveWorkbench(activeService) : null;
  const scenarioProject = !overview ? null : route.project === undefined ? activeProject
    : existingProjectNames.includes(route.project) ? route.project : "";

  return (
    <div className="flex flex-col md:flex-row h-dvh overflow-hidden">
      <Sidebar
        version={overview?.version || "0.1.0"}
        activeView={navView}
        activeTab={workbenchTab}
        activeProject={activeProject}
        projects={projects}
        services={services}
        dataDir={overview?.data_dir || ""}
        theme={theme}
        collapsed={sidebarCollapsed}
        onToggleCollapse={toggleSidebar}
        onSelectView={(v, tab) => openView(v, tab)}
        onSelectProject={(n) => void handleActivateProject(n)}
        onNewProject={() => setNewProjOpen(true)}
        onManageNamespaces={() => setNsManagerOpen(true)}
        onCopyDataDir={() => {
          if (overview?.data_dir) void copyText(overview.data_dir, t("app.copiedDataDir"));
        }}
        onOpenPalette={() => setPaletteOpen(true)}
        onToggleTheme={toggleTheme}
        onToggleLocale={toggleLocale}
      />

      <MobileBar
        activeProject={activeProject}
        projects={projects}
        theme={theme}
        onSelectProject={(n) => void handleActivateProject(n)}
        onOpenPalette={() => setPaletteOpen(true)}
        onToggleTheme={toggleTheme}
        onToggleLocale={toggleLocale}
      />

      <main className="flex-1 flex flex-col min-w-0 min-h-0 overflow-hidden bg-canvas">
        {view === "overview" && (
          <OverviewPage
            overview={overview}
            activeProject={activeProject}
            projects={projects}
            services={services}
            serviceLoad={serviceLoad}
            onRefresh={refreshAll}
            onReadiness={() => setChecksOpen(true)}
            onCopy={(t) => void copyText(t)}
            onOpenWorkbench={openView}
            onManageNamespaces={() => setNsManagerOpen(true)}
            onConfigure={setConfigTarget}
            filter={filter}
            onFilter={setFilter}
            pending={pending}
            canStartAll={canStartAll}
            canStopAll={canStopAll}
            onServiceAction={act}
            onStartupControl={act}
            onBulkAction={handleBulkServiceAction}
            bulkBusy={bulkBusy}
          />
        )}

        {view === "dashboard" && (
          <DashboardPage
            overview={overview}
            activeProject={activeProject}
            services={services}
            activeTab={workbenchTab}
            onTabChange={(tab) => navigate("dashboard", tab, false)}
            onRefreshAll={refreshAll}
            onOpenService={openView}
            onConfigure={setConfigTarget}
            onCopy={(t, label) => void copyText(t, label)}
            onToast={showToast}
          />
        )}

        {view === "scenarios" && (
          <Suspense fallback={<div className="m-auto text-muted">{st("loading")}</div>}>
            <ScenariosPage
              key={JSON.stringify([scenarioProject, route.project, route.fromWebhook])}
              activeProject={activeProject}
              project={scenarioProject}
              pinned={route.project !== undefined}
              fromWebhook={!!route.fromWebhook}
              onFollow={followActivatedProject}
            />
          </Suspense>
        )}

        {view === "catalog" && (
          <CatalogPage
            onOpenService={(type) => openView(type)}
          />
        )}

        {activeService && ActiveWorkbench && (
          <Suspense
            fallback={
              <div className="flex-1 grid place-items-center text-muted text-[13px]">
                {t("app.loadingWorkbench", { name: activeService.meta.display_name })}
              </div>
            }
          >
            <ActiveWorkbench
              key={activeProject + "/" + activeService.meta.type}
              project={activeProject}
              service={activeService}
              initialTab={workbenchTab}
              onTabNavigate={(tab) => navigate(activeService.meta.type, tab, false)}
              onCopy={(t) => void copyText(t)}
              onToast={showToast}
              onRefresh={refreshAll}
              onConfigure={setConfigTarget}
              onServiceAction={handleServiceAction}
              onStartupControl={handleStartupControl}
            />
          </Suspense>
        )}
      </main>

      <MobileNav activeView={navView} services={services} onSelectView={(v) => openView(v)} />

      {checksOpen && (
        <Suspense fallback={<Toast message={t("app.loadingChecks")} isError={false} />}>
          <DeploymentChecks onClose={() => setChecksOpen(false)} />
        </Suspense>
      )}
      {confirmation}

      <ServiceConfigDrawer
        service={configTarget}
        runningServiceCount={runningServiceCount}
        onClose={() => setConfigTarget(null)}
        onSave={handleSaveConfig}
      />

      <NamespaceManagerDrawer
        open={nsManagerOpen}
        activeProject={activeProject}
        projects={projects}
        availableServices={availableMetas}
        namespacesDir={overview?.namespaces_dir || ""}
        onClose={() => setNsManagerOpen(false)}
        onCopy={(t, label) => void copyText(t, label)}
        onActivate={handleActivateProject}
        onNewNamespace={() => {
          setNsManagerOpen(false);
          setNewProjOpen(true);
        }}
        onUpdateNamespace={handleUpdateProject}
        onDeleteNamespace={handleDeleteProject}
        onRestoreOrphaned={handleRestoreOrphanedData}
        onDeleteOrphaned={handleDeleteOrphanedData}
      />

      <NewWorkspaceModal
        open={newProjOpen}
        availableServices={availableMetas}
        existingNames={existingProjectNames}
        onClose={() => setNewProjOpen(false)}
        onCreate={handleCreateProject}
      />

      <CommandPalette
        open={paletteOpen}
        items={paletteItems}
        onClose={() => setPaletteOpen(false)}
      />

      <Toast message={toastState.msg} isError={toastState.isError} />
    </div>
  );
}
