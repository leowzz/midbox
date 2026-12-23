import { useEffect, useMemo, useState } from "react";
import { Plus, RefreshCw, Sparkles, Trash2 } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, IconButton } from "@/components/ui";
import { SplitBrowser, WorkbenchShell, type BrowserItem } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { nacosMessages } from "@/i18n/workbenches/nacos";
import type { WorkbenchProps } from "@/workbenches/registry";
import { NacosConfigBody, NacosConfigHeader, NacosHistoryDrawer } from "./NacosConfigPane";
import {
  CreateConfigDrawer,
  DangerConfirmModal,
  NamespaceDrawer,
  RegisterInstanceDrawer,
} from "./NacosDialogs";
import { NacosNamespacesTab } from "./NacosNamespacesTab";
import { NacosQuickStartTab } from "./NacosQuickStartTab";
import { NacosServicesTab } from "./NacosServicesTab";
import {
  configItemId,
  type NacosNamespace,
  type NacosTab,
} from "./types";
import { useNacosState } from "./useNacosState";

function formatBadgeClass(cfgType: string): string {
  switch (cfgType.toLowerCase()) {
    case "yaml":
      return "bg-badge-string-bg text-badge-string-fg";
    case "json":
      return "bg-badge-hash-bg text-badge-hash-fg";
    case "properties":
      return "bg-badge-zset-bg text-badge-zset-fg";
    case "xml":
    case "html":
      return "bg-badge-set-bg text-badge-set-fg";
    default:
      return "bg-subtle text-muted";
  }
}

export default function NacosWorkbench({
  project,
  service,
  initialTab,
  onTabNavigate,
  onCopy,
  onToast,
  onRefresh,
  onConfigure,
  onServiceAction,
}: WorkbenchProps) {
  const { t } = useI18n();
  const nt = useScopedT(nacosMessages);

  const resolveTab = (tab?: string): NacosTab => {
    if (tab === "services") return "services";
    if (tab === "namespaces") return "namespaces";
    if (tab === "quickstart" || tab === "runtime") return "quickstart";
    return "configs";
  };

  const [activeTab, setActiveTab] = useState<NacosTab>(() => resolveTab(initialTab));
  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);

  const running = service.state === "running";
  const st = useNacosState({ project, running, activeTab, onToast, onRefresh });

  // Editable config draft state synced with selected config detail
  const [draftContent, setDraftContent] = useState("");
  const [draftType, setDraftType] = useState("text");
  const [draftDesc, setDraftDesc] = useState("");
  const [draftAppName, setDraftAppName] = useState("");
  const [draftTags, setDraftTags] = useState("");
  const [savingConfig, setSavingConfig] = useState(false);

  const currentCfg = st.configDetail?.config;
  useEffect(() => {
    if (!currentCfg) {
      setDraftContent("");
      setDraftType("text");
      setDraftDesc("");
      setDraftAppName("");
      setDraftTags("");
      return;
    }
    setDraftContent(currentCfg.content);
    setDraftType(currentCfg.type || "text");
    setDraftDesc(currentCfg.desc || "");
    setDraftAppName(currentCfg.app_name || "");
    setDraftTags(currentCfg.tags || "");
  }, [currentCfg?.id, currentCfg?.md5, currentCfg?.updated_at]);

  const configDirty = Boolean(
    currentCfg &&
      (draftContent !== currentCfg.content ||
        draftType !== (currentCfg.type || "text") ||
        draftDesc !== (currentCfg.desc || "") ||
        draftAppName !== (currentCfg.app_name || "") ||
        draftTags !== (currentCfg.tags || "")),
  );

  // Dialog & drawer visibility states
  const [createCfgOpen, setCreateCfgOpen] = useState(false);
  const [historyOpen, setHistoryOpen] = useState(false);
  const [registerOpen, setRegisterOpen] = useState(false);
  const [registerDefaults, setRegisterDefaults] = useState<{ service: string; group: string }>({
    service: "",
    group: "DEFAULT_GROUP",
  });
  const [nsDrawerOpen, setNsDrawerOpen] = useState(false);
  const [editingNs, setEditingNs] = useState<NacosNamespace | null>(null);
  const [pendingDeleteCfg, setPendingDeleteCfg] = useState<{
    group: string;
    dataId: string;
  } | null>(null);
  const [pendingDeleteNs, setPendingDeleteNs] = useState<NacosNamespace | null>(null);
  const [confirmClearOpen, setConfirmClearOpen] = useState(false);

  const host = st.overview?.host || service.host || "127.0.0.1";
  const port = st.overview?.port || service.port || 8848;
  const extraGrpc =
    typeof service.metrics.extra?.grpc_port === "number"
      ? service.metrics.extra.grpc_port
      : 0;
  const grpcPort = st.overview?.grpc_port ?? extraGrpc;

  const browserItems: BrowserItem[] = useMemo(
    () =>
      st.configs.map((c) => ({
        id: configItemId(c.group, c.data_id),
        label: c.data_id,
        sublabel: `${c.group} · ${c.md5.slice(0, 8)} · ${formatBytes(c.size_bytes)}${
          c.revisions > 0 ? ` · v${c.revisions}` : ""
        }`,
        badge: (c.type || "text").toUpperCase(),
        badgeClass: formatBadgeClass(c.type || "text"),
      })),
    [st.configs],
  );

  const handleTabChange = (id: string) => {
    const next = resolveTab(id);
    setActiveTab(next);
    onTabNavigate?.(next);
  };

  const handleSaveCurrentConfig = async () => {
    if (!currentCfg) return;
    setSavingConfig(true);
    try {
      await st.handlePublishConfig({
        namespace: currentCfg.tenant,
        group: currentCfg.group,
        data_id: currentCfg.data_id,
        content: draftContent,
        type: draftType,
        desc: draftDesc,
        app_name: draftAppName,
        tags: draftTags,
      });
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setSavingConfig(false);
    }
  };

  const handleDiscardDraft = () => {
    if (!currentCfg) return;
    setDraftContent(currentCfg.content);
    setDraftType(currentCfg.type || "text");
    setDraftDesc(currentCfg.desc || "");
    setDraftAppName(currentCfg.app_name || "");
    setDraftTags(currentCfg.tags || "");
  };

  const showL2 = running && activeTab !== "quickstart";

  return (
    <>
      <WorkbenchShell
        service={service}
        allowWhenStopped={activeTab === "quickstart"}
        tabs={[
          {
            id: "configs",
            label: nt("tab.configs"),
            badge: running ? st.overview?.configs_count : undefined,
          },
          {
            id: "services",
            label: nt("tab.services"),
            badge: running ? st.overview?.services_count : undefined,
          },
          {
            id: "namespaces",
            label: nt("tab.namespaces"),
            badge: running ? st.namespaces.length : undefined,
          },
          { id: "quickstart", label: nt("tab.quickstart") },
        ]}
        activeTab={activeTab}
        onTabChange={handleTabChange}
        headerMeta={
          running && grpcPort > 0 ? (
            <span className="px-1.5 py-0.5 rounded bg-subtle border border-line font-mono text-[11px] text-muted">
              gRPC :{grpcPort}
            </span>
          ) : undefined
        }
        contextSlot={
          showL2 ? (
            <div className="flex items-center gap-2 flex-wrap">
              <label className="flex items-center gap-1.5 text-[12px] text-muted">
                <span>{nt("ctx.namespace")}:</span>
                <select
                  value={st.selectedNs}
                  onChange={(e) => {
                    st.setSelectedNs(e.target.value);
                    st.setSelectedGroup("");
                  }}
                  className="field-input h-7 !py-0 font-mono text-[12px] min-w-[130px]"
                >
                  {st.namespaces.length === 0 ? (
                    <option value="">public</option>
                  ) : (
                    st.namespaces.map((ns) => (
                      <option key={ns.namespace || "__public__"} value={ns.namespace}>
                        {ns.namespaceShowName}
                        {ns.namespace ? ` (${ns.namespace})` : ""}
                      </option>
                    ))
                  )}
                </select>
              </label>
              {activeTab === "configs" && st.groups.length > 0 && (
                <label className="flex items-center gap-1.5 text-[12px] text-muted">
                  <span>{nt("ctx.group")}:</span>
                  <select
                    value={st.selectedGroup}
                    onChange={(e) => st.setSelectedGroup(e.target.value)}
                    className="field-input h-7 !py-0 font-mono text-[12px] min-w-[120px]"
                  >
                    <option value="">{nt("ctx.allGroups")}</option>
                    {st.groups.map((g) => (
                      <option key={g} value={g}>
                        {g}
                      </option>
                    ))}
                  </select>
                </label>
              )}
            </div>
          ) : undefined
        }
        actions={
          showL2 ? (
            <div className="flex items-center gap-1.5 flex-wrap">
              <IconButton title={t("common.refresh")} onClick={() => void st.loadAll(false)}>
                <RefreshCw className={`w-3.5 h-3.5 ${st.loading ? "animate-spin" : ""}`} />
              </IconButton>
              {activeTab === "configs" && (
                <Button size="sm" variant="primary" onClick={() => setCreateCfgOpen(true)}>
                  <Plus className="w-3.5 h-3.5" />
                  <span>{nt("btn.newConfig")}</span>
                </Button>
              )}
              {activeTab === "services" && (
                <Button
                  size="sm"
                  variant="primary"
                  onClick={() => {
                    setRegisterDefaults({ service: "", group: "DEFAULT_GROUP" });
                    setRegisterOpen(true);
                  }}
                >
                  <Plus className="w-3.5 h-3.5" />
                  <span>{nt("btn.registerInstance")}</span>
                </Button>
              )}
              {activeTab === "namespaces" && (
                <Button
                  size="sm"
                  variant="primary"
                  onClick={() => {
                    setEditingNs(null);
                    setNsDrawerOpen(true);
                  }}
                >
                  <Plus className="w-3.5 h-3.5" />
                  <span>{nt("btn.newNamespace")}</span>
                </Button>
              )}
              <Button size="sm" onClick={() => void st.handleSeedDemo()}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{t("common.seedDemo")}</span>
              </Button>
              {(st.overview?.configs_count ?? 0) + (st.overview?.services_count ?? 0) > 0 && (
                <Button size="sm" variant="danger" onClick={() => setConfirmClearOpen(true)}>
                  <Trash2 className="w-3.5 h-3.5" />
                  <span>{nt("btn.clearAll")}</span>
                </Button>
              )}
            </div>
          ) : undefined
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
      >
        {activeTab === "quickstart" ? (
          <NacosQuickStartTab
            service={service}
            overview={st.overview}
            running={running}
            host={host}
            port={port}
            grpcPort={grpcPort}
            onSeedDemo={() => void st.handleSeedDemo()}
            onCopy={onCopy}
          />
        ) : activeTab === "services" ? (
          <NacosServicesTab
            services={st.services}
            total={st.servicesTotal}
            query={st.serviceQuery}
            onQueryChange={st.setServiceQuery}
            selectedService={st.selectedService}
            onSelectService={(svc) =>
              void st.loadServiceDetail(svc.namespace_id, svc.group_name, svc.service_name)
            }
            onCloseDrawer={() => st.setSelectedService(null)}
            onOpenRegister={(svcName, group) => {
              setRegisterDefaults({
                service: svcName || "",
                group: group || "DEFAULT_GROUP",
              });
              setRegisterOpen(true);
            }}
            onUpdateInstance={st.handleUpdateInstance}
            onDeregisterInstance={st.handleDeregisterInstance}
            onDeleteService={st.handleDeleteService}
          />
        ) : activeTab === "namespaces" ? (
          <NacosNamespacesTab
            namespaces={st.namespaces}
            selectedNs={st.selectedNs}
            onSelectNs={(ns) => {
              st.setSelectedNs(ns);
              handleTabChange("configs");
            }}
            onEditNs={(ns) => {
              setEditingNs(ns);
              setNsDrawerOpen(true);
            }}
            onDeleteNs={(ns) => setPendingDeleteNs(ns)}
          />
        ) : (
          <SplitBrowser
            filter={st.configQuery}
            filterPlaceholder={nt("search.configs")}
            filterResetValue=""
            liveFilter={true}
            onFilterChange={st.setConfigQuery}
            onFilterSubmit={() => void st.loadAll(false)}
            countLabel={`${st.configsTotal}`}
            defaultLeftWidth={316}
            items={browserItems}
            selectedId={st.selectedConfigId}
            emptyText={nt("empty.configs")}
            onSelect={st.setSelectedConfigId}
            detailHeader={
              <NacosConfigHeader
                detail={st.configDetail}
                dirty={configDirty}
                saving={savingConfig}
                onSave={() => void handleSaveCurrentConfig()}
                onDiscard={handleDiscardDraft}
                onOpenHistory={() => setHistoryOpen(true)}
                onCopy={onCopy}
                onRequestDelete={(group, dataId) => setPendingDeleteCfg({ group, dataId })}
              />
            }
            detailBody={
              <NacosConfigBody
                detail={st.configDetail}
                loading={st.detailLoading}
                content={draftContent}
                cfgType={draftType}
                desc={draftDesc}
                appName={draftAppName}
                tags={draftTags}
                onContentChange={setDraftContent}
                onTypeChange={setDraftType}
                onDescChange={setDraftDesc}
                onAppNameChange={setDraftAppName}
                onTagsChange={setDraftTags}
                onSaveShortcut={() => {
                  if (configDirty && !savingConfig) void handleSaveCurrentConfig();
                }}
                onCopy={onCopy}
              />
            }
          />
        )}
      </WorkbenchShell>

      <CreateConfigDrawer
        open={createCfgOpen}
        defaultNamespace={st.selectedNs}
        namespaces={st.namespaces}
        onSubmit={st.handlePublishConfig}
        onClose={() => setCreateCfgOpen(false)}
      />

      <NacosHistoryDrawer
        open={historyOpen}
        detail={st.configDetail}
        onRollback={st.handleRollback}
        onCopy={onCopy}
        onClose={() => setHistoryOpen(false)}
      />

      <RegisterInstanceDrawer
        open={registerOpen}
        defaultService={registerDefaults.service}
        defaultGroup={registerDefaults.group}
        onSubmit={st.handleRegisterInstance}
        onClose={() => setRegisterOpen(false)}
      />

      <NamespaceDrawer
        open={nsDrawerOpen}
        editing={editingNs}
        onCreate={st.handleCreateNamespace}
        onUpdate={st.handleUpdateNamespace}
        onClose={() => setNsDrawerOpen(false)}
      />

      <DangerConfirmModal
        open={pendingDeleteCfg !== null}
        title={nt("cfg.deleteTitle")}
        desc={
          pendingDeleteCfg
            ? nt("cfg.deleteDesc", {
                group: pendingDeleteCfg.group,
                dataId: pendingDeleteCfg.dataId,
              })
            : ""
        }
        confirmLabel={nt("btn.delete")}
        onConfirm={async () => {
          if (pendingDeleteCfg) {
            await st.handleDeleteConfig(pendingDeleteCfg.group, pendingDeleteCfg.dataId);
          }
        }}
        onClose={() => setPendingDeleteCfg(null)}
      />

      <DangerConfirmModal
        open={pendingDeleteNs !== null}
        title={nt("ns.deleteTitle")}
        desc={
          pendingDeleteNs
            ? nt("ns.deleteDesc", {
                name: pendingDeleteNs.namespaceShowName || pendingDeleteNs.namespace,
              })
            : ""
        }
        confirmLabel={nt("btn.delete")}
        onConfirm={async () => {
          if (pendingDeleteNs) {
            await st.handleDeleteNamespace(pendingDeleteNs);
          }
        }}
        onClose={() => setPendingDeleteNs(null)}
      />

      <DangerConfirmModal
        open={confirmClearOpen}
        title={nt("clear.title")}
        desc={nt("clear.desc")}
        confirmLabel={nt("clear.confirm")}
        onConfirm={st.handleClearAll}
        onClose={() => setConfirmClearOpen(false)}
      />
    </>
  );
}
