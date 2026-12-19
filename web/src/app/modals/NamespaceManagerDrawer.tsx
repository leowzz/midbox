import { useCallback, useEffect, useRef, useState } from "react";
import { Copy, Plus, Trash2 } from "lucide-react";
import { api, formatBytes } from "@/api/client";
import type {
  OrphanedProjectData,
  ProjectStorageOverview,
  ProjectSummary,
  ServiceMeta,
} from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import { Button, IconButton, SlideDrawer, StatusPill } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { namespaceDataMessages } from "@/i18n/messages/namespaceData";
import { MiddlewareSelector } from "./MiddlewareSelector";
import { OrphanedDataSection } from "./OrphanedDataSection";

export function NamespaceManagerDrawer({
  open,
  activeProject,
  projects,
  availableServices,
  namespacesDir,
  onClose,
  onCopy,
  onActivate,
  onNewNamespace,
  onUpdateNamespace,
  onDeleteNamespace,
  onRestoreOrphaned,
  onDeleteOrphaned,
}: {
  open: boolean;
  activeProject: string;
  projects: ProjectSummary[];
  availableServices: ServiceMeta[];
  namespacesDir: string;
  onClose: () => void;
  onCopy: (text: string, label?: string) => void;
  onActivate: (name: string) => Promise<void>;
  onNewNamespace: () => void;
  onUpdateNamespace: (
    name: string,
    payload: { description: string; enabled_services: string[]; sync_running: boolean },
  ) => Promise<void>;
  onDeleteNamespace: (name: string, purge: boolean) => Promise<void>;
  onRestoreOrphaned: (item: OrphanedProjectData) => Promise<void>;
  onDeleteOrphaned: (name: string) => Promise<void>;
}) {
  const { t } = useI18n();
  const dt = useScopedT(namespaceDataMessages);
  const [editingName, setEditingName] = useState<string | null>(null);
  const [editDesc, setEditDesc] = useState("");
  const [editEnabled, setEditEnabled] = useState<string[]>([]);
  const [syncRunning, setSyncRunning] = useState(true);
  const [saving, setSaving] = useState(false);

  const [deletingName, setDeletingName] = useState<string | null>(null);
  const [purgeData, setPurgeData] = useState(false);
  const [deleting, setDeleting] = useState(false);
  const [storage, setStorage] = useState<ProjectStorageOverview | null>(null);
  const storageReqRef = useRef(0);

  const loadStorage = useCallback(async () => {
    const reqId = ++storageReqRef.current;
    try {
      const res = await api.projectStorage();
      if (reqId === storageReqRef.current) {
        setStorage(res);
      }
    } catch {
      // ignore transient inspection failures
    }
  }, []);

  useEffect(() => {
    if (!open) {
      setEditingName(null);
      setDeletingName(null);
      setPurgeData(false);
      return;
    }
    void loadStorage();
  }, [open, loadStorage]);

  const startEdit = (p: ProjectSummary) => {
    setDeletingName(null);
    setEditingName(p.name);
    setEditDesc(p.description || "");
    setEditEnabled(p.enabled_services ?? []);
    setSyncRunning(p.name === activeProject);
  };

  const handleSaveEdit = async (name: string) => {
    setSaving(true);
    try {
      await onUpdateNamespace(name, {
        description: editDesc,
        enabled_services: editEnabled,
        sync_running: syncRunning,
      });
      setEditingName(null);
    } finally {
      setSaving(false);
    }
  };

  const handleConfirmDelete = async (name: string, hasDataDir: boolean) => {
    setDeleting(true);
    try {
      await onDeleteNamespace(name, hasDataDir && purgeData);
      setDeletingName(null);
      setPurgeData(false);
      await loadStorage();
    } finally {
      setDeleting(false);
    }
  };

  const handleRestoreOrphaned = async (item: OrphanedProjectData) => {
    await onRestoreOrphaned(item);
    await loadStorage();
  };

  const handleDeleteOrphaned = async (name: string) => {
    await onDeleteOrphaned(name);
    await loadStorage();
  };

  return (
    <SlideDrawer
      open={open}
      size="lg"
      title={t("modal.nsManagerTitle")}
      subtitle={t("modal.nsManagerSubtitle")}
      headerActions={
        <Button size="sm" variant="primary" onClick={onNewNamespace}>
          <Plus className="w-3.5 h-3.5" />
          <span>{t("common.new")}</span>
        </Button>
      }
      onClose={onClose}
    >
      <div className="flex flex-col gap-3.5">
        {namespacesDir && (
          <div className="bg-subtle border border-line rounded-[8px] px-3 py-2 flex items-center justify-between gap-2">
            <div className="min-w-0">
              <div className="text-[10.5px] font-semibold uppercase tracking-[0.06em] text-faint">
                {t("modal.nsConfigDir")}
              </div>
              <code className="block text-[11.5px] font-mono text-muted truncate mt-0.5">
                {namespacesDir}
              </code>
            </div>
            <IconButton
              subtle
              onClick={() => onCopy(namespacesDir, t("modal.copiedNsDir"))}
              title={t("modal.copyNsDir")}
              aria-label={t("modal.copyNsDir")}
            >
              <Copy className="w-3.5 h-3.5" />
            </IconButton>
          </div>
        )}

        <div className="flex flex-col gap-2.5">
          {projects.map((p) => {
            const isActive = p.name === activeProject;
            const isEditing = editingName === p.name;
            const isDeleting = deletingName === p.name;
            const remembered = p.enabled_services ?? [];

            return (
              <div
                key={p.name}
                className={`rounded-[10px] border p-3.5 flex flex-col gap-2.5 transition-colors ${
                  isActive
                    ? "bg-surface border-line-strong shadow-xs"
                    : "bg-surface border-line"
                }`}
              >
                <div className="flex items-start justify-between gap-2 flex-wrap">
                  <div className="min-w-0">
                    <div className="flex items-center gap-2 flex-wrap">
                      <span className="font-mono text-[13.5px] font-semibold text-ink">
                        {p.name}
                      </span>
                      {isActive && <StatusPill state="running" label={t("modal.activeBadge")} />}
                      <span className="text-[11px] font-mono text-faint tnum">
                        {t("modal.nsStats", {
                          running: p.running_count,
                          remembered: remembered.length,
                        })}
                      </span>
                    </div>
                    {p.description && !isEditing && (
                      <div className="text-[12px] text-muted mt-0.5">{p.description}</div>
                    )}
                  </div>

                  <div className="flex items-center gap-1.5 shrink-0">
                    {!isActive && (
                      <Button
                        size="xs"
                        variant="primary"
                        onClick={() => void onActivate(p.name)}
                      >
                        {t("modal.switch")}
                      </Button>
                    )}
                    <Button
                      size="xs"
                      onClick={() => (isEditing ? setEditingName(null) : startEdit(p))}
                    >
                      {isEditing ? t("common.cancel") : t("common.edit")}
                    </Button>
                    {p.name !== "default" && (
                      <IconButton
                        subtle
                        onClick={() => {
                          setEditingName(null);
                          setDeletingName(isDeleting ? null : p.name);
                          setPurgeData(false);
                        }}
                        title={t("modal.deleteNsAria", { name: p.name })}
                        aria-label={t("modal.deleteNsAria", { name: p.name })}
                      >
                        <Trash2 className="w-3.5 h-3.5 text-err" />
                      </IconButton>
                    )}
                  </div>
                </div>

                {p.config_path && (
                  <div className="flex items-center justify-between gap-2 bg-code border border-line rounded-[6px] px-2.5 py-1.5">
                    <code className="text-[11px] font-mono text-muted truncate">
                      {p.config_path}
                    </code>
                    <button
                      type="button"
                      onClick={() => onCopy(p.config_path!, t("modal.copiedNsPath", { name: p.name }))}
                      className="text-[11px] text-muted hover:text-ink bg-transparent border-0 cursor-pointer inline-flex items-center gap-1 shrink-0"
                    >
                      <Copy className="w-3 h-3" />
                      <span>{t("common.copy")}</span>
                    </button>
                  </div>
                )}

                {!isEditing && (
                  <div className="flex items-center gap-1.5 flex-wrap">
                    <span className="text-[11px] text-faint">{t("modal.rememberedPrefix")}</span>
                    {remembered.length > 0 ? (
                      remembered.map((svcType) => (
                        <span
                          key={svcType}
                          className="inline-flex items-center gap-1.5 px-2 py-0.5 rounded-[6px] bg-subtle border border-line text-[11.5px] font-mono text-ink"
                        >
                          <EngineLogo type={svcType} size={13} />
                          <span>{svcType}</span>
                        </span>
                      ))
                    ) : (
                      <span className="text-[11.5px] text-faint">{t("modal.noneManual")}</span>
                    )}
                  </div>
                )}

                {isEditing && (
                  <div className="pt-2 border-t border-line flex flex-col gap-3">
                    <label className="flex flex-col gap-1">
                      <span className="text-[11.5px] font-medium text-muted">
                        {t("modal.descriptionLabel")}
                      </span>
                      <input
                        type="text"
                        value={editDesc}
                        onChange={(e) => setEditDesc(e.target.value)}
                        placeholder={t("modal.optionalDescPlaceholder")}
                        className="field-input text-[12.5px]"
                      />
                    </label>

                    <MiddlewareSelector
                      services={availableServices}
                      selected={editEnabled}
                      onChange={setEditEnabled}
                      label={t("modal.rememberedMiddlewaresShort")}
                      compact
                    />

                    <label className="flex items-center gap-2 text-[12px] text-muted cursor-pointer">
                      <input
                        type="checkbox"
                        checked={syncRunning}
                        onChange={(e) => setSyncRunning(e.target.checked)}
                        className="w-3.5 h-3.5 accent-accent"
                      />
                      <span>{t("modal.syncRunningLabel")}</span>
                    </label>

                    <div className="flex justify-end gap-2">
                      <Button size="xs" onClick={() => setEditingName(null)}>
                        {t("common.cancel")}
                      </Button>
                      <Button
                        size="xs"
                        variant="primary"
                        disabled={saving}
                        onClick={() => void handleSaveEdit(p.name)}
                      >
                        {saving ? t("common.saving") : t("modal.saveNamespace")}
                      </Button>
                    </div>
                  </div>
                )}

                {isDeleting && (() => {
                  const dataUsage = storage?.project_data?.[p.name];
                  const hasDataDir = dataUsage ? dataUsage.exists : true;
                  return (
                    <div className="pt-2 border-t border-line flex flex-col gap-2.5 bg-err-soft/40 -mx-3.5 -mb-3.5 px-3.5 py-3 rounded-b-[10px]">
                      <div className="text-[12px] text-ink font-medium">
                        {t("modal.deleteNsPromptPrefix")}
                        <code className="font-mono">{p.name}</code>
                        {t("modal.deleteNsPromptMid")}
                        <code className="font-mono">{p.name}.json</code>
                        {t("modal.deleteNsPromptSuffix")}
                      </div>
                      {hasDataDir ? (
                        <div className="flex flex-col gap-1.5">
                          <label className="flex items-center gap-2 text-[12px] text-muted cursor-pointer">
                            <input
                              type="checkbox"
                              checked={purgeData}
                              onChange={(e) => setPurgeData(e.target.checked)}
                              className="w-3.5 h-3.5 accent-accent"
                            />
                            <span>
                              {dataUsage
                                ? dt("delete.purgeWithSize", {
                                    size: formatBytes(dataUsage.size_bytes),
                                  })
                                : t("modal.purgeDataLabel")}
                            </span>
                          </label>
                          {dataUsage?.data_dir && (
                            <code className="text-[11px] font-mono text-faint pl-5.5 truncate">
                              {dataUsage.data_dir}
                            </code>
                          )}
                          {!purgeData && (
                            <p className="m-0 pl-5.5 text-[11px] text-faint leading-relaxed">
                              {dt("delete.keepHint")}
                            </p>
                          )}
                        </div>
                      ) : (
                        <div className="text-[11.5px] text-muted">
                          {dt("delete.noDataDir")}
                        </div>
                      )}
                      <div className="flex justify-end gap-2">
                        <Button size="xs" onClick={() => setDeletingName(null)}>
                          {t("common.cancel")}
                        </Button>
                        <Button
                          size="xs"
                          variant="danger"
                          disabled={deleting}
                          onClick={() => void handleConfirmDelete(p.name, hasDataDir)}
                        >
                          {deleting ? t("common.deleting") : t("modal.confirmDelete")}
                        </Button>
                      </div>
                    </div>
                  );
                })()}
              </div>
            );
          })}
        </div>

        <OrphanedDataSection
          items={storage?.orphaned ?? []}
          onCopy={onCopy}
          onRestore={handleRestoreOrphaned}
          onDelete={handleDeleteOrphaned}
        />
      </div>
    </SlideDrawer>
  );
}
