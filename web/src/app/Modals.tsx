import { useEffect, useState } from "react";
import { Check, Copy, Eye, EyeOff, Plus, Trash2 } from "lucide-react";
import type { ProjectSummary, ServiceMeta, ServiceSnapshot } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import { Button, IconButton, Modal, SlideDrawer, StatusPill } from "@/components/ui";

const VALID_NAMESPACE_RE = /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$/;

function isSecretOption(key: string): boolean {
  const lower = key.toLowerCase();
  return lower.includes("password") || lower.includes("secret") || lower.includes("token");
}

export function ServiceConfigDrawer({
  service,
  onClose,
  onSave,
}: {
  service: ServiceSnapshot | null;
  onClose: () => void;
  onSave: (
    type: string,
    payload: { host: string; port: number; options: Record<string, unknown> },
  ) => Promise<void>;
}) {
  const [host, setHost] = useState("");
  const [port, setPort] = useState(0);
  const [options, setOptions] = useState<Record<string, unknown>>({});
  const [revealedSecrets, setRevealedSecrets] = useState<Record<string, boolean>>({});
  const [error, setError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

  useEffect(() => {
    if (!service) return;
    setHost(service.host);
    setPort(service.port);
    setError(null);
    setRevealedSecrets({});
    const next: Record<string, unknown> = {};
    for (const opt of service.meta.options ?? []) {
      next[opt.key] = service.options?.[opt.key] ?? opt.default ?? "";
    }
    setOptions(next);
  }, [service]);

  if (!service) return null;

  const formId = `svc-config-form-${service.meta.type}`;

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setError(null);
    setSaving(true);
    try {
      await onSave(service.meta.type, { host: host.trim(), port: Number(port), options });
      onClose();
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setSaving(false);
    }
  };

  return (
    <SlideDrawer
      open={Boolean(service)}
      title={`Configure ${service.meta.display_name}`}
      subtitle={`${service.meta.protocol} · ${service.meta.engine}`}
      headerActions={<StatusPill state={service.state} />}
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>Cancel</Button>
          <Button type="submit" form={formId} variant="primary" disabled={saving}>
            {saving ? "Saving..." : "Save & Apply"}
          </Button>
        </>
      }
    >
      <form id={formId} onSubmit={handleSubmit} className="flex flex-col gap-4">
        {error && (
          <div
            role="alert"
            className="text-[12px] text-err bg-err-soft border border-err/25 px-3 py-2 rounded-[8px] font-mono break-words"
          >
            {error}
          </div>
        )}
        <div className="flex flex-col gap-2.5">
          <div className="text-[11px] font-semibold uppercase tracking-[0.06em] text-faint">
            Network Endpoint
          </div>
          <div className="grid grid-cols-[1fr_120px] gap-2.5">
            <label className="flex flex-col gap-1">
              <span className="text-[12px] font-medium text-muted">Bind Host</span>
              <input
                type="text"
                required
                value={host}
                onChange={(e) => setHost(e.target.value)}
                className="field-input font-mono"
              />
            </label>
            <label className="flex flex-col gap-1">
              <span className="text-[12px] font-medium text-muted">Port</span>
              <input
                type="number"
                min={1}
                max={65535}
                required
                value={port}
                onChange={(e) => setPort(Number(e.target.value))}
                className="field-input font-mono"
              />
            </label>
          </div>
        </div>

        {(service.meta.options ?? []).length > 0 && (
          <div className="flex flex-col gap-3 pt-3 border-t border-line">
            <div className="text-[11px] font-semibold uppercase tracking-[0.06em] text-faint">
              Engine Options
            </div>
            {(service.meta.options ?? []).map((opt) => {
              const val = options[opt.key];
              if (opt.type === "bool") {
                return (
                  <label
                    key={opt.key}
                    className="flex items-start gap-2.5 cursor-pointer p-2.5 rounded-[8px] border border-line bg-subtle"
                  >
                    <input
                      type="checkbox"
                      checked={Boolean(val)}
                      onChange={(e) => setOptions((o) => ({ ...o, [opt.key]: e.target.checked }))}
                      className="w-4 h-4 mt-0.5 accent-accent shrink-0"
                    />
                    <span className="flex flex-col gap-0.5 min-w-0">
                      <span className="text-[12.5px] font-medium text-ink">{opt.label}</span>
                      {opt.description && (
                        <span className="text-[11.5px] text-muted">{opt.description}</span>
                      )}
                    </span>
                  </label>
                );
              }
              if (opt.type === "select") {
                return (
                  <label key={opt.key} className="flex flex-col gap-1">
                    <span className="text-[12px] font-medium text-muted">{opt.label}</span>
                    <select
                      value={String(val ?? "")}
                      onChange={(e) => setOptions((o) => ({ ...o, [opt.key]: e.target.value }))}
                      className="field-input"
                    >
                      {(opt.choices ?? []).map((c) => (
                        <option key={c} value={c}>
                          {c}
                        </option>
                      ))}
                    </select>
                    {opt.description && (
                      <span className="text-[11.5px] text-faint">{opt.description}</span>
                    )}
                  </label>
                );
              }
              const isSecret = opt.type !== "int" && isSecretOption(opt.key);
              const revealed = Boolean(revealedSecrets[opt.key]);
              return (
                <label key={opt.key} className="flex flex-col gap-1">
                  <span className="text-[12px] font-medium text-muted">{opt.label}</span>
                  <div className="relative flex items-center">
                    <input
                      type={opt.type === "int" ? "number" : isSecret && !revealed ? "password" : "text"}
                      value={String(val ?? "")}
                      onChange={(e) => {
                        setError(null);
                        setOptions((o) => ({
                          ...o,
                          [opt.key]: opt.type === "int" ? Number(e.target.value) : e.target.value,
                        }));
                      }}
                      className={`field-input font-mono w-full ${isSecret ? "pr-9" : ""}`}
                    />
                    {isSecret && (
                      <button
                        type="button"
                        onClick={() =>
                          setRevealedSecrets((prev) => ({ ...prev, [opt.key]: !prev[opt.key] }))
                        }
                        aria-label={revealed ? `Hide ${opt.label}` : `Show ${opt.label}`}
                        title={revealed ? "Hide value" : "Show value"}
                        className="absolute right-2 p-1 rounded text-faint hover:text-ink bg-transparent border-0 cursor-pointer"
                      >
                        {revealed ? <EyeOff className="w-3.5 h-3.5" /> : <Eye className="w-3.5 h-3.5" />}
                      </button>
                    )}
                  </div>
                  {opt.description && (
                    <span className="text-[11.5px] text-faint">{opt.description}</span>
                  )}
                </label>
              );
            })}
          </div>
        )}

        <div className="pt-3 border-t border-line flex flex-col gap-1">
          <div className="text-[11px] font-semibold uppercase tracking-[0.06em] text-faint">
            Data Directory
          </div>
          <code className="text-[11.5px] font-mono text-muted bg-code border border-line rounded-[7px] px-2.5 py-2 break-all">
            {service.data_dir || "-"}
          </code>
        </div>
      </form>
    </SlideDrawer>
  );
}

export function NewWorkspaceModal({
  open,
  availableServices,
  onClose,
  onCreate,
}: {
  open: boolean;
  availableServices: ServiceMeta[];
  onClose: () => void;
  onCreate: (name: string, description: string, enabledServices: string[]) => Promise<void>;
}) {
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [enabledServices, setEnabledServices] = useState<string[]>(["redis"]);
  const [error, setError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

  useEffect(() => {
    if (open) {
      setName("");
      setDescription("");
      setError(null);
      setEnabledServices(
        availableServices.some((s) => s.type === "redis") ? ["redis"] : [],
      );
    }
  }, [open, availableServices]);

  const trimmedName = name.trim();
  const isNameInvalid = trimmedName.length > 0 && !VALID_NAMESPACE_RE.test(trimmedName);

  const toggleSvc = (type: string) => {
    setEnabledServices((prev) =>
      prev.includes(type) ? prev.filter((item) => item !== type) : [...prev, type],
    );
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!trimmedName) {
      setError("Namespace name is required.");
      return;
    }
    if (!VALID_NAMESPACE_RE.test(trimmedName)) {
      setError("Use 1–32 letters, digits, hyphens (-), or underscores (_), starting with a letter or digit.");
      return;
    }
    setError(null);
    setSaving(true);
    try {
      await onCreate(trimmedName, description.trim(), enabledServices);
      onClose();
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setSaving(false);
    }
  };

  return (
    <Modal open={open} title="New Namespace" onClose={onClose}>
      <form onSubmit={handleSubmit} className="p-[18px] flex flex-col gap-3.5">
        {error && (
          <div
            role="alert"
            className="text-[12px] text-err bg-err-soft border border-err/25 px-3 py-2 rounded-[8px] break-words"
          >
            {error}
          </div>
        )}
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">Namespace Name</span>
          <input
            autoFocus
            type="text"
            required
            placeholder="e.g. staging, demo-ai"
            value={name}
            onChange={(e) => {
              setName(e.target.value);
              setError(null);
            }}
            className={`field-input font-mono ${isNameInvalid ? "!border-err" : ""}`}
          />
          {isNameInvalid ? (
            <span className="text-[11px] text-err">
              Only letters, digits, hyphens (-), and underscores (_) are allowed (max 32 chars).
            </span>
          ) : (
            <span className="text-[11px] text-faint">
              Saved as standalone config file{" "}
              <code className="font-mono">namespaces/{trimmedName || "<ns>"}.json</code>
            </span>
          )}
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">Description</span>
          <input
            type="text"
            placeholder="Isolated ports, config file & data directory"
            value={description}
            onChange={(e) => setDescription(e.target.value)}
            className="field-input"
          />
        </label>
        {availableServices.length > 0 && (
          <div className="flex flex-col gap-1.5">
            <span className="text-[12px] font-medium text-muted">
              Remembered Middlewares (Auto-start on switch / boot)
            </span>
            <div className="grid grid-cols-2 gap-1.5">
              {availableServices.map((svc) => {
                const checked = enabledServices.includes(svc.type);
                return (
                  <button
                    key={svc.type}
                    type="button"
                    onClick={() => toggleSvc(svc.type)}
                    className={`flex items-center justify-between gap-2 px-2.5 py-2 rounded-[8px] border text-[12px] cursor-pointer transition-colors ${
                      checked
                        ? "bg-subtle border-accent text-ink font-medium"
                        : "bg-surface border-line text-muted hover:border-line-strong hover:text-ink"
                    }`}
                  >
                    <span className="flex items-center gap-2 min-w-0">
                      <EngineLogo type={svc.type} size={16} />
                      <span className="truncate">{svc.display_name}</span>
                    </span>
                    {checked && <Check className="w-3.5 h-3.5 text-ink shrink-0" />}
                  </button>
                );
              })}
            </div>
          </div>
        )}
        <div className="flex justify-end gap-2 mt-1">
          <Button onClick={onClose}>Cancel</Button>
          <Button type="submit" variant="primary" disabled={saving}>
            {saving ? "Creating..." : "Create & Activate"}
          </Button>
        </div>
      </form>
    </Modal>
  );
}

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
}) {
  const [editingName, setEditingName] = useState<string | null>(null);
  const [editDesc, setEditDesc] = useState("");
  const [editEnabled, setEditEnabled] = useState<string[]>([]);
  const [syncRunning, setSyncRunning] = useState(true);
  const [saving, setSaving] = useState(false);

  const [deletingName, setDeletingName] = useState<string | null>(null);
  const [purgeData, setPurgeData] = useState(false);
  const [deleting, setDeleting] = useState(false);

  useEffect(() => {
    if (!open) {
      setEditingName(null);
      setDeletingName(null);
      setPurgeData(false);
    }
  }, [open]);

  const startEdit = (p: ProjectSummary) => {
    setDeletingName(null);
    setEditingName(p.name);
    setEditDesc(p.description || "");
    setEditEnabled(p.enabled_services ?? []);
    setSyncRunning(p.name === activeProject);
  };

  const toggleEditSvc = (type: string) => {
    setEditEnabled((prev) =>
      prev.includes(type) ? prev.filter((item) => item !== type) : [...prev, type],
    );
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

  const handleConfirmDelete = async (name: string) => {
    setDeleting(true);
    try {
      await onDeleteNamespace(name, purgeData);
      setDeletingName(null);
      setPurgeData(false);
    } finally {
      setDeleting(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      size="lg"
      title="Namespace Manager"
      subtitle="Each namespace has its own JSON config file and remembers which middlewares to open."
      headerActions={
        <Button size="sm" variant="primary" onClick={onNewNamespace}>
          <Plus className="w-3.5 h-3.5" />
          <span>New</span>
        </Button>
      }
      onClose={onClose}
    >
      <div className="flex flex-col gap-3.5">
        {namespacesDir && (
          <div className="bg-subtle border border-line rounded-[8px] px-3 py-2 flex items-center justify-between gap-2">
            <div className="min-w-0">
              <div className="text-[10.5px] font-semibold uppercase tracking-[0.06em] text-faint">
                Namespaces Config Directory
              </div>
              <code className="block text-[11.5px] font-mono text-muted truncate mt-0.5">
                {namespacesDir}
              </code>
            </div>
            <IconButton
              subtle
              onClick={() => onCopy(namespacesDir, "Copied namespaces directory")}
              title="Copy namespaces directory"
              aria-label="Copy namespaces directory"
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
                      {isActive && <StatusPill state="running" label="active" />}
                      <span className="text-[11px] font-mono text-faint tnum">
                        {p.running_count} running · {remembered.length} remembered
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
                        Switch
                      </Button>
                    )}
                    <Button
                      size="xs"
                      onClick={() => (isEditing ? setEditingName(null) : startEdit(p))}
                    >
                      {isEditing ? "Cancel" : "Edit"}
                    </Button>
                    {p.name !== "default" && (
                      <IconButton
                        subtle
                        onClick={() => {
                          setEditingName(null);
                          setDeletingName(isDeleting ? null : p.name);
                          setPurgeData(false);
                        }}
                        title={`Delete namespace ${p.name}`}
                        aria-label={`Delete namespace ${p.name}`}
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
                      onClick={() => onCopy(p.config_path!, `Copied ${p.name}.json path`)}
                      className="text-[11px] text-muted hover:text-ink bg-transparent border-0 cursor-pointer inline-flex items-center gap-1 shrink-0"
                    >
                      <Copy className="w-3 h-3" />
                      <span>Copy</span>
                    </button>
                  </div>
                )}

                {!isEditing && (
                  <div className="flex items-center gap-1.5 flex-wrap">
                    <span className="text-[11px] text-faint">Remembered:</span>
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
                      <span className="text-[11.5px] text-faint">None (manual start)</span>
                    )}
                  </div>
                )}

                {isEditing && (
                  <div className="pt-2 border-t border-line flex flex-col gap-3">
                    <label className="flex flex-col gap-1">
                      <span className="text-[11.5px] font-medium text-muted">Description</span>
                      <input
                        type="text"
                        value={editDesc}
                        onChange={(e) => setEditDesc(e.target.value)}
                        placeholder="Optional namespace description"
                        className="field-input text-[12.5px]"
                      />
                    </label>

                    <div className="flex flex-col gap-1.5">
                      <span className="text-[11.5px] font-medium text-muted">
                        Remembered Middlewares
                      </span>
                      <div className="grid grid-cols-2 gap-1.5">
                        {availableServices.map((svc) => {
                          const checked = editEnabled.includes(svc.type);
                          return (
                            <button
                              key={svc.type}
                              type="button"
                              onClick={() => toggleEditSvc(svc.type)}
                              className={`flex items-center justify-between gap-2 px-2.5 py-1.5 rounded-[7px] border text-[12px] cursor-pointer transition-colors ${
                                checked
                                  ? "bg-subtle border-accent text-ink font-medium"
                                  : "bg-surface border-line text-muted hover:border-line-strong hover:text-ink"
                              }`}
                            >
                              <span className="flex items-center gap-2 min-w-0">
                                <EngineLogo type={svc.type} size={15} />
                                <span className="truncate">{svc.display_name}</span>
                              </span>
                              {checked && <Check className="w-3.5 h-3.5 text-ink shrink-0" />}
                            </button>
                          );
                        })}
                      </div>
                    </div>

                    <label className="flex items-center gap-2 text-[12px] text-muted cursor-pointer">
                      <input
                        type="checkbox"
                        checked={syncRunning}
                        onChange={(e) => setSyncRunning(e.target.checked)}
                        className="w-3.5 h-3.5 accent-accent"
                      />
                      <span>Apply running state immediately (start checked / stop unchecked)</span>
                    </label>

                    <div className="flex justify-end gap-2">
                      <Button size="xs" onClick={() => setEditingName(null)}>
                        Cancel
                      </Button>
                      <Button
                        size="xs"
                        variant="primary"
                        disabled={saving}
                        onClick={() => void handleSaveEdit(p.name)}
                      >
                        {saving ? "Saving..." : "Save Namespace"}
                      </Button>
                    </div>
                  </div>
                )}

                {isDeleting && (
                  <div className="pt-2 border-t border-line flex flex-col gap-2.5 bg-err-soft/40 -mx-3.5 -mb-3.5 px-3.5 py-3 rounded-b-[10px]">
                    <div className="text-[12px] text-ink font-medium">
                      Delete namespace <code className="font-mono">{p.name}</code> and remove{" "}
                      <code className="font-mono">{p.name}.json</code>?
                    </div>
                    <label className="flex items-center gap-2 text-[12px] text-muted cursor-pointer">
                      <input
                        type="checkbox"
                        checked={purgeData}
                        onChange={(e) => setPurgeData(e.target.checked)}
                        className="w-3.5 h-3.5 accent-accent"
                      />
                      <span>Also permanently delete persisted data directory</span>
                    </label>
                    <div className="flex justify-end gap-2">
                      <Button size="xs" onClick={() => setDeletingName(null)}>
                        Cancel
                      </Button>
                      <Button
                        size="xs"
                        variant="danger"
                        disabled={deleting}
                        onClick={() => void handleConfirmDelete(p.name)}
                      >
                        {deleting ? "Deleting..." : "Confirm Delete"}
                      </Button>
                    </div>
                  </div>
                )}
              </div>
            );
          })}
        </div>
      </div>
    </SlideDrawer>
  );
}
