import { useEffect, useState } from "react";
import { Check, Copy, Eye, EyeOff, Plus, Trash2 } from "lucide-react";
import type { ProjectSummary, ServiceMeta, ServiceSnapshot } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import { Button, IconButton, Modal, SlideDrawer, StatusPill } from "@/components/ui";
import { useI18n } from "@/i18n";

const VALID_NAMESPACE_RE = /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$/;

function isSecretOption(key: string): boolean {
  const lower = key.toLowerCase();
  return lower.includes("password") || lower.includes("secret") || lower.includes("token");
}

function clampOptionInt(value: unknown, fallback: number, min: number, max: number): number {
  const n = typeof value === "number" ? value : Number(value);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, Math.trunc(n)));
}

function formatEstimateDuration(seconds: number, locale: "zh" | "en"): string {
  if (!Number.isFinite(seconds) || seconds < 1) {
    return locale === "zh" ? "不足 1 秒" : "< 1s";
  }
  const s = Math.floor(seconds);
  if (s < 60) {
    return locale === "zh" ? `约 ${s} 秒` : `≈ ${s}s`;
  }
  if (s < 3600) {
    const mins = Math.floor(s / 60);
    const remSec = s % 60;
    if (locale === "zh") {
      return remSec > 0 && mins < 10 ? `约 ${mins} 分钟 ${remSec} 秒` : `约 ${mins} 分钟`;
    }
    return remSec > 0 && mins < 10 ? `≈ ${mins}m ${remSec}s` : `≈ ${mins}m`;
  }
  if (s < 86400) {
    const hours = Math.floor(s / 3600);
    const mins = Math.floor((s % 3600) / 60);
    if (locale === "zh") {
      return mins > 0 ? `约 ${hours} 小时 ${mins} 分钟` : `约 ${hours} 小时`;
    }
    return mins > 0 ? `≈ ${hours}h ${mins}m` : `≈ ${hours}h`;
  }
  const days = Math.floor(s / 86400);
  const hours = Math.floor((s % 86400) / 3600);
  if (locale === "zh") {
    return hours > 0 ? `约 ${days} 天 ${hours} 小时` : `约 ${days} 天`;
  }
  return hours > 0 ? `≈ ${days}d ${hours}h` : `≈ ${days}d`;
}

function OtlpCapacityCard({
  options,
  runningServiceCount,
}: {
  options: Record<string, unknown>;
  runningServiceCount: number;
}) {
  const { locale, t } = useI18n();

  const selfMonitor = options.self_monitor !== undefined ? Boolean(options.self_monitor) : true;
  const scrapeIntervalSec = clampOptionInt(options.scrape_interval_sec, 5, 1, 300);
  const maxSpans = clampOptionInt(options.max_spans, 50000, 100, 500000);
  const maxMetrics = clampOptionInt(options.max_metrics, 50000, 100, 500000);
  const maxLogs = clampOptionInt(options.max_logs, 50000, 100, 500000);
  const retentionHours = clampOptionInt(options.retention_hours, 168, 0, 8760);

  const engines = Math.max(1, runningServiceCount);
  const pointsPerScrape = 3 + engines * 6;
  const maxScrapes = Math.floor(maxMetrics / pointsPerScrape);
  const metricWindowSec = maxScrapes * scrapeIntervalSec;
  const retentionSec = retentionHours > 0 ? retentionHours * 3600 : Number.POSITIVE_INFINITY;
  const effectiveMetricSec = Math.min(metricWindowSec, retentionSec);
  const cappedByMetrics = metricWindowSec < retentionSec;

  const estTraces = Math.floor(maxSpans / 5);
  const peakMemMB = (maxSpans * 0.7 + maxMetrics * 0.35 + maxLogs * 0.5) / 1024;
  const formattedMemMB =
    peakMemMB >= 100 ? Math.round(peakMemMB).toLocaleString("en-US") : peakMemMB.toFixed(1);

  return (
    <div className="rounded-[9px] border border-line bg-subtle p-3 flex flex-col gap-2.5">
      <div className="flex items-center justify-between gap-2 flex-wrap">
        <div className="flex items-center gap-1.5 min-w-0">
          <span
            className="w-1.5 h-1.5 rounded-full shrink-0"
            style={{ background: "var(--engine-otlp)" }}
          />
          <span className="text-[11px] font-semibold uppercase tracking-[0.06em] text-muted">
            {t("modal.otlpEstTitle")}
          </span>
        </div>
        <span className="text-[11px] font-mono tnum text-muted bg-surface border border-line px-1.5 py-0.5 rounded-[5px]">
          {t("modal.otlpEstPeakMem", { mb: formattedMemMB })}
        </span>
      </div>

      {selfMonitor ? (
        <div className="flex flex-col gap-1.5">
          <div className="flex items-baseline justify-between gap-2">
            <span className="text-[12px] text-muted">{t("modal.otlpEstMetricWindow")}</span>
            <span className="text-[13px] font-semibold font-mono tnum text-ink">
              {formatEstimateDuration(effectiveMetricSec, locale)}
            </span>
          </div>
          <div className="text-[11px] font-mono tnum text-faint leading-relaxed">
            {t("modal.otlpEstBreakdown", {
              interval: scrapeIntervalSec,
              engines,
              points: pointsPerScrape,
              scrapes: maxScrapes.toLocaleString("en-US"),
            })}
          </div>
          <div
            className={`text-[11.5px] leading-snug rounded-[6px] px-2.5 py-1.5 border ${
              cappedByMetrics
                ? "text-warn bg-warn-soft border-warn/20"
                : "text-ok bg-ok-soft border-ok/20"
            }`}
          >
            {cappedByMetrics
              ? t("modal.otlpEstCappedByMetrics")
              : t("modal.otlpEstCappedByRetention", { hours: retentionHours })}
          </div>
        </div>
      ) : (
        <div className="text-[11.5px] leading-snug text-muted bg-surface border border-line rounded-[6px] px-2.5 py-1.5 tnum">
          {t("modal.otlpEstSelfMonOff", {
            maxMetrics: maxMetrics.toLocaleString("en-US"),
          })}
        </div>
      )}

      <div className="pt-2 border-t border-line flex flex-col gap-1.5 text-[11.5px]">
        <div className="flex items-baseline justify-between gap-2 flex-wrap">
          <span className="text-muted">{t("modal.otlpEstSpansLabel")}</span>
          <span className="font-mono tnum text-ink">
            {t("modal.otlpEstSpansValue", {
              spans: maxSpans.toLocaleString("en-US"),
              traces: estTraces.toLocaleString("en-US"),
            })}
          </span>
        </div>
        <div className="flex items-baseline justify-between gap-2 flex-wrap">
          <span className="text-muted">{t("modal.otlpEstLogsLabel")}</span>
          <span className="font-mono tnum text-ink">
            {t("modal.otlpEstLogsValue", {
              logs: maxLogs.toLocaleString("en-US"),
            })}
          </span>
        </div>
      </div>
    </div>
  );
}

export function ServiceConfigDrawer({
  service,
  runningServiceCount = 0,
  onClose,
  onSave,
}: {
  service: ServiceSnapshot | null;
  runningServiceCount?: number;
  onClose: () => void;
  onSave: (
    type: string,
    payload: { host: string; port: number; options: Record<string, unknown> },
  ) => Promise<void>;
}) {
  const { t, optionLabel, optionDescription } = useI18n();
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
      title={t("modal.configureService", { name: service.meta.display_name })}
      subtitle={`${service.meta.protocol} · ${service.meta.engine}`}
      headerActions={<StatusPill state={service.state} />}
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button type="submit" form={formId} variant="primary" disabled={saving}>
            {saving ? t("common.saving") : t("modal.saveAndApply")}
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
            {t("modal.networkEndpoint")}
          </div>
          <div className="grid grid-cols-[1fr_120px] gap-2.5">
            <label className="flex flex-col gap-1">
              <span className="text-[12px] font-medium text-muted">{t("modal.bindHost")}</span>
              <input
                type="text"
                required
                value={host}
                onChange={(e) => setHost(e.target.value)}
                className="field-input font-mono"
              />
            </label>
            <label className="flex flex-col gap-1">
              <span className="text-[12px] font-medium text-muted">{t("modal.port")}</span>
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
              {t("modal.engineOptions")}
            </div>
            {(service.meta.options ?? []).map((opt) => {
              const val = options[opt.key];
              const optLabel = optionLabel(service.meta.type, opt.key, opt.label);
              const optDesc = optionDescription(service.meta.type, opt.key, opt.description);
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
                      <span className="text-[12.5px] font-medium text-ink">{optLabel}</span>
                      {optDesc && <span className="text-[11.5px] text-muted">{optDesc}</span>}
                    </span>
                  </label>
                );
              }
              if (opt.type === "select") {
                return (
                  <label key={opt.key} className="flex flex-col gap-1">
                    <span className="text-[12px] font-medium text-muted">{optLabel}</span>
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
                    {optDesc && <span className="text-[11.5px] text-faint">{optDesc}</span>}
                  </label>
                );
              }
              const isSecret = opt.type !== "int" && isSecretOption(opt.key);
              const revealed = Boolean(revealedSecrets[opt.key]);
              return (
                <label key={opt.key} className="flex flex-col gap-1">
                  <span className="text-[12px] font-medium text-muted">{optLabel}</span>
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
                        aria-label={
                          revealed
                            ? t("modal.hideField", { label: optLabel })
                            : t("modal.showField", { label: optLabel })
                        }
                        title={revealed ? t("modal.hideValue") : t("modal.showValue")}
                        className="absolute right-2 p-1 rounded text-faint hover:text-ink bg-transparent border-0 cursor-pointer"
                      >
                        {revealed ? <EyeOff className="w-3.5 h-3.5" /> : <Eye className="w-3.5 h-3.5" />}
                      </button>
                    )}
                  </div>
                  {optDesc && <span className="text-[11.5px] text-faint">{optDesc}</span>}
                </label>
              );
            })}
            {service.meta.type === "otlp" && (
              <OtlpCapacityCard options={options} runningServiceCount={runningServiceCount} />
            )}
          </div>
        )}

        <div className="pt-3 border-t border-line flex flex-col gap-1">
          <div className="text-[11px] font-semibold uppercase tracking-[0.06em] text-faint">
            {t("modal.dataDirectory")}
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
  const { t } = useI18n();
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
      setError(t("modal.nsNameRequired"));
      return;
    }
    if (!VALID_NAMESPACE_RE.test(trimmedName)) {
      setError(t("modal.nsNameInvalid"));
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
    <Modal open={open} title={t("modal.newNamespaceTitle")} onClose={onClose}>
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
          <span className="text-[12px] font-medium text-muted">{t("modal.nsNameLabel")}</span>
          <input
            autoFocus
            type="text"
            required
            placeholder={t("modal.nsNamePlaceholder")}
            value={name}
            onChange={(e) => {
              setName(e.target.value);
              setError(null);
            }}
            className={`field-input font-mono ${isNameInvalid ? "!border-err" : ""}`}
          />
          {isNameInvalid ? (
            <span className="text-[11px] text-err">{t("modal.nsNameHintError")}</span>
          ) : (
            <span className="text-[11px] text-faint">
              {t("modal.nsNameHintPrefix")}
              <code className="font-mono">namespaces/{trimmedName || "<ns>"}.json</code>
            </span>
          )}
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{t("modal.descriptionLabel")}</span>
          <input
            type="text"
            placeholder={t("modal.nsDescPlaceholder")}
            value={description}
            onChange={(e) => setDescription(e.target.value)}
            className="field-input"
          />
        </label>
        {availableServices.length > 0 && (
          <div className="flex flex-col gap-1.5">
            <span className="text-[12px] font-medium text-muted">
              {t("modal.rememberedMiddlewares")}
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
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button type="submit" variant="primary" disabled={saving}>
            {saving ? t("modal.creating") : t("modal.createAndActivate")}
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
  const { t } = useI18n();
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

                    <div className="flex flex-col gap-1.5">
                      <span className="text-[11.5px] font-medium text-muted">
                        {t("modal.rememberedMiddlewaresShort")}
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

                {isDeleting && (
                  <div className="pt-2 border-t border-line flex flex-col gap-2.5 bg-err-soft/40 -mx-3.5 -mb-3.5 px-3.5 py-3 rounded-b-[10px]">
                    <div className="text-[12px] text-ink font-medium">
                      {t("modal.deleteNsPromptPrefix")}
                      <code className="font-mono">{p.name}</code>
                      {t("modal.deleteNsPromptMid")}
                      <code className="font-mono">{p.name}.json</code>
                      {t("modal.deleteNsPromptSuffix")}
                    </div>
                    <label className="flex items-center gap-2 text-[12px] text-muted cursor-pointer">
                      <input
                        type="checkbox"
                        checked={purgeData}
                        onChange={(e) => setPurgeData(e.target.checked)}
                        className="w-3.5 h-3.5 accent-accent"
                      />
                      <span>{t("modal.purgeDataLabel")}</span>
                    </label>
                    <div className="flex justify-end gap-2">
                      <Button size="xs" onClick={() => setDeletingName(null)}>
                        {t("common.cancel")}
                      </Button>
                      <Button
                        size="xs"
                        variant="danger"
                        disabled={deleting}
                        onClick={() => void handleConfirmDelete(p.name)}
                      >
                        {deleting ? t("common.deleting") : t("modal.confirmDelete")}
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
