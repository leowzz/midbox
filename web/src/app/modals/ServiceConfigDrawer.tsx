import { useEffect, useState } from "react";
import { ChevronDown, ChevronRight, Eye, EyeOff, Info, Loader2 } from "lucide-react";
import type { OptionSpec, ServiceSnapshot } from "@/api/types";
import { Button, SlideDrawer, StatusPill } from "@/components/ui";
import { useI18n } from "@/i18n";
import { OtlpCapacityCard } from "./OtlpCapacityCard";

function isSecretOption(key: string): boolean {
  const lower = key.toLowerCase();
  return lower.includes("password") || lower.includes("secret") || lower.includes("token");
}

function isPositiveOverride(val: unknown): boolean {
  const n = typeof val === "number" ? val : Number(val);
  return Number.isFinite(n) && n > 0;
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
  const [expandedOverrides, setExpandedOverrides] = useState<Record<string, boolean>>({});
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const [revealedSecrets, setRevealedSecrets] = useState<Record<string, boolean>>({});
  const [error, setError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

  const serviceKey = service ? `${service.project}:${service.meta.type}` : "";

  useEffect(() => {
    if (!service) return;
    setHost(service.host);
    setPort(service.port);
    setError(null);
    setRevealedSecrets({});

    const specs = service.meta.options ?? [];
    const next: Record<string, unknown> = {};
    for (const opt of specs) {
      next[opt.key] = service.options?.[opt.key] ?? opt.default ?? "";
    }

    const overridesByParent = new Map<string, OptionSpec[]>();
    for (const opt of specs) {
      if (opt.override_of) {
        const list = overridesByParent.get(opt.override_of) ?? [];
        list.push(opt);
        overridesByParent.set(opt.override_of, list);
      }
    }

    const nextExpanded: Record<string, boolean> = {};
    for (const [parentKey, children] of overridesByParent) {
      const parentSpec = specs.find((s) => s.key === parentKey);
      const childVals = children.map((c) => Number(next[c.key] ?? 0));
      const positiveVals = childVals.filter((v) => Number.isFinite(v) && v > 0);
      const allChildrenSamePositive =
        positiveVals.length === children.length &&
        positiveVals.every((v) => v === positiveVals[0]);

      if (
        allChildrenSamePositive &&
        parentSpec &&
        Number(next[parentKey]) === Number(parentSpec.default)
      ) {
        // Normalize legacy configs that set all per-signal caps identically into the shared cap.
        next[parentKey] = positiveVals[0];
        for (const c of children) {
          next[c.key] = 0;
        }
        nextExpanded[parentKey] = false;
      } else {
        const parentVal = Number(next[parentKey] ?? 0);
        const hasDistinctOverride = children.some((c) => {
          const v = Number(next[c.key] ?? 0);
          return Number.isFinite(v) && v > 0 && v !== parentVal;
        });
        nextExpanded[parentKey] = hasDistinctOverride;
      }
    }

    const hasCustomAdvanced = specs.some(
      (opt) =>
        opt.advanced &&
        !opt.override_of &&
        String(next[opt.key] ?? "") !== String(opt.default ?? ""),
    );

    setOptions(next);
    setExpandedOverrides(nextExpanded);
    setAdvancedOpen(hasCustomAdvanced);
    // Re-initialize only when opening a different service so background polls never wipe edits.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [serviceKey]);

  if (!service) return null;

  const specs = service.meta.options ?? [];
  const overridesByParent = new Map<string, OptionSpec[]>();
  const primaryOptions: OptionSpec[] = [];
  const advancedOptions: OptionSpec[] = [];

  for (const opt of specs) {
    if (opt.override_of) {
      const list = overridesByParent.get(opt.override_of) ?? [];
      list.push(opt);
      overridesByParent.set(opt.override_of, list);
    } else if (opt.advanced) {
      advancedOptions.push(opt);
    } else {
      primaryOptions.push(opt);
    }
  }

  const formId = `svc-config-form-${service.meta.type}`;
  const isRunning = service.state === "running";
  const hasDataDirOptionChanged = specs.some(
    (opt) =>
      (opt.affects_data_dir || opt.auto_snapshot_on_change) &&
      String(options[opt.key] ?? "") !== String(service.options?.[opt.key] ?? opt.default ?? ""),
  );
  const hasAutoSnapshotOptionChanged = specs.some(
    (opt) =>
      Boolean(opt.auto_snapshot_on_change) &&
      String(options[opt.key] ?? "") !== String(service.options?.[opt.key] ?? opt.default ?? ""),
  );
  const willRestart = isRunning;

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (saving) return;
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

  const renderOption = (opt: OptionSpec) => {
    const val = options[opt.key];
    const optLabel = optionLabel(service.meta.type, opt.key, opt.label);
    const optDesc = optionDescription(service.meta.type, opt.key, opt.description);
    const overrideChildren = overridesByParent.get(opt.key) ?? [];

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
    const isExpanded = Boolean(expandedOverrides[opt.key]);

    return (
      <div key={opt.key} className="flex flex-col gap-1.5">
        <div className="flex items-center justify-between gap-2">
          <label htmlFor={`opt-${opt.key}`} className="text-[12px] font-medium text-muted">
            {optLabel}
          </label>
          {overrideChildren.length > 0 && (
            <button
              type="button"
              onClick={() => {
                if (isExpanded) {
                  setOptions((prev) => {
                    const next = { ...prev };
                    for (const child of overrideChildren) {
                      next[child.key] = 0;
                    }
                    return next;
                  });
                  setExpandedOverrides((prev) => ({ ...prev, [opt.key]: false }));
                } else {
                  setExpandedOverrides((prev) => ({ ...prev, [opt.key]: true }));
                }
              }}
              className="inline-flex items-center gap-1 text-[11.5px] font-medium text-muted hover:text-ink bg-transparent border-0 p-0 cursor-pointer"
            >
              {isExpanded ? (
                <ChevronDown className="w-3.5 h-3.5" />
              ) : (
                <ChevronRight className="w-3.5 h-3.5" />
              )}
              <span>
                {isExpanded ? t("modal.useSharedDefault") : t("modal.customizeSeparately")}
              </span>
            </button>
          )}
        </div>
        <div className="relative flex items-center">
          <input
            id={`opt-${opt.key}`}
            type={opt.type === "int" ? "number" : isSecret && !revealed ? "password" : "text"}
            value={String(val ?? "")}
            onChange={(e) => {
              setError(null);
              const nextVal = opt.type === "int" ? Number(e.target.value) : e.target.value;
              setOptions((o) => {
                const updated: Record<string, unknown> = { ...o, [opt.key]: nextVal };
                if (overrideChildren.length > 0 && !isExpanded) {
                  for (const child of overrideChildren) {
                    updated[child.key] = 0;
                  }
                }
                return updated;
              });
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

        {overrideChildren.length > 0 && isExpanded && (
          <div
            className={`grid gap-2 pt-1.5 pl-2.5 border-l-2 border-line ${
              overrideChildren.length === 3 ? "grid-cols-3" : "grid-cols-2"
            }`}
          >
            {overrideChildren.map((child) => {
              const childVal = options[child.key];
              const childLabel = optionLabel(service.meta.type, child.key, child.label);
              const hasOverride = isPositiveOverride(childVal);
              return (
                <label key={child.key} className="flex flex-col gap-1 min-w-0">
                  <span className="text-[11.5px] font-medium text-muted truncate">
                    {childLabel}
                  </span>
                  <input
                    type="number"
                    min={0}
                    placeholder={t("modal.followDefaultPlaceholder", {
                      value: String(val ?? opt.default ?? ""),
                    })}
                    value={hasOverride ? String(childVal) : ""}
                    onChange={(e) => {
                      setError(null);
                      const raw = e.target.value.trim();
                      setOptions((o) => ({
                        ...o,
                        [child.key]: raw === "" ? 0 : Number(raw),
                      }));
                    }}
                    className="field-input font-mono w-full"
                  />
                </label>
              );
            })}
          </div>
        )}
      </div>
    );
  };

  return (
    <SlideDrawer
      open={Boolean(service)}
      title={t("modal.configureService", { name: service.meta.display_name })}
      subtitle={`${service.meta.protocol} · ${service.meta.engine}`}
      headerActions={<StatusPill state={saving && willRestart ? "starting" : service.state} />}
      onClose={() => {
        if (!saving) onClose();
      }}
      footer={
        <>
          <Button disabled={saving} onClick={onClose}>
            {t("common.cancel")}
          </Button>
          <Button type="submit" form={formId} variant="primary" disabled={saving}>
            {saving && <Loader2 className="w-3.5 h-3.5 animate-spin" />}
            <span>
              {saving
                ? willRestart
                  ? t("modal.restartingAndApplying")
                  : t("common.saving")
                : willRestart
                  ? t("modal.saveAndRestart")
                  : t("modal.saveAndApply")}
            </span>
          </Button>
        </>
      }
    >
      <form id={formId} onSubmit={handleSubmit} className="flex flex-col gap-4">
        {saving && willRestart && (
          <div className="flex items-start gap-2.5 px-3 py-2.5 rounded-[8px] bg-warn-soft/70 border border-line text-[12px] text-ink">
            <Loader2 className="w-3.5 h-3.5 animate-spin text-warn shrink-0 mt-0.5" />
            <span>
              {hasAutoSnapshotOptionChanged
                ? t("modal.switchingDataDirSnapshotNotice", { name: service.meta.display_name })
                : hasDataDirOptionChanged
                  ? t("modal.switchingDataDirNotice", { name: service.meta.display_name })
                  : t("modal.restartingNotice", { name: service.meta.display_name })}
            </span>
          </div>
        )}
        {hasDataDirOptionChanged && !(saving && willRestart) && (
          <div className="flex items-start gap-2.5 px-3 py-2.5 rounded-[8px] bg-subtle border border-line text-[12px] text-muted">
            <Info className="w-3.5 h-3.5 text-ink shrink-0 mt-0.5" />
            <span>
              {hasAutoSnapshotOptionChanged
                ? t("modal.dataDirSnapshotOptionNotice")
                : t("modal.dataDirOptionNotice")}
            </span>
          </div>
        )}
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

        {specs.length > 0 && (
          <div className="flex flex-col gap-3 pt-3 border-t border-line">
            <div className="text-[11px] font-semibold uppercase tracking-[0.06em] text-faint">
              {t("modal.engineOptions")}
            </div>
            {primaryOptions.map(renderOption)}

            {advancedOptions.length > 0 && (
              <div className="flex flex-col gap-2.5 rounded-[8px] border border-line bg-subtle/60 px-3 py-2.5">
                <button
                  type="button"
                  onClick={() => setAdvancedOpen((v) => !v)}
                  className="flex items-center justify-between gap-2 w-full bg-transparent border-0 p-0 cursor-pointer text-left"
                >
                  <span className="inline-flex items-center gap-1.5 text-[12px] font-medium text-muted hover:text-ink shrink-0 whitespace-nowrap">
                    {advancedOpen ? (
                      <ChevronDown className="w-3.5 h-3.5" />
                    ) : (
                      <ChevronRight className="w-3.5 h-3.5" />
                    )}
                    <span>{t("modal.advancedOptions")}</span>
                  </span>
                  {!advancedOpen && (
                    <span className="text-[11px] font-mono tnum text-faint truncate">
                      {advancedOptions
                        .map(
                          (opt) =>
                            `${optionLabel(service.meta.type, opt.key, opt.label)}: ${String(options[opt.key] ?? opt.default ?? "")}`,
                        )
                        .join(" · ")}
                    </span>
                  )}
                </button>
                {advancedOpen && (
                  <div className="flex flex-col gap-3 pt-1">
                    {advancedOptions.map(renderOption)}
                  </div>
                )}
              </div>
            )}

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
