import { useMemo } from "react";
import { Check } from "lucide-react";
import type { ServiceMeta } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import { useI18n } from "@/i18n";

export function MiddlewareSelector({
  services,
  selected,
  onChange,
  label,
  hint,
  compact = false,
}: {
  services: ServiceMeta[];
  selected: string[];
  onChange: (next: string[]) => void;
  label: string;
  hint?: string;
  compact?: boolean;
}) {
  const { t } = useI18n();

  const selectedSet = useMemo(() => new Set(selected), [selected]);
  const allTypes = useMemo(() => services.map((s) => s.type), [services]);
  const selectedCount = useMemo(
    () => services.reduce((count, svc) => count + (selectedSet.has(svc.type) ? 1 : 0), 0),
    [services, selectedSet],
  );
  const allSelected = services.length > 0 && selectedCount === services.length;
  const noneSelected = selectedCount === 0;

  if (services.length === 0) return null;

  const toggle = (type: string) => {
    onChange(
      selectedSet.has(type)
        ? selected.filter((item) => item !== type)
        : [...selected, type],
    );
  };

  return (
    <div className="flex flex-col gap-1.5">
      <div className="flex items-center justify-between gap-2">
        <div className="flex items-center gap-1.5 min-w-0">
          <span
            className={`${compact ? "text-[11.5px]" : "text-[12px]"} font-medium text-muted truncate`}
          >
            {label}
          </span>
          <span className="text-[11px] font-mono tnum px-1.5 py-[1px] rounded-full bg-subtle border border-line text-muted shrink-0">
            {selectedCount}/{services.length}
          </span>
        </div>
        <div className="flex items-center gap-1 shrink-0">
          <button
            type="button"
            disabled={allSelected}
            onClick={() => onChange(allTypes)}
            className={`px-2 py-0.5 rounded-[5px] text-[11.5px] font-medium border-0 bg-transparent transition-colors ${
              allSelected
                ? "text-faint opacity-45 cursor-not-allowed"
                : "text-muted hover:text-ink hover:bg-hover cursor-pointer"
            }`}
          >
            {t("modal.selectAll")}
          </button>
          <button
            type="button"
            disabled={noneSelected}
            onClick={() => onChange([])}
            className={`px-2 py-0.5 rounded-[5px] text-[11.5px] font-medium border-0 bg-transparent transition-colors ${
              noneSelected
                ? "text-faint opacity-45 cursor-not-allowed"
                : "text-muted hover:text-ink hover:bg-hover cursor-pointer"
            }`}
          >
            {t("common.clear")}
          </button>
        </div>
      </div>

      {hint && <span className="text-[11px] text-faint -mt-0.5">{hint}</span>}

      <div className="grid grid-cols-2 gap-1.5 max-h-[280px] overflow-y-auto">
        {services.map((svc) => {
          const checked = selectedSet.has(svc.type);
          return (
            <button
              key={svc.type}
              type="button"
              aria-pressed={checked}
              onClick={() => toggle(svc.type)}
              className={`flex items-center justify-between gap-2 px-2.5 ${
                compact ? "py-1.5 rounded-[7px]" : "py-2 rounded-[8px]"
              } border text-[12px] cursor-pointer transition-colors ${
                checked
                  ? "bg-subtle border-accent text-ink font-medium"
                  : "bg-surface border-line text-muted hover:border-line-strong hover:text-ink hover:bg-hover/40"
              }`}
            >
              <span className="flex items-center gap-2 min-w-0">
                <EngineLogo type={svc.type} size={compact ? 15 : 16} />
                <span className="truncate">{svc.display_name}</span>
              </span>
              <span
                aria-hidden="true"
                className={`w-4 h-4 rounded-[4px] grid place-items-center shrink-0 transition-colors ${
                  checked
                    ? "bg-accent text-accent-fg"
                    : "border border-line-strong bg-surface"
                }`}
              >
                {checked && <Check className="w-2.5 h-2.5 stroke-[2.75]" />}
              </span>
            </button>
          );
        })}
      </div>
    </div>
  );
}
