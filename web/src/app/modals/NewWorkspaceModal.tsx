import { useEffect, useMemo, useRef, useState } from "react";
import { AlertTriangle, Check } from "lucide-react";
import type { ServiceMeta } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import { Button, Modal } from "@/components/ui";
import { useI18n } from "@/i18n";

const VALID_NAMESPACE_RE = /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$/;

export function NewWorkspaceModal({
  open,
  availableServices,
  existingNames,
  onClose,
  onCreate,
}: {
  open: boolean;
  availableServices: ServiceMeta[];
  existingNames: string[];
  onClose: () => void;
  onCreate: (name: string, description: string, enabledServices: string[]) => Promise<void>;
}) {
  const { t } = useI18n();
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [enabledServices, setEnabledServices] = useState<string[]>(["redis"]);
  const [error, setError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const wasOpenRef = useRef(false);

  // Only reset form fields on the closed -> open transition so background polling never clears input.
  useEffect(() => {
    if (open && !wasOpenRef.current) {
      setName("");
      setDescription("");
      setError(null);
      setEnabledServices(
        availableServices.some((s) => s.type === "redis") ? ["redis"] : [],
      );
    }
    wasOpenRef.current = open;
  }, [open, availableServices]);

  const trimmedName = name.trim();
  const nameWarning = useMemo(() => {
    if (!trimmedName) return null;
    if (trimmedName.startsWith("_") || trimmedName.startsWith(".")) {
      return t("modal.nsNameReservedPrefix");
    }
    if (!VALID_NAMESPACE_RE.test(trimmedName)) {
      return t("modal.nsNameInvalid");
    }
    const existing = existingNames.find(
      (item) => item.toLowerCase() === trimmedName.toLowerCase(),
    );
    if (existing) {
      return existing === trimmedName
        ? t("modal.nsNameExists", { name: trimmedName })
        : t("modal.nsNameConflictCase", { existing });
    }
    return null;
  }, [trimmedName, existingNames, t]);
  const canSubmit = trimmedName.length > 0 && !nameWarning;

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
    if (nameWarning) {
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
            aria-invalid={Boolean(nameWarning)}
            placeholder={t("modal.nsNamePlaceholder")}
            value={name}
            onChange={(e) => {
              setName(e.target.value);
              setError(null);
            }}
            className={`field-input font-mono ${nameWarning ? "!border-warn" : ""}`}
          />
          {nameWarning ? (
            <div
              role="alert"
              className="flex items-start gap-1.5 text-[11.5px] text-warn bg-warn-soft border border-warn/25 px-2.5 py-1.5 rounded-[7px]"
            >
              <AlertTriangle className="w-3.5 h-3.5 shrink-0 mt-[1px]" />
              <span>{nameWarning}</span>
            </div>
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
          <Button type="submit" variant="primary" disabled={saving || !canSubmit}>
            {saving ? t("modal.creating") : t("modal.createAndActivate")}
          </Button>
        </div>
      </form>
    </Modal>
  );
}
