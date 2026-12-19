import { useState } from "react";
import { Copy, HardDrive, RotateCcw, Trash2 } from "lucide-react";
import { formatBytes } from "@/api/client";
import type { OrphanedProjectData } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import { Button, IconButton } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { namespaceDataMessages } from "@/i18n/messages/namespaceData";

export function OrphanedDataSection({
  items,
  onCopy,
  onRestore,
  onDelete,
}: {
  items: OrphanedProjectData[];
  onCopy: (text: string, label?: string) => void;
  onRestore: (item: OrphanedProjectData) => Promise<void>;
  onDelete: (name: string) => Promise<void>;
}) {
  const { t } = useI18n();
  const dt = useScopedT(namespaceDataMessages);
  const [restoringName, setRestoringName] = useState<string | null>(null);
  const [deletingName, setDeletingName] = useState<string | null>(null);
  const [deleting, setDeleting] = useState(false);

  if (items.length === 0) return null;

  const totalBytes = items.reduce((sum, item) => sum + (item.size_bytes || 0), 0);

  const handleRestore = async (item: OrphanedProjectData) => {
    setDeletingName(null);
    setRestoringName(item.name);
    try {
      await onRestore(item);
    } finally {
      setRestoringName(null);
    }
  };

  const handleConfirmDelete = async (name: string) => {
    setDeleting(true);
    try {
      await onDelete(name);
      setDeletingName(null);
    } finally {
      setDeleting(false);
    }
  };

  return (
    <div className="pt-3 border-t border-line flex flex-col gap-2.5">
      <div className="flex flex-col gap-0.5">
        <div className="flex items-center justify-between gap-2">
          <div className="flex items-center gap-1.5 text-[12.5px] font-semibold text-ink">
            <HardDrive className="w-3.5 h-3.5 text-muted shrink-0" />
            <span>{dt("orphaned.title")}</span>
          </div>
          <span className="text-[11px] font-mono tnum text-muted">
            {dt("orphaned.summary", {
              count: items.length,
              size: formatBytes(totalBytes),
            })}
          </span>
        </div>
        <p className="m-0 text-[11.5px] text-faint leading-relaxed">
          {dt("orphaned.subtitle")}
        </p>
      </div>

      <div className="flex flex-col gap-2">
        {items.map((item) => {
          const isRestoring = restoringName === item.name;
          const isDeleting = deletingName === item.name;
          const services = item.services ?? [];
          const sizeLabel = formatBytes(item.size_bytes || 0);

          return (
            <div
              key={item.name}
              className="rounded-[10px] border border-dashed border-line-strong bg-subtle/40 p-3 flex flex-col gap-2"
            >
              <div className="flex items-start justify-between gap-2 flex-wrap">
                <div className="flex items-center gap-2 flex-wrap min-w-0">
                  <span className="font-mono text-[13px] font-semibold text-ink">
                    {item.name}
                  </span>
                  <span className="text-[11px] font-mono tnum px-1.5 py-[1px] rounded-full bg-surface border border-line text-muted">
                    {sizeLabel}
                  </span>
                </div>

                <div className="flex items-center gap-1.5 shrink-0">
                  <Button
                    size="xs"
                    disabled={isRestoring || deleting}
                    onClick={() => void handleRestore(item)}
                  >
                    <RotateCcw className="w-3 h-3" />
                    <span>{isRestoring ? dt("orphaned.restoring") : dt("orphaned.restore")}</span>
                  </Button>
                  <IconButton
                    subtle
                    disabled={isRestoring || deleting}
                    onClick={() => setDeletingName(isDeleting ? null : item.name)}
                    title={dt("orphaned.deleteAria", { name: item.name })}
                    aria-label={dt("orphaned.deleteAria", { name: item.name })}
                  >
                    <Trash2 className="w-3.5 h-3.5 text-err" />
                  </IconButton>
                </div>
              </div>

              <div className="flex items-center justify-between gap-2 bg-code border border-line rounded-[6px] px-2.5 py-1.5">
                <code className="text-[11px] font-mono text-muted truncate">
                  {item.data_dir}
                </code>
                <button
                  type="button"
                  onClick={() =>
                    onCopy(item.data_dir, dt("orphaned.copiedPath", { name: item.name }))
                  }
                  className="text-[11px] text-muted hover:text-ink bg-transparent border-0 cursor-pointer inline-flex items-center gap-1 shrink-0"
                >
                  <Copy className="w-3 h-3" />
                  <span>{t("common.copy")}</span>
                </button>
              </div>

              <div className="flex items-center gap-1.5 flex-wrap">
                <span className="text-[11px] text-faint">{dt("orphaned.servicesPrefix")}</span>
                {services.length > 0 ? (
                  services.map((svcType) => (
                    <span
                      key={svcType}
                      className="inline-flex items-center gap-1.5 px-2 py-0.5 rounded-[6px] bg-surface border border-line text-[11.5px] font-mono text-ink"
                    >
                      <EngineLogo type={svcType} size={13} />
                      <span>{svcType}</span>
                    </span>
                  ))
                ) : (
                  <span className="text-[11.5px] text-faint">{dt("orphaned.emptyDir")}</span>
                )}
              </div>

              {isDeleting && (
                <div className="pt-2 border-t border-line flex flex-col gap-2 bg-err-soft/40 -mx-3 -mb-3 px-3 py-2.5 rounded-b-[10px]">
                  <div className="text-[12px] text-ink font-medium">
                    {dt("orphaned.confirmTitle", { name: item.name, size: sizeLabel })}
                  </div>
                  <div className="flex justify-end gap-2">
                    <Button size="xs" onClick={() => setDeletingName(null)}>
                      {t("common.cancel")}
                    </Button>
                    <Button
                      size="xs"
                      variant="danger"
                      disabled={deleting}
                      onClick={() => void handleConfirmDelete(item.name)}
                    >
                      {deleting ? t("common.deleting") : dt("orphaned.confirmDelete")}
                    </Button>
                  </div>
                </div>
              )}
            </div>
          );
        })}
      </div>
    </div>
  );
}
