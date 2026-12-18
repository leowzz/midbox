import { useEffect, useMemo, useState, type FormEvent } from "react";
import { ArrowRight, Plus, Star, Trash2 } from "lucide-react";
import { Button, IconButton, SlideDrawer } from "@/components/ui";
import { ResourceTable, type TableColumn } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { webhookMessages } from "@/i18n/workbenches/webhook";
import type { WebhookTarget } from "./types";
import {
  buildTargetUrlPreview,
  formatHeaderLines,
  formatShortTime,
  parseHeaderLines,
  statusBadgeClass,
} from "./utils";

interface WebhookTargetsTabProps {
  targets: WebhookTarget[];
  onSaveTarget: (target: Partial<WebhookTarget>) => Promise<void>;
  onDeleteTarget: (id: string) => Promise<void>;
  onSetDefault: (id: string) => Promise<void>;
}

export function WebhookTargetsTab({
  targets,
  onSaveTarget,
  onDeleteTarget,
  onSetDefault,
}: WebhookTargetsTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(webhookMessages);
  const [filter, setFilter] = useState("");
  const [editing, setEditing] = useState<Partial<WebhookTarget> | null>(null);
  const [drawerOpen, setDrawerOpen] = useState(false);

  const filtered = useMemo(() => {
    const q = filter.trim().toLowerCase();
    if (!q) return targets;
    return targets.filter(
      (tgt) =>
        tgt.name.toLowerCase().includes(q) ||
        tgt.base_url.toLowerCase().includes(q) ||
        (tgt.path_prefix ?? "").toLowerCase().includes(q) ||
        (tgt.rewrite_prefix ?? "").toLowerCase().includes(q),
    );
  }, [filter, targets]);

  const openCreate = () => {
    setEditing({
      name: "",
      base_url: "http://127.0.0.1:8080",
      path_prefix: "/hooks/",
      strip_prefix: "",
      rewrite_prefix: "",
      headers: {},
      is_default: targets.length === 0,
      auto_forward: false,
    });
    setDrawerOpen(true);
  };

  const openEdit = (tgt: WebhookTarget) => {
    setEditing({ ...tgt });
    setDrawerOpen(true);
  };

  const handleToggleAutoForward = async (tgt: WebhookTarget) => {
    await onSaveTarget({ ...tgt, auto_forward: !tgt.auto_forward });
  };

  const columns: TableColumn<WebhookTarget>[] = [
    {
      key: "name",
      header: wt("targets.colName"),
      render: (tgt) => (
        <div className="flex items-center gap-2">
          <span className="font-medium text-ink">{tgt.name}</span>
          {tgt.is_default && (
            <span className="inline-flex items-center gap-1 text-[10.5px] font-medium px-1.5 py-0.5 rounded bg-badge-set-bg text-badge-set-fg">
              <Star className="w-2.5 h-2.5 fill-current" />
              <span>{wt("targets.defaultBadge")}</span>
            </span>
          )}
        </div>
      ),
    },
    {
      key: "base_url",
      header: wt("targets.colUrl"),
      render: (tgt) => <span className="font-mono text-[12px] text-ink">{tgt.base_url}</span>,
    },
    {
      key: "mapping",
      header: wt("targets.colMapping"),
      render: (tgt) =>
        tgt.path_prefix ? (
          <div className="flex items-center gap-1.5 font-mono text-[12px] flex-wrap">
            <span className="px-1.5 py-0.5 rounded bg-subtle text-ink">{tgt.path_prefix}</span>
            {(tgt.strip_prefix || tgt.rewrite_prefix) && (
              <>
                <ArrowRight className="w-3 h-3 text-faint shrink-0" />
                <span className="px-1.5 py-0.5 rounded bg-badge-string-bg text-badge-string-fg">
                  {tgt.rewrite_prefix || "/"}
                </span>
              </>
            )}
          </div>
        ) : (
          <span className="text-[12px] text-faint">{wt("targets.manualOnly")}</span>
        ),
    },
    {
      key: "auto_forward",
      header: wt("targets.colAutoForward"),
      render: (tgt) => (
        <div onClick={(e) => e.stopPropagation()}>
          <label className="inline-flex items-center gap-1.5 text-[12px] cursor-pointer select-none">
            <input
              type="checkbox"
              checked={Boolean(tgt.auto_forward)}
              disabled={!tgt.path_prefix}
              onChange={() => void handleToggleAutoForward(tgt)}
            />
            <span className={tgt.auto_forward ? "text-ok font-medium" : "text-faint"}>
              {tgt.auto_forward ? "ON" : "OFF"}
            </span>
          </label>
        </div>
      ),
    },
    {
      key: "last",
      header: wt("targets.colLast"),
      render: (tgt) =>
        tgt.last_used_at ? (
          <div className="flex items-center gap-1.5 font-mono text-[11.5px] tnum">
            {tgt.last_error ? (
              <span className="px-1.5 py-0.5 rounded bg-err-soft text-err" title={tgt.last_error}>
                ERR
              </span>
            ) : tgt.last_status ? (
              <span className={`px-1.5 py-0.5 rounded font-semibold ${statusBadgeClass(tgt.last_status)}`}>
                {tgt.last_status}
              </span>
            ) : null}
            <span className="text-faint">{formatShortTime(tgt.last_used_at)}</span>
          </div>
        ) : (
          <span className="text-[12px] text-faint">—</span>
        ),
    },
    {
      key: "actions",
      header: wt("targets.colActions"),
      align: "right",
      render: (tgt) => (
        <div className="flex items-center justify-end gap-1" onClick={(e) => e.stopPropagation()}>
          {!tgt.is_default && (
            <IconButton
              subtle
              title={wt("btn.setDefault")}
              aria-label={wt("btn.setDefault")}
              onClick={() => void onSetDefault(tgt.id)}
            >
              <Star className="w-3.5 h-3.5" />
            </IconButton>
          )}
          <IconButton
            subtle
            title={t("common.delete")}
            aria-label={t("common.delete")}
            onClick={() => void onDeleteTarget(tgt.id)}
          >
            <Trash2 className="w-3.5 h-3.5 text-err" />
          </IconButton>
        </div>
      ),
    },
  ];

  return (
    <>
      <ResourceTable
        title={wt("targets.title")}
        filter={filter}
        filterPlaceholder={wt("targets.filterPlaceholder")}
        onFilterChange={setFilter}
        summary={wt("targets.summary", { total: targets.length })}
        actions={
          <Button size="sm" variant="primary" onClick={openCreate}>
            <Plus className="w-3.5 h-3.5" />
            <span>{wt("btn.newTarget")}</span>
          </Button>
        }
        columns={columns}
        rows={filtered}
        rowKey={(tgt) => tgt.id}
        onRowClick={openEdit}
        emptyText={wt("targets.empty")}
      />

      <TargetEditorDrawer
        open={drawerOpen}
        initial={editing}
        onSave={onSaveTarget}
        onClose={() => setDrawerOpen(false)}
      />
    </>
  );
}

interface TargetEditorDrawerProps {
  open: boolean;
  initial: Partial<WebhookTarget> | null;
  samplePath?: string;
  onSave: (target: Partial<WebhookTarget>) => Promise<void>;
  onClose: () => void;
}

export function TargetEditorDrawer({
  open,
  initial,
  samplePath,
  onSave,
  onClose,
}: TargetEditorDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(webhookMessages);
  const [form, setForm] = useState<Partial<WebhookTarget>>({});
  const [headersRaw, setHeadersRaw] = useState("");
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (open && initial) {
      setForm({ ...initial });
      setHeadersRaw(formatHeaderLines(initial.headers));
      setError(null);
    }
  }, [open, initial]);

  const effectiveSamplePath = useMemo(() => {
    if (samplePath) return samplePath;
    const prefix = (form.path_prefix ?? "").trim();
    if (!prefix || prefix === "/") return "/hooks/orders/created";
    const clean = prefix.replace(/\/+$/, "");
    return `${clean}/events`;
  }, [form.path_prefix, samplePath]);

  const previewUrl = useMemo(
    () =>
      buildTargetUrlPreview(
        {
          base_url: form.base_url ?? "",
          strip_prefix: form.strip_prefix,
          rewrite_prefix: form.rewrite_prefix,
        },
        effectiveSamplePath,
        "env=dev",
      ),
    [effectiveSamplePath, form.base_url, form.rewrite_prefix, form.strip_prefix],
  );

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    const base = (form.base_url ?? "").trim();
    if (!base.startsWith("http://") && !base.startsWith("https://")) {
      setError(wt("err.baseUrlRequired"));
      return;
    }
    setSaving(true);
    setError(null);
    try {
      await onSave({
        ...form,
        base_url: base,
        headers: parseHeaderLines(headersRaw),
      });
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setSaving(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={form.id ? wt("targets.drawerEdit") : wt("targets.drawerCreate")}
      subtitle={wt("targets.drawerSubtitle")}
      size="lg"
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button type="submit" form="webhook-target-form" variant="primary" disabled={saving}>
            <span>{saving ? wt("targets.saving") : wt("targets.save")}</span>
          </Button>
        </>
      }
    >
      <form id="webhook-target-form" onSubmit={(e) => void handleSubmit(e)} className="flex flex-col gap-3">
        {error && (
          <div className="text-[12.5px] text-err bg-err-soft px-3 py-2 rounded-[7px]">{error}</div>
        )}

        <div className="grid grid-cols-3 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("targets.name")}</span>
            <input
              type="text"
              value={form.name ?? ""}
              onChange={(e) => setForm((p) => ({ ...p, name: e.target.value }))}
              placeholder="Billing API"
              className="field-input text-[12.5px]"
            />
          </label>
          <label className="flex flex-col gap-1 col-span-2">
            <span className="text-[12px] font-medium text-muted">{wt("targets.baseUrl")}</span>
            <input
              type="text"
              value={form.base_url ?? ""}
              onChange={(e) => setForm((p) => ({ ...p, base_url: e.target.value }))}
              placeholder="http://127.0.0.1:8081"
              className="field-input font-mono text-[12.5px]"
            />
          </label>
        </div>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("targets.pathPrefix")}</span>
          <input
            type="text"
            value={form.path_prefix ?? ""}
            onChange={(e) => setForm((p) => ({ ...p, path_prefix: e.target.value }))}
            placeholder="/hooks/stripe"
            className="field-input font-mono text-[12.5px]"
          />
          <span className="text-[11px] text-faint">{wt("targets.pathPrefixHint")}</span>
        </label>

        <div className="grid grid-cols-2 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("targets.stripPrefix")}</span>
            <input
              type="text"
              value={form.strip_prefix ?? ""}
              onChange={(e) => setForm((p) => ({ ...p, strip_prefix: e.target.value }))}
              placeholder="/hooks/stripe"
              className="field-input font-mono text-[12.5px]"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("targets.rewritePrefix")}</span>
            <input
              type="text"
              value={form.rewrite_prefix ?? ""}
              onChange={(e) => setForm((p) => ({ ...p, rewrite_prefix: e.target.value }))}
              placeholder="/api/v1/webhooks"
              className="field-input font-mono text-[12.5px]"
            />
          </label>
        </div>

        {previewUrl && (
          <div className="rounded-[8px] border border-line bg-subtle px-3 py-2.5 flex flex-col gap-1">
            <span className="text-[11px] font-medium text-muted">{wt("targets.previewLabel")}</span>
            <div className="flex items-center gap-1.5 font-mono text-[11.5px] flex-wrap">
              <span className="text-faint">{effectiveSamplePath}?env=dev</span>
              <ArrowRight className="w-3 h-3 text-faint shrink-0" />
              <span className="text-ink break-all">{previewUrl}</span>
            </div>
          </div>
        )}

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("targets.headers")}</span>
          <textarea
            rows={2}
            value={headersRaw}
            onChange={(e) => setHeadersRaw(e.target.value)}
            placeholder="X-Midbox-Target: billing-api"
            className="field-input font-mono text-[12px]"
          />
        </label>

        <div className="flex flex-col gap-2 pt-1">
          <label className="flex items-center gap-2 cursor-pointer select-none">
            <input
              type="checkbox"
              checked={Boolean(form.is_default)}
              onChange={(e) => setForm((p) => ({ ...p, is_default: e.target.checked }))}
            />
            <span className="text-[12.5px] text-ink">{wt("targets.isDefault")}</span>
          </label>
          <label className="flex items-center gap-2 cursor-pointer select-none">
            <input
              type="checkbox"
              checked={Boolean(form.auto_forward)}
              onChange={(e) => setForm((p) => ({ ...p, auto_forward: e.target.checked }))}
            />
            <span className="text-[12.5px] text-ink">{wt("targets.autoForward")}</span>
          </label>
        </div>
      </form>
    </SlideDrawer>
  );
}
