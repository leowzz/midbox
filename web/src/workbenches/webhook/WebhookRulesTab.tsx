import { useEffect, useMemo, useState, type FormEvent } from "react";
import { Plus, RotateCcw, Trash2 } from "lucide-react";
import { Button, IconButton, SlideDrawer } from "@/components/ui";
import { ResourceTable, type TableColumn } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { webhookMessages } from "@/i18n/workbenches/webhook";
import type { WebhookRule, WebhookTarget } from "./types";
import { methodBadgeClass, statusBadgeClass } from "./utils";

interface WebhookRulesTabProps {
  rules: WebhookRule[];
  targets: WebhookTarget[];
  onSaveRule: (rule: Partial<WebhookRule>) => Promise<void>;
  onDeleteRule: (id: string) => Promise<void>;
  onResetHits: (id: string) => Promise<void>;
}

export function WebhookRulesTab({
  rules,
  targets,
  onSaveRule,
  onDeleteRule,
  onResetHits,
}: WebhookRulesTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(webhookMessages);
  const [filter, setFilter] = useState("");
  const [editing, setEditing] = useState<Partial<WebhookRule> | null>(null);
  const [drawerOpen, setDrawerOpen] = useState(false);

  const filtered = useMemo(() => {
    const q = filter.trim().toLowerCase();
    if (!q) return rules;
    return rules.filter(
      (r) =>
        r.name.toLowerCase().includes(q) ||
        r.path_pattern.toLowerCase().includes(q) ||
        r.method.toLowerCase().includes(q) ||
        (r.forward_url ?? "").toLowerCase().includes(q),
    );
  }, [filter, rules]);

  const enabledCount = useMemo(() => rules.filter((r) => r.enabled).length, [rules]);

  const openCreate = () => {
    setEditing({
      name: "",
      enabled: true,
      method: "*",
      path_pattern: "/hooks/",
      match_type: "prefix",
      status_code: 200,
      content_type: "application/json",
      body: `{"ok":true}`,
      delay_ms: 0,
      fail_first_n: 0,
      fail_status: 500,
      fail_body: "",
      echo_field: "",
      forward_url: "",
      secret: "",
      sig_scheme: "auto",
    });
    setDrawerOpen(true);
  };

  const openEdit = (rule: WebhookRule) => {
    setEditing({ ...rule });
    setDrawerOpen(true);
  };

  const columns: TableColumn<WebhookRule>[] = [
    {
      key: "name",
      header: wt("rules.colName"),
      render: (r) => (
        <div className="flex items-center gap-2">
          <span
            className={`w-2 h-2 rounded-full shrink-0 ${r.enabled ? "bg-ok-dot" : "bg-line-strong"}`}
          />
          <span className={`font-medium ${r.enabled ? "text-ink" : "text-faint line-through"}`}>
            {r.name}
          </span>
        </div>
      ),
    },
    {
      key: "match",
      header: wt("rules.colMatch"),
      render: (r) => (
        <div className="flex items-center gap-1.5 font-mono">
          <span className={`text-[10.5px] font-semibold px-1.5 py-0.5 rounded ${methodBadgeClass(r.method || "*")}`}>
            {r.method || "*"}
          </span>
          <span className="text-ink">{r.path_pattern}</span>
          <span className="text-[10.5px] text-faint">({r.match_type})</span>
        </div>
      ),
    },
    {
      key: "behavior",
      header: wt("rules.colBehavior"),
      render: (r) => {
        const boundTarget = r.target_id ? targets.find((t) => t.id === r.target_id) : undefined;
        return (
          <div className="flex items-center gap-1.5 flex-wrap font-mono">
            {boundTarget ? (
              <span className="text-[11px] px-1.5 py-0.5 rounded bg-badge-list-bg text-badge-list-fg">
                FWD -&gt; {boundTarget.name}
              </span>
            ) : r.forward_url ? (
              <span className="text-[11px] px-1.5 py-0.5 rounded bg-badge-list-bg text-badge-list-fg">
                FWD -&gt; {r.forward_url}
              </span>
            ) : (
              <span className={`text-[11px] font-semibold px-1.5 py-0.5 rounded tnum ${statusBadgeClass(r.status_code)}`}>
                {r.status_code}
              </span>
            )}
            {r.delay_ms > 0 && (
              <span className="text-[11px] px-1.5 py-0.5 rounded bg-subtle text-muted tnum">
                +{r.delay_ms}ms
              </span>
            )}
            {r.fail_first_n > 0 && (
              <span className="text-[11px] px-1.5 py-0.5 rounded bg-err-soft text-err tnum">
                fail {r.fail_first_n}x ({r.fail_status || 500})
              </span>
            )}
            {r.echo_field && (
              <span className="text-[11px] px-1.5 py-0.5 rounded bg-badge-hash-bg text-badge-hash-fg">
                echo:{r.echo_field}
              </span>
            )}
            {r.secret && (
              <span className="text-[11px] px-1.5 py-0.5 rounded bg-ok-soft text-ok">
                sig:{r.sig_scheme || "auto"}
              </span>
            )}
          </div>
        );
      },
    },
    {
      key: "hits",
      header: wt("rules.colHits"),
      align: "right",
      render: (r) => <span className="font-mono tnum">{r.hits}</span>,
    },
    {
      key: "actions",
      header: wt("rules.colActions"),
      align: "right",
      render: (r) => (
        <div className="flex items-center justify-end gap-1" onClick={(e) => e.stopPropagation()}>
          {r.hits > 0 && (
            <IconButton
              subtle
              title={wt("btn.resetHits")}
              aria-label={wt("btn.resetHits")}
              onClick={() => void onResetHits(r.id)}
            >
              <RotateCcw className="w-3.5 h-3.5" />
            </IconButton>
          )}
          <IconButton
            subtle
            title={t("common.delete")}
            aria-label={t("common.delete")}
            onClick={() => void onDeleteRule(r.id)}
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
        title={wt("rules.title")}
        filter={filter}
        filterPlaceholder={wt("rules.filterPlaceholder")}
        onFilterChange={setFilter}
        summary={wt("rules.summary", { enabled: enabledCount, total: rules.length })}
        actions={
          <Button size="sm" variant="primary" onClick={openCreate}>
            <Plus className="w-3.5 h-3.5" />
            <span>{wt("btn.newRule")}</span>
          </Button>
        }
        columns={columns}
        rows={filtered}
        rowKey={(r) => r.id}
        onRowClick={openEdit}
        emptyText={wt("rules.empty")}
      />

      <RuleEditorDrawer
        open={drawerOpen}
        initial={editing}
        targets={targets}
        onSave={onSaveRule}
        onClose={() => setDrawerOpen(false)}
      />
    </>
  );
}

interface RuleEditorDrawerProps {
  open: boolean;
  initial: Partial<WebhookRule> | null;
  targets: WebhookTarget[];
  onSave: (rule: Partial<WebhookRule>) => Promise<void>;
  onClose: () => void;
}

function RuleEditorDrawer({ open, initial, targets, onSave, onClose }: RuleEditorDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(webhookMessages);
  const [form, setForm] = useState<Partial<WebhookRule>>({});
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (open && initial) {
      setForm({ ...initial });
      setError(null);
    }
  }, [open, initial]);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    if (!form.path_pattern?.trim()) {
      setError(wt("err.pathRequired"));
      return;
    }
    setSaving(true);
    setError(null);
    try {
      await onSave(form);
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
      title={form.id ? wt("rules.drawerEdit") : wt("rules.drawerCreate")}
      subtitle={wt("rules.drawerSubtitle")}
      size="lg"
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button type="submit" form="webhook-rule-form" variant="primary" disabled={saving}>
            <span>{saving ? wt("rules.saving") : wt("rules.save")}</span>
          </Button>
        </>
      }
    >
      <form id="webhook-rule-form" onSubmit={(e) => void handleSubmit(e)} className="flex flex-col gap-3">
        {error && (
          <div className="text-[12.5px] text-err bg-err-soft px-3 py-2 rounded-[7px]">{error}</div>
        )}

        <div className="flex items-center justify-between gap-3">
          <label className="flex flex-col gap-1 flex-1">
            <span className="text-[12px] font-medium text-muted">{wt("rules.name")}</span>
            <input
              type="text"
              value={form.name ?? ""}
              onChange={(e) => setForm((p) => ({ ...p, name: e.target.value }))}
              placeholder="Stripe Payment Events"
              className="field-input text-[12.5px] w-full"
            />
          </label>
          <label className="flex items-center gap-2 pt-5 cursor-pointer select-none">
            <input
              type="checkbox"
              checked={form.enabled ?? true}
              onChange={(e) => setForm((p) => ({ ...p, enabled: e.target.checked }))}
            />
            <span className="text-[12.5px] text-ink">{wt("rules.enabled")}</span>
          </label>
        </div>

        <div className="grid grid-cols-3 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("rules.method")}</span>
            <select
              value={form.method ?? "*"}
              onChange={(e) => setForm((p) => ({ ...p, method: e.target.value }))}
              className="field-input font-mono text-[12.5px]"
            >
              <option value="*">* (ANY)</option>
              <option value="POST">POST</option>
              <option value="GET">GET</option>
              <option value="PUT">PUT</option>
              <option value="PATCH">PATCH</option>
              <option value="DELETE">DELETE</option>
            </select>
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("rules.matchType")}</span>
            <select
              value={form.match_type ?? "prefix"}
              onChange={(e) => setForm((p) => ({ ...p, match_type: e.target.value as WebhookRule["match_type"] }))}
              className="field-input font-mono text-[12.5px]"
            >
              <option value="prefix">prefix</option>
              <option value="exact">exact</option>
              <option value="wildcard">wildcard</option>
            </select>
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("rules.statusCode")}</span>
            <input
              type="number"
              min={100}
              max={599}
              value={form.status_code ?? 200}
              onChange={(e) => setForm((p) => ({ ...p, status_code: Number(e.target.value) || 200 }))}
              className="field-input font-mono text-[12.5px] tnum"
            />
          </label>
        </div>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("rules.pathPattern")}</span>
          <input
            type="text"
            value={form.path_pattern ?? ""}
            onChange={(e) => setForm((p) => ({ ...p, path_pattern: e.target.value }))}
            placeholder="/hooks/stripe/*"
            className="field-input font-mono text-[12.5px] w-full"
          />
        </label>

        <div className="grid grid-cols-3 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("rules.delayMs")}</span>
            <input
              type="number"
              min={0}
              max={30000}
              value={form.delay_ms ?? 0}
              onChange={(e) => setForm((p) => ({ ...p, delay_ms: Number(e.target.value) || 0 }))}
              className="field-input font-mono text-[12.5px] tnum"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("rules.failFirstN")}</span>
            <input
              type="number"
              min={0}
              value={form.fail_first_n ?? 0}
              onChange={(e) => setForm((p) => ({ ...p, fail_first_n: Number(e.target.value) || 0 }))}
              className="field-input font-mono text-[12.5px] tnum"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("rules.failStatus")}</span>
            <input
              type="number"
              min={100}
              max={599}
              value={form.fail_status ?? 500}
              onChange={(e) => setForm((p) => ({ ...p, fail_status: Number(e.target.value) || 500 }))}
              className="field-input font-mono text-[12.5px] tnum"
            />
          </label>
        </div>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("rules.body")}</span>
          <textarea
            rows={3}
            value={form.body ?? ""}
            onChange={(e) => setForm((p) => ({ ...p, body: e.target.value }))}
            className="field-input font-mono text-[12px] w-full"
          />
        </label>

        {targets.length > 0 && (
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("rules.targetId")}</span>
            <select
              value={form.target_id ?? ""}
              onChange={(e) => setForm((p) => ({ ...p, target_id: e.target.value }))}
              className="field-input text-[12.5px]"
            >
              <option value="">{wt("rules.targetNone")}</option>
              {targets.map((tgt) => (
                <option key={tgt.id} value={tgt.id}>
                  {tgt.name} ({tgt.base_url})
                </option>
              ))}
            </select>
          </label>
        )}

        <div className="grid grid-cols-2 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("rules.echoField")}</span>
            <input
              type="text"
              value={form.echo_field ?? ""}
              onChange={(e) => setForm((p) => ({ ...p, echo_field: e.target.value }))}
              placeholder="challenge"
              className="field-input font-mono text-[12.5px]"
            />
            <span className="text-[11px] text-faint">{wt("rules.echoHint")}</span>
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("rules.forwardUrl")}</span>
            <input
              type="text"
              value={form.forward_url ?? ""}
              onChange={(e) => setForm((p) => ({ ...p, forward_url: e.target.value }))}
              placeholder="http://127.0.0.1:8080"
              className="field-input font-mono text-[12.5px]"
            />
            <span className="text-[11px] text-faint">{wt("rules.forwardHint")}</span>
          </label>
        </div>

        <div className="grid grid-cols-3 gap-2.5">
          <label className="flex flex-col gap-1 col-span-2">
            <span className="text-[12px] font-medium text-muted">{wt("rules.secret")}</span>
            <input
              type="text"
              value={form.secret ?? ""}
              onChange={(e) => setForm((p) => ({ ...p, secret: e.target.value }))}
              placeholder="whsec_..."
              className="field-input font-mono text-[12.5px]"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("rules.sigScheme")}</span>
            <select
              value={form.sig_scheme ?? "auto"}
              onChange={(e) => setForm((p) => ({ ...p, sig_scheme: e.target.value }))}
              className="field-input font-mono text-[12.5px]"
            >
              <option value="auto">auto</option>
              <option value="hmac-sha256">hmac-sha256</option>
              <option value="github">github</option>
              <option value="stripe">stripe</option>
              <option value="svix">svix</option>
            </select>
          </label>
        </div>
      </form>
    </SlideDrawer>
  );
}
