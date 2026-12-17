import { useEffect, useState } from "react";
import type { ServiceSnapshot } from "@/api/types";
import { Button, Modal, SlideDrawer, StatusPill } from "@/components/ui";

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
  const [saving, setSaving] = useState(false);

  useEffect(() => {
    if (!service) return;
    setHost(service.host);
    setPort(service.port);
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
    setSaving(true);
    try {
      await onSave(service.meta.type, { host: host.trim(), port: Number(port), options });
      onClose();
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
              return (
                <label key={opt.key} className="flex flex-col gap-1">
                  <span className="text-[12px] font-medium text-muted">{opt.label}</span>
                  <input
                    type={opt.type === "int" ? "number" : "text"}
                    value={String(val ?? "")}
                    onChange={(e) =>
                      setOptions((o) => ({
                        ...o,
                        [opt.key]: opt.type === "int" ? Number(e.target.value) : e.target.value,
                      }))
                    }
                    className="field-input font-mono"
                  />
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
  onClose,
  onCreate,
}: {
  open: boolean;
  onClose: () => void;
  onCreate: (name: string, description: string) => Promise<void>;
}) {
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [saving, setSaving] = useState(false);

  useEffect(() => {
    if (open) {
      setName("");
      setDescription("");
    }
  }, [open]);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!name.trim()) return;
    setSaving(true);
    try {
      await onCreate(name.trim(), description.trim());
      onClose();
    } finally {
      setSaving(false);
    }
  };

  return (
    <Modal open={open} title="New Workspace" onClose={onClose}>
      <form onSubmit={handleSubmit} className="p-[18px] flex flex-col gap-3.5">
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">Name</span>
          <input
            autoFocus
            type="text"
            required
            placeholder="e.g. staging, demo-ai"
            value={name}
            onChange={(e) => setName(e.target.value)}
            className="field-input font-mono"
          />
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">Description</span>
          <input
            type="text"
            placeholder="Isolated ports & data directory"
            value={description}
            onChange={(e) => setDescription(e.target.value)}
            className="field-input"
          />
        </label>
        <div className="flex justify-end gap-2 mt-1">
          <Button onClick={onClose}>Cancel</Button>
          <Button type="submit" variant="primary" disabled={saving}>
            {saving ? "Creating..." : "Create Workspace"}
          </Button>
        </div>
      </form>
    </Modal>
  );
}
