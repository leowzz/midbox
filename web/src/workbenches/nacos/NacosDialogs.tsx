import { useEffect, useState, type FormEvent } from "react";
import { Plus, Trash2 } from "lucide-react";
import { Button, Modal, SlideDrawer } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { nacosMessages } from "@/i18n/workbenches/nacos";
import type { NacosNamespace } from "./types";

const CONFIG_TYPES = ["yaml", "json", "properties", "toml", "xml", "html", "text"] as const;

interface CreateConfigDrawerProps {
  open: boolean;
  defaultNamespace: string;
  namespaces: NacosNamespace[];
  onSubmit: (payload: {
    namespace: string;
    group: string;
    data_id: string;
    content: string;
    type: string;
    desc: string;
    app_name: string;
    tags: string;
  }) => Promise<void>;
  onClose: () => void;
}

export function CreateConfigDrawer({
  open,
  defaultNamespace,
  namespaces,
  onSubmit,
  onClose,
}: CreateConfigDrawerProps) {
  const { t } = useI18n();
  const nt = useScopedT(nacosMessages);
  const [namespace, setNamespace] = useState(defaultNamespace);
  const [dataId, setDataId] = useState("");
  const [group, setGroup] = useState("DEFAULT_GROUP");
  const [cfgType, setCfgType] = useState("yaml");
  const [appName, setAppName] = useState("");
  const [tags, setTags] = useState("");
  const [desc, setDesc] = useState("");
  const [content, setContent] = useState("");
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (open) {
      setNamespace(defaultNamespace);
      setDataId("");
      setGroup("DEFAULT_GROUP");
      setCfgType("yaml");
      setAppName("");
      setTags("");
      setDesc("");
      setContent("");
      setError(null);
    }
  }, [open, defaultNamespace]);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    if (!dataId.trim()) return;
    setSaving(true);
    setError(null);
    try {
      await onSubmit({
        namespace,
        group: group.trim() || "DEFAULT_GROUP",
        data_id: dataId.trim(),
        content,
        type: cfgType,
        desc: desc.trim(),
        app_name: appName.trim(),
        tags: tags.trim(),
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
      title={nt("cfg.createTitle")}
      subtitle={nt("cfg.createSubtitle")}
      size="lg"
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button type="submit" form="nacos-create-cfg" variant="primary" disabled={saving || !dataId.trim()}>
            <Plus className="w-3.5 h-3.5" />
            <span>{nt("btn.savePublish")}</span>
          </Button>
        </>
      }
    >
      <form id="nacos-create-cfg" onSubmit={(e) => void handleSubmit(e)} className="flex flex-col gap-3">
        {error && <div className="text-[12.5px] text-err bg-err-soft px-3 py-2 rounded-[7px]">{error}</div>}
        <div className="grid grid-cols-2 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{nt("ctx.namespace")}</span>
            <select
              value={namespace}
              onChange={(e) => setNamespace(e.target.value)}
              className="field-input font-mono text-[12.5px]"
            >
              {namespaces.map((ns) => (
                <option key={ns.namespace || "__public__"} value={ns.namespace}>
                  {ns.namespaceShowName} ({ns.namespace || "public"})
                </option>
              ))}
            </select>
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{nt("cfg.format")}</span>
            <select
              value={cfgType}
              onChange={(e) => setCfgType(e.target.value)}
              className="field-input font-mono text-[12.5px]"
            >
              {CONFIG_TYPES.map((ct) => (
                <option key={ct} value={ct}>
                  {ct}
                </option>
              ))}
            </select>
          </label>
        </div>

        <div className="grid grid-cols-2 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{nt("cfg.dataId")} *</span>
            <input
              required
              value={dataId}
              onChange={(e) => setDataId(e.target.value)}
              placeholder="application.yaml"
              className="field-input font-mono text-[12.5px]"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{nt("cfg.group")}</span>
            <input
              value={group}
              onChange={(e) => setGroup(e.target.value)}
              placeholder="DEFAULT_GROUP"
              className="field-input font-mono text-[12.5px]"
            />
          </label>
        </div>

        <div className="grid grid-cols-2 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{nt("cfg.appName")}</span>
            <input
              value={appName}
              onChange={(e) => setAppName(e.target.value)}
              placeholder="order-service"
              className="field-input font-mono text-[12.5px]"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{nt("cfg.tags")}</span>
            <input
              value={tags}
              onChange={(e) => setTags(e.target.value)}
              placeholder="core,runtime"
              className="field-input font-mono text-[12.5px]"
            />
          </label>
        </div>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{nt("cfg.desc")}</span>
          <input
            value={desc}
            onChange={(e) => setDesc(e.target.value)}
            placeholder="Configuration description"
            className="field-input text-[12.5px]"
          />
        </label>

        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{nt("cfg.content")}</span>
          <textarea
            value={content}
            onChange={(e) => setContent(e.target.value)}
            rows={12}
            spellCheck={false}
            placeholder={"server:\n  port: 8080\n"}
            className="field-input font-mono text-[12.5px] leading-[1.55]"
          />
        </label>
      </form>
    </SlideDrawer>
  );
}

interface RegisterInstanceDrawerProps {
  open: boolean;
  defaultService?: string;
  defaultGroup?: string;
  onSubmit: (payload: {
    service_name: string;
    group: string;
    ip: string;
    port: number;
    cluster: string;
    weight: number;
    ephemeral: boolean;
    metadata?: Record<string, string>;
  }) => Promise<void>;
  onClose: () => void;
}

export function RegisterInstanceDrawer({
  open,
  defaultService = "",
  defaultGroup = "DEFAULT_GROUP",
  onSubmit,
  onClose,
}: RegisterInstanceDrawerProps) {
  const { t } = useI18n();
  const nt = useScopedT(nacosMessages);
  const [serviceName, setServiceName] = useState(defaultService);
  const [group, setGroup] = useState(defaultGroup);
  const [ip, setIp] = useState("127.0.0.1");
  const [port, setPort] = useState("8080");
  const [cluster, setCluster] = useState("DEFAULT");
  const [weight, setWeight] = useState("1");
  const [ephemeral, setEphemeral] = useState(false);
  const [metaText, setMetaText] = useState(`{"version":"1.0.0"}`);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (open) {
      setServiceName(defaultService);
      setGroup(defaultGroup || "DEFAULT_GROUP");
      setIp("127.0.0.1");
      setPort("8080");
      setCluster("DEFAULT");
      setWeight("1");
      setEphemeral(false);
      setMetaText(`{"version":"1.0.0"}`);
      setError(null);
    }
  }, [open, defaultService, defaultGroup]);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setSaving(true);
    setError(null);
    try {
      let metadata: Record<string, string> | undefined;
      if (metaText.trim()) {
        const parsed = JSON.parse(metaText) as Record<string, unknown>;
        metadata = {};
        for (const [k, v] of Object.entries(parsed)) {
          metadata[k] = String(v);
        }
      }
      await onSubmit({
        service_name: serviceName.trim(),
        group: group.trim() || "DEFAULT_GROUP",
        ip: ip.trim(),
        port: Number(port) || 8080,
        cluster: cluster.trim() || "DEFAULT",
        weight: Number(weight) || 1,
        ephemeral,
        metadata,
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
      title={nt("svc.registerTitle")}
      subtitle={nt("svc.registerSubtitle")}
      size="md"
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button type="submit" form="nacos-reg-inst" variant="primary" disabled={saving || !serviceName.trim()}>
            <Plus className="w-3.5 h-3.5" />
            <span>{nt("btn.registerInstance")}</span>
          </Button>
        </>
      }
    >
      <form id="nacos-reg-inst" onSubmit={(e) => void handleSubmit(e)} className="flex flex-col gap-3">
        {error && <div className="text-[12.5px] text-err bg-err-soft px-3 py-2 rounded-[7px]">{error}</div>}
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{nt("svc.name")} *</span>
          <input
            required
            value={serviceName}
            onChange={(e) => setServiceName(e.target.value)}
            placeholder="order-service"
            className="field-input font-mono text-[12.5px]"
          />
        </label>
        <div className="grid grid-cols-2 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{nt("svc.group")}</span>
            <input
              value={group}
              onChange={(e) => setGroup(e.target.value)}
              className="field-input font-mono text-[12.5px]"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{nt("svc.cluster")}</span>
            <input
              value={cluster}
              onChange={(e) => setCluster(e.target.value)}
              className="field-input font-mono text-[12.5px]"
            />
          </label>
        </div>
        <div className="grid grid-cols-3 gap-2.5">
          <label className="flex flex-col gap-1 col-span-2">
            <span className="text-[12px] font-medium text-muted">{nt("svc.ip")} *</span>
            <input
              required
              value={ip}
              onChange={(e) => setIp(e.target.value)}
              className="field-input font-mono text-[12.5px]"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{nt("svc.port")} *</span>
            <input
              required
              type="number"
              min={1}
              max={65535}
              value={port}
              onChange={(e) => setPort(e.target.value)}
              className="field-input font-mono text-[12.5px]"
            />
          </label>
        </div>
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{nt("svc.weight")}</span>
          <input
            type="number"
            step="0.1"
            min={0}
            value={weight}
            onChange={(e) => setWeight(e.target.value)}
            className="field-input font-mono text-[12.5px]"
          />
        </label>
        <label className="flex items-center gap-2 text-[12.5px] text-ink cursor-pointer">
          <input
            type="checkbox"
            checked={ephemeral}
            onChange={(e) => setEphemeral(e.target.checked)}
          />
          <span>{nt("svc.ephemeralLabel")}</span>
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{nt("svc.metadataJson")}</span>
          <textarea
            rows={4}
            value={metaText}
            onChange={(e) => setMetaText(e.target.value)}
            spellCheck={false}
            className="field-input font-mono text-[12px]"
          />
        </label>
      </form>
    </SlideDrawer>
  );
}

interface NamespaceDrawerProps {
  open: boolean;
  editing: NacosNamespace | null;
  onCreate: (payload: { namespace: string; name: string; desc: string }) => Promise<void>;
  onUpdate: (payload: { namespace: string; name: string; desc: string }) => Promise<void>;
  onClose: () => void;
}

export function NamespaceDrawer({
  open,
  editing,
  onCreate,
  onUpdate,
  onClose,
}: NamespaceDrawerProps) {
  const { t } = useI18n();
  const nt = useScopedT(nacosMessages);
  const [id, setId] = useState("");
  const [name, setName] = useState("");
  const [desc, setDesc] = useState("");
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (open) {
      setId(editing?.namespace ?? "");
      setName(editing?.namespaceShowName ?? "");
      setDesc(editing?.namespaceDesc ?? "");
      setError(null);
    }
  }, [open, editing]);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setSaving(true);
    setError(null);
    try {
      if (editing) {
        await onUpdate({ namespace: editing.namespace, name: name.trim(), desc: desc.trim() });
      } else {
        await onCreate({ namespace: id.trim(), name: name.trim(), desc: desc.trim() });
      }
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
      title={editing ? nt("ns.editTitle") : nt("ns.createTitle")}
      size="sm"
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button type="submit" form="nacos-ns-form" variant="primary" disabled={saving || !name.trim()}>
            <span>{t("common.save")}</span>
          </Button>
        </>
      }
    >
      <form id="nacos-ns-form" onSubmit={(e) => void handleSubmit(e)} className="flex flex-col gap-3">
        {error && <div className="text-[12.5px] text-err bg-err-soft px-3 py-2 rounded-[7px]">{error}</div>}
        {!editing && (
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{nt("ns.id")}</span>
            <input
              value={id}
              onChange={(e) => setId(e.target.value)}
              placeholder={nt("ns.idPlaceholder")}
              className="field-input font-mono text-[12.5px]"
            />
          </label>
        )}
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{nt("ns.name")} *</span>
          <input
            required
            disabled={editing?.namespace === ""}
            value={name}
            onChange={(e) => setName(e.target.value)}
            placeholder="dev"
            className="field-input text-[12.5px]"
          />
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{nt("ns.desc")}</span>
          <textarea
            rows={3}
            value={desc}
            onChange={(e) => setDesc(e.target.value)}
            className="field-input text-[12.5px]"
          />
        </label>
      </form>
    </SlideDrawer>
  );
}

interface DangerConfirmModalProps {
  open: boolean;
  title: string;
  desc: string;
  confirmLabel: string;
  onConfirm: () => Promise<void>;
  onClose: () => void;
}

export function DangerConfirmModal({
  open,
  title,
  desc,
  confirmLabel,
  onConfirm,
  onClose,
}: DangerConfirmModalProps) {
  const { t } = useI18n();
  const [busy, setBusy] = useState(false);

  const run = async () => {
    setBusy(true);
    try {
      await onConfirm();
      onClose();
    } finally {
      setBusy(false);
    }
  };

  return (
    <Modal open={open} title={title} onClose={onClose}>
      <div className="flex flex-col gap-4">
        <p className="m-0 text-[13px] text-muted leading-relaxed">{desc}</p>
        <div className="flex items-center justify-end gap-2">
          <Button onClick={onClose} disabled={busy}>
            {t("common.cancel")}
          </Button>
          <Button variant="danger" onClick={() => void run()} disabled={busy}>
            <Trash2 className="w-3.5 h-3.5" />
            <span>{confirmLabel}</span>
          </Button>
        </div>
      </div>
    </Modal>
  );
}
