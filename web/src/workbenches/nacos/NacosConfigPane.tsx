import { useEffect, useMemo, useState } from "react";
import {
  Copy,
  FileCode2,
  FolderOpen,
  History,
  RotateCcw,
  Save,
  Trash2,
  Undo2,
} from "lucide-react";
import { Button, SlideDrawer } from "@/components/ui";
import { JsonCodeBlock } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { nacosMessages } from "@/i18n/workbenches/nacos";
import { ConfigCodeEditor, configTypeToLanguage } from "./ConfigCodeEditor";
import { computeLineDiff } from "./diff";
import type { NacosConfigDetail, NacosConfigHistory } from "./types";

const CONFIG_TYPES = ["yaml", "json", "properties", "toml", "xml", "html", "text"] as const;

interface NacosConfigHeaderProps {
  detail: NacosConfigDetail | null;
  dirty: boolean;
  saving: boolean;
  onSave: () => void;
  onDiscard: () => void;
  onOpenHistory: () => void;
  onCopy: (text: string) => void;
  onRequestDelete: (group: string, dataId: string) => void;
}

export function NacosConfigHeader({
  detail,
  dirty,
  saving,
  onSave,
  onDiscard,
  onOpenHistory,
  onCopy,
  onRequestDelete,
}: NacosConfigHeaderProps) {
  const nt = useScopedT(nacosMessages);
  if (!detail) {
    return <span className="text-[12.5px] text-faint">{nt("empty.selectConfig")}</span>;
  }
  const cfg = detail.config;
  return (
    <div className="flex items-center justify-between gap-2 w-full flex-wrap">
      <div className="flex items-center gap-2 min-w-0 flex-wrap">
        <FileCode2 className="w-4 h-4 text-muted shrink-0" />
        <span className="font-mono text-[13px] font-semibold text-ink truncate">
          {cfg.data_id}
        </span>
        <span className="px-1.5 py-0.5 rounded bg-subtle border border-line font-mono text-[11px] text-muted">
          {cfg.group}
        </span>
        <span className="px-1.5 py-0.5 rounded bg-subtle border border-line font-mono text-[10.5px] uppercase text-ink">
          {cfg.type}
        </span>
        {dirty && (
          <span className="px-1.5 py-0.5 rounded bg-amber-soft text-amber text-[11px] font-medium">
            {nt("cfg.unsaved")}
          </span>
        )}
      </div>
      <div className="flex items-center gap-1.5 flex-wrap">
        {dirty && (
          <Button size="xs" onClick={onDiscard} disabled={saving}>
            <Undo2 className="w-3 h-3" />
            <span>{nt("btn.discard")}</span>
          </Button>
        )}
        <Button size="xs" variant="primary" onClick={onSave} disabled={!dirty || saving}>
          <Save className="w-3 h-3" />
          <span>{nt("btn.savePublish")}</span>
        </Button>
        <Button size="xs" onClick={onOpenHistory}>
          <History className="w-3 h-3" />
          <span>
            {nt("btn.history")} ({detail.history_count})
          </span>
        </Button>
        <Button size="xs" onClick={() => onCopy(cfg.content)}>
          <Copy className="w-3 h-3" />
          <span>{nt("btn.copyContent")}</span>
        </Button>
        <Button
          size="xs"
          variant="danger"
          onClick={() => onRequestDelete(cfg.group, cfg.data_id)}
        >
          <Trash2 className="w-3 h-3" />
        </Button>
      </div>
    </div>
  );
}

interface NacosConfigBodyProps {
  detail: NacosConfigDetail | null;
  loading: boolean;
  content: string;
  cfgType: string;
  desc: string;
  appName: string;
  tags: string;
  onContentChange: (v: string) => void;
  onTypeChange: (v: string) => void;
  onDescChange: (v: string) => void;
  onAppNameChange: (v: string) => void;
  onTagsChange: (v: string) => void;
  onSaveShortcut?: () => void;
  onCopy: (text: string) => void;
}

export function NacosConfigBody({
  detail,
  loading,
  content,
  cfgType,
  desc,
  appName,
  tags,
  onContentChange,
  onTypeChange,
  onDescChange,
  onAppNameChange,
  onTagsChange,
  onSaveShortcut,
  onCopy,
}: NacosConfigBodyProps) {
  const nt = useScopedT(nacosMessages);
  if (loading && !detail) {
    return <div className="p-6 text-[13px] text-muted">Loading...</div>;
  }
  if (!detail) {
    return (
      <div className="flex-1 flex items-center justify-center p-8 text-[13px] text-faint text-center">
        {nt("empty.selectConfig")}
      </div>
    );
  }
  const cfg = detail.config;
  return (
    <div className="flex flex-col gap-3 h-full min-h-0">
      <div className="grid grid-cols-1 md:grid-cols-4 gap-2.5 bg-subtle border border-line rounded-[8px] p-2.5">
        <label className="flex flex-col gap-1">
          <span className="text-[11px] text-muted">{nt("cfg.format")}</span>
          <select
            value={cfgType}
            onChange={(e) => onTypeChange(e.target.value)}
            className="field-input h-7 !py-0 font-mono text-[12px]"
          >
            {CONFIG_TYPES.map((ct) => (
              <option key={ct} value={ct}>
                {ct}
              </option>
            ))}
          </select>
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-[11px] text-muted">{nt("cfg.appName")}</span>
          <input
            value={appName}
            onChange={(e) => onAppNameChange(e.target.value)}
            placeholder="my-service"
            className="field-input h-7 !py-0 font-mono text-[12px]"
          />
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-[11px] text-muted">{nt("cfg.tags")}</span>
          <input
            value={tags}
            onChange={(e) => onTagsChange(e.target.value)}
            placeholder="core,runtime"
            className="field-input h-7 !py-0 font-mono text-[12px]"
          />
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-[11px] text-muted">{nt("cfg.desc")}</span>
          <input
            value={desc}
            onChange={(e) => onDescChange(e.target.value)}
            placeholder="Config description"
            className="field-input h-7 !py-0 text-[12px]"
          />
        </label>
      </div>

      <div className="flex items-center justify-between gap-2 flex-wrap text-[11.5px] font-mono text-muted px-0.5">
        <div className="flex items-center gap-3 flex-wrap min-w-0">
          <span>
            {nt("cfg.md5")}: <strong className="text-ink">{cfg.md5}</strong>
          </span>
          {detail.file_path && (
            <button
              type="button"
              onClick={() => onCopy(detail.file_path)}
              title={nt("btn.copyPath")}
              className="inline-flex items-center gap-1 text-muted hover:text-ink cursor-pointer bg-transparent border-0 p-0 max-w-full truncate"
            >
              <FolderOpen className="w-3 h-3 shrink-0" />
              <span className="truncate">{detail.file_path}</span>
            </button>
          )}
        </div>
        <span className="text-faint tnum">
          {new Date(cfg.updated_at).toLocaleString()}
        </span>
      </div>

      <ConfigCodeEditor
        value={content}
        format={cfgType}
        onChange={onContentChange}
        onSaveShortcut={onSaveShortcut}
      />
    </div>
  );
}

type HistoryViewMode = "vsPrev" | "vsCurrent" | "full";

interface NacosHistoryDrawerProps {
  open: boolean;
  detail: NacosConfigDetail | null;
  onRollback: (nid: number) => Promise<void>;
  onCopy: (text: string) => void;
  onClose: () => void;
}

export function NacosHistoryDrawer({
  open,
  detail,
  onRollback,
  onCopy,
  onClose,
}: NacosHistoryDrawerProps) {
  const { t } = useI18n();
  const nt = useScopedT(nacosMessages);
  const [selected, setSelected] = useState<NacosConfigHistory | null>(null);
  const [viewMode, setViewMode] = useState<HistoryViewMode>("vsPrev");
  const [rolling, setRolling] = useState(false);

  const history = detail?.history ?? [];

  useEffect(() => {
    if (open) {
      const first = history[0] ?? null;
      setSelected(first);
      setViewMode(history.length > 1 ? "vsPrev" : "full");
    }
  }, [open, detail?.config.group, detail?.config.data_id, detail?.config.md5]);

  const selectedIndex = useMemo(
    () => (selected ? history.findIndex((h) => h.id === selected.id) : -1),
    [history, selected],
  );
  const prevRevision =
    selectedIndex >= 0 && selectedIndex + 1 < history.length
      ? history[selectedIndex + 1]
      : null;

  const diffData = useMemo(() => {
    if (!selected || viewMode === "full") return null;
    if (viewMode === "vsPrev") {
      return {
        fromLabel: prevRevision ? `#${prevRevision.id}` : "∅",
        toLabel: `#${selected.id}`,
        result: computeLineDiff(prevRevision?.content ?? "", selected.content),
      };
    }
    return {
      fromLabel: nt("cfg.currentVersion"),
      toLabel: `#${selected.id}`,
      result: computeLineDiff(detail?.config.content ?? "", selected.content),
    };
  }, [selected, viewMode, prevRevision, detail?.config.content, nt]);

  const opLabel = (op: string) => {
    if (op === "I") return nt("cfg.opInsert");
    if (op === "D") return nt("cfg.opDelete");
    return nt("cfg.opUpdate");
  };

  const handleRollback = async (nid: number) => {
    setRolling(true);
    try {
      await onRollback(nid);
      onClose();
    } finally {
      setRolling(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={nt("cfg.historyTitle")}
      subtitle={
        detail
          ? nt("cfg.historySubtitle", {
              group: detail.config.group,
              dataId: detail.config.data_id,
            })
          : ""
      }
      size="lg"
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.close")}</Button>
          {selected && (
            <Button
              variant="primary"
              disabled={rolling}
              onClick={() => void handleRollback(selected.id)}
            >
              <RotateCcw className="w-3.5 h-3.5" />
              <span>{nt("btn.rollback")}</span>
            </Button>
          )}
        </>
      }
    >
      {history.length === 0 ? (
        <div className="text-[13px] text-muted py-6 text-center">{nt("empty.history")}</div>
      ) : (
        <div className="flex flex-col gap-3">
          <div className="flex flex-col gap-1.5 max-h-[200px] overflow-y-auto pr-1">
            {history.map((h) => {
              const active = selected?.id === h.id;
              return (
                <button
                  key={h.id}
                  type="button"
                  onClick={() => setSelected(h)}
                  className={`w-full text-left px-3 py-2 rounded-[8px] border transition-colors cursor-pointer ${
                    active
                      ? "border-accent bg-subtle"
                      : "border-line bg-surface hover:bg-hover"
                  }`}
                >
                  <div className="flex items-center justify-between gap-2">
                    <div className="flex items-center gap-2 font-mono text-[12px]">
                      <span className="font-semibold text-ink">#{h.id}</span>
                      <span className="px-1.5 py-0.5 rounded bg-subtle border border-line text-[10.5px]">
                        {opLabel(h.op_type)}
                      </span>
                      <span className="text-faint">{h.md5.slice(0, 10)}</span>
                    </div>
                    <span className="text-[11px] font-mono text-muted tnum">
                      {new Date(h.created_at).toLocaleString()}
                    </span>
                  </div>
                  {(h.src_user || h.src_ip) && (
                    <div className="text-[11px] text-faint font-mono mt-0.5">
                      {h.src_user || "client"} @ {h.src_ip || "127.0.0.1"}
                    </div>
                  )}
                </button>
              );
            })}
          </div>

          {selected && (
            <div className="flex flex-col gap-2">
              <div className="flex items-center justify-between gap-2 flex-wrap">
                <div className="flex items-center gap-1">
                  {(
                    [
                      ["vsPrev", nt("cfg.diffVsPrev")],
                      ["vsCurrent", nt("cfg.diffVsCurrent")],
                      ["full", nt("cfg.fullContent")],
                    ] as const
                  ).map(([mode, label]) => (
                    <button
                      key={mode}
                      type="button"
                      onClick={() => setViewMode(mode)}
                      className={`px-2 py-1 rounded-[6px] text-[11.5px] cursor-pointer transition-colors ${
                        viewMode === mode
                          ? "bg-accent text-accent-fg font-medium"
                          : "bg-subtle text-muted hover:text-ink border border-line"
                      }`}
                    >
                      {label}
                    </button>
                  ))}
                </div>
                {diffData && (
                  <div className="flex items-center gap-2 font-mono text-[11.5px] tnum">
                    <span className="text-muted">
                      {diffData.fromLabel} → {diffData.toLabel}
                    </span>
                    <span className="px-1.5 py-0.5 rounded bg-ok-soft text-ok font-semibold">
                      +{diffData.result.added}
                    </span>
                    <span className="px-1.5 py-0.5 rounded bg-err-soft text-err font-semibold">
                      -{diffData.result.removed}
                    </span>
                  </div>
                )}
              </div>

              {viewMode === "full" ? (
                <JsonCodeBlock
                  value={selected.content}
                  label={`#${selected.id} · ${(selected.type || "text").toUpperCase()}`}
                  language={configTypeToLanguage(selected.type)}
                  onCopy={onCopy}
                  maxHeight="max-h-[380px]"
                />
              ) : diffData && diffData.result.identical ? (
                <div className="px-3.5 py-5 rounded-[8px] border border-line bg-subtle text-center text-[12.5px] text-muted">
                  {nt("cfg.diffIdentical")}
                </div>
              ) : (
                <div className="rounded-[8px] border border-line bg-code overflow-auto max-h-[380px]">
                  {viewMode === "vsPrev" && !prevRevision && (
                    <div className="px-3 py-1.5 text-[11px] text-muted bg-subtle border-b border-line">
                      {nt("cfg.diffNoPrev")}
                    </div>
                  )}
                  <table className="w-full border-collapse font-mono text-[12px] leading-[1.55] tnum">
                    <tbody>
                      {diffData?.result.lines.map((line, idx) => {
                        const rowCls =
                          line.kind === "add"
                            ? "bg-ok-soft/75 text-ink"
                            : line.kind === "del"
                              ? "bg-err-soft/75 text-ink"
                              : "text-muted";
                        const sign =
                          line.kind === "add" ? "+" : line.kind === "del" ? "-" : " ";
                        const signCls =
                          line.kind === "add"
                            ? "text-ok font-semibold"
                            : line.kind === "del"
                              ? "text-err font-semibold"
                              : "text-faint";
                        return (
                          <tr key={idx} className={rowCls}>
                            <td className="select-none px-2 py-0 text-right text-[11px] text-faint w-[38px] border-r border-line/50 align-top">
                              {line.oldLine ?? ""}
                            </td>
                            <td className="select-none px-2 py-0 text-right text-[11px] text-faint w-[38px] border-r border-line/50 align-top">
                              {line.newLine ?? ""}
                            </td>
                            <td className={`select-none px-1.5 py-0 w-[18px] text-center align-top ${signCls}`}>
                              {sign}
                            </td>
                            <td className="px-2 py-0 whitespace-pre">
                              {line.text || " "}
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
              )}
            </div>
          )}
        </div>
      )}
    </SlideDrawer>
  );
}
