import { useEffect, useState } from "react";
import { api, formatBytes } from "@/api/client";
import { JsonCodeBlock, KeyValueTable, QueryStudio, WorkbenchShell } from "@/components/workbench";
import { useI18n } from "@/i18n";
import type { WorkbenchProps } from "@/workbenches/registry";

export default function FallbackWorkbench({
  project,
  service,
  initialTab,
  onTabNavigate,
  onCopy,
  onToast,
  onConfigure,
  onServiceAction,
}: WorkbenchProps) {
  const { t } = useI18n();
  const resolveTab = (t?: string): "inspector" | "runtime" =>
    t === "runtime" || t === "quickstart" ? "runtime" : "inspector";
  const [activeTab, setActiveTab] = useState<"inspector" | "runtime">(() => resolveTab(initialTab));

  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);
  const [action, setAction] = useState("info");
  const [paramsText, setParamsText] = useState("{}");
  const [result, setResult] = useState<unknown>(null);
  const [elapsedMs, setElapsedMs] = useState<number | null>(null);
  const [executing, setExecuting] = useState(false);

  const runInspect = async () => {
    setExecuting(true);
    const t0 = performance.now();
    try {
      const parsed = paramsText.trim() ? JSON.parse(paramsText) : {};
      const res = await api.inspectService(project, service.meta.type, action.trim(), parsed);
      setResult(res);
      setElapsedMs(Math.round((performance.now() - t0) * 10) / 10);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setExecuting(false);
    }
  };

  return (
    <WorkbenchShell
      service={service}
      tabs={[
        { id: "inspector", label: t("common.inspector") },
        { id: "runtime", label: t("common.runtime") },
      ]}
      activeTab={activeTab}
      onTabChange={(id) => {
        const next = id as "inspector" | "runtime";
        setActiveTab(next);
        onTabNavigate?.(next);
      }}
      allowWhenStopped={activeTab === "runtime"}
      onCopy={onCopy}
      onConfigure={onConfigure}
      onServiceAction={onServiceAction}
    >
      {activeTab === "inspector" && service.inspectable ? (
        <QueryStudio
          title={t("fallback.rawInspector")}
          query={paramsText}
          placeholder='{"limit": 50}'
          onQueryChange={setParamsText}
          onRun={() => void runInspect()}
          running={executing}
          editorToolbarExtra={
            <input
              type="text"
              value={action}
              onChange={(e) => setAction(e.target.value)}
              placeholder={t("fallback.actionPlaceholder")}
              aria-label={t("fallback.actionAria")}
              className="field-input font-mono h-7 !py-0 !px-2 text-[12px] w-[160px]"
            />
          }
          resultMeta={elapsedMs !== null ? `${elapsedMs} ms` : undefined}
          resultBody={
            result !== null ? (
              <JsonCodeBlock value={result} onCopy={onCopy} />
            ) : (
              <div className="text-faint text-[12.5px] py-6 text-center">
                {t("fallback.emptyHint")}
              </div>
            )
          }
        />
      ) : (
        <div className="flex-1 overflow-y-auto min-h-0">
          <div className="w-full max-w-[960px] mx-auto flex flex-col gap-4 pb-4">
            <div className="grid grid-cols-3 gap-3 tnum">
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs">
                <div className="text-[11.5px] text-muted">{t("common.items")}</div>
                <div className="text-[18px] font-semibold font-mono mt-1">
                  {service.metrics.item_count.toLocaleString()}
                </div>
              </div>
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs">
                <div className="text-[11.5px] text-muted">{t("common.opsPerSec")}</div>
                <div className="text-[18px] font-semibold font-mono mt-1">
                  {Math.round(service.metrics.ops_per_sec).toLocaleString()}
                </div>
              </div>
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs">
                <div className="text-[11.5px] text-muted">{t("common.storage")}</div>
                <div className="text-[18px] font-semibold font-mono mt-1">
                  {formatBytes(service.metrics.storage_bytes)}
                </div>
              </div>
            </div>

            <KeyValueTable
              keyHeader={t("fallback.serviceProperty")}
              valueHeader={t("common.value")}
              rows={[
                { key: "type", value: service.meta.type },
                { key: "protocol", value: service.meta.protocol },
                { key: "engine", value: service.meta.engine },
                { key: "endpoint", value: `${service.host}:${service.port}` },
                { key: "data_dir", value: service.data_dir || "-" },
              ]}
            />
          </div>
        </div>
      )}
    </WorkbenchShell>
  );
}
