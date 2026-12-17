import { useState } from "react";
import { api, formatBytes } from "@/api/client";
import { AddrChip, Button, StatusPill } from "@/components/ui";
import type { WorkbenchProps } from "@/workbenches/registry";

export default function FallbackWorkbench({
  project,
  service,
  onCopy,
  onToast,
  onServiceAction,
}: WorkbenchProps) {
  const [action, setAction] = useState("info");
  const [paramsText, setParamsText] = useState("{}");
  const [result, setResult] = useState<string>("");
  const running = service.state === "running";
  const addr = `${service.host}:${service.port}`;

  const runInspect = async (e: React.FormEvent) => {
    e.preventDefault();
    try {
      const parsed = paramsText.trim() ? JSON.parse(paramsText) : {};
      const res = await api.inspectService(project, service.meta.type, action.trim(), parsed);
      setResult(JSON.stringify(res, null, 2));
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  return (
    <div className="flex-1 overflow-y-auto px-4 py-4 md:px-8 md:py-[26px]">
      <div className="w-full max-w-[960px] mx-auto flex flex-col gap-5">
        <div className="flex items-center justify-between gap-3 flex-wrap">
          <div className="flex items-center gap-2.5 flex-wrap">
            <h1 className="m-0 text-[20px] font-semibold tracking-[-0.025em]">
              {service.meta.display_name}
            </h1>
            <StatusPill state={service.state} />
            <AddrChip addr={addr} onCopy={onCopy} />
          </div>
          {running ? (
            <Button variant="danger" onClick={() => onServiceAction(service.meta.type, "stop")}>
              Stop
            </Button>
          ) : (
            <Button variant="primary" onClick={() => onServiceAction(service.meta.type, "start")}>
              Start
            </Button>
          )}
        </div>

        <div className="grid grid-cols-3 gap-3 tnum">
          <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs">
            <div className="text-[11.5px] text-muted">Items</div>
            <div className="text-[18px] font-semibold font-mono mt-1">
              {running ? service.metrics.item_count.toLocaleString() : "—"}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs">
            <div className="text-[11.5px] text-muted">Ops/s</div>
            <div className="text-[18px] font-semibold font-mono mt-1">
              {running ? Math.round(service.metrics.ops_per_sec).toLocaleString() : "—"}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs">
            <div className="text-[11.5px] text-muted">Storage</div>
            <div className="text-[18px] font-semibold font-mono mt-1">
              {formatBytes(service.metrics.storage_bytes)}
            </div>
          </div>
        </div>

        {service.inspectable && running && (
          <div className="bg-surface border border-line rounded-[12px] p-5 shadow-sm flex flex-col gap-3.5">
            <div className="text-[14px] font-semibold">Raw Inspector</div>
            <form onSubmit={(e) => void runInspect(e)} className="flex flex-col gap-3">
              <div className="flex items-center gap-2">
                <input
                  type="text"
                  value={action}
                  onChange={(e) => setAction(e.target.value)}
                  placeholder="action"
                  className="field-input font-mono flex-1"
                />
                <Button type="submit" variant="primary">
                  Execute
                </Button>
              </div>
              <textarea
                rows={3}
                value={paramsText}
                onChange={(e) => setParamsText(e.target.value)}
                className="field-input font-mono text-[12px]"
              />
            </form>
            {result && (
              <pre className="m-0 p-3 bg-code border border-line rounded-[8px] font-mono text-[12px] overflow-x-auto">
                {result}
              </pre>
            )}
          </div>
        )}
      </div>
    </div>
  );
}
