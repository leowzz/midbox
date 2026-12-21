import { useMemo, useState } from "react";
import { Copy, Trash2 } from "lucide-react";
import { Button } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useScopedT } from "@/i18n";
import { llmproxyMessages } from "@/i18n/workbenches/llmproxy";
import type { CassetteDetail } from "./types";

interface CassetteDetailHeaderProps {
  detail: CassetteDetail | null;
  baseUrl: string;
  onCopy: (text: string) => void;
  onRequestDelete: (key: string) => void;
}

export function CassetteDetailHeader({
  detail,
  baseUrl,
  onCopy,
  onRequestDelete,
}: CassetteDetailHeaderProps) {
  const lt = useScopedT(llmproxyMessages);

  if (!detail) {
    return (
      <div className="text-[12.5px] text-muted">{lt("detail.empty")}</div>
    );
  }

  const curlCmd = [
    `curl -X ${detail.method} "${baseUrl}${detail.path}${detail.query ? `?${detail.query}` : ""}"`,
    `  -H "Content-Type: application/json"`,
    `  -H "Authorization: Bearer sk-offline-replay"`,
    detail.request_body ? `  -d '${detail.request_body.replace(/'/g, "'\\''")}'` : "",
  ]
    .filter(Boolean)
    .join(" \\\n");

  const statusTone =
    detail.status_code >= 200 && detail.status_code < 300
      ? "bg-ok-soft text-ok"
      : detail.status_code >= 400
        ? "bg-err-soft text-err"
        : "bg-amber-soft text-amber";

  return (
    <div className="w-full flex items-start justify-between gap-3 flex-wrap">
      <div className="min-w-0">
        <div className="flex items-center gap-2 flex-wrap">
          <span className="font-mono text-[11.5px] font-semibold px-1.5 py-0.5 rounded bg-subtle border border-line">
            {detail.method}
          </span>
          <span className="font-mono text-[13px] font-semibold text-ink break-all">
            {detail.path}
            {detail.query ? `?${detail.query}` : ""}
          </span>
          <span className={`font-mono text-[11px] font-semibold px-1.5 py-0.5 rounded ${statusTone}`}>
            {detail.status_code}
          </span>
          {detail.model && (
            <span className="font-mono text-[11px] px-1.5 py-0.5 rounded bg-subtle text-ink border border-line">
              {detail.model}
            </span>
          )}
          {detail.stream && (
            <span className="text-[11px] px-1.5 py-0.5 rounded bg-amber-soft text-amber font-medium">
              {lt("detail.streamBadge")}
            </span>
          )}
        </div>
        <div className="text-[11.5px] text-muted font-mono mt-1 flex items-center gap-3 flex-wrap">
          <span>key: {detail.key.slice(0, 16)}…</span>
          <span>{detail.duration_ms}ms</span>
          <span>{new Date(detail.recorded_at).toLocaleString()}</span>
        </div>
      </div>

      <div className="flex items-center gap-1.5 shrink-0">
        <Button size="xs" variant="subtle" onClick={() => onCopy(detail.key)}>
          <Copy className="w-3 h-3" />
          <span>{lt("btn.copyKey")}</span>
        </Button>
        <Button size="xs" variant="subtle" onClick={() => onCopy(curlCmd)}>
          <Copy className="w-3 h-3" />
          <span>{lt("btn.copyCurl")}</span>
        </Button>
        <Button size="xs" variant="danger" onClick={() => onRequestDelete(detail.key)}>
          <Trash2 className="w-3 h-3" />
          <span>{lt("btn.delete")}</span>
        </Button>
      </div>
    </div>
  );
}

interface CassetteDetailBodyProps {
  detail: CassetteDetail | null;
  loading: boolean;
  onCopy: (text: string) => void;
}

export function CassetteDetailBody({
  detail,
  loading,
  onCopy,
}: CassetteDetailBodyProps) {
  const lt = useScopedT(llmproxyMessages);
  const [section, setSection] = useState<"response" | "request" | "headers">("response");

  const reqHeaderRows = useMemo(
    () =>
      Object.entries(detail?.request_headers || {}).map(([k, vals]) => ({
        key: k,
        value: vals.join(", "),
      })),
    [detail],
  );
  const respHeaderRows = useMemo(
    () =>
      Object.entries(detail?.response_headers || {}).map(([k, vals]) => ({
        key: k,
        value: vals.join(", "),
      })),
    [detail],
  );

  if (loading && !detail) {
    return (
      <div className="h-full flex items-center justify-center text-[13px] text-muted">
        Loading…
      </div>
    );
  }
  if (!detail) {
    return (
      <div className="h-full flex items-center justify-center text-[13px] text-muted px-6 text-center">
        {lt("detail.empty")}
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-3">
      <div className="flex items-center gap-1.5">
        {(["response", "request", "headers"] as const).map((tab) => (
          <button
            key={tab}
            type="button"
            onClick={() => setSection(tab)}
            className={`px-2.5 py-1 rounded-[6px] text-[12px] font-medium transition-colors ${
              section === tab
                ? "bg-accent text-accent-fg"
                : "text-muted hover:text-ink hover:bg-hover"
            }`}
          >
            {lt(`detail.${tab}`)}
          </button>
        ))}
      </div>

      {section === "response" && (
        <JsonCodeBlock
          value={detail.response_body || "(empty response body)"}
          label={detail.stream ? "SSE" : "JSON"}
          onCopy={onCopy}
        />
      )}
      {section === "request" && (
        <JsonCodeBlock
          value={detail.request_body || "(empty request body)"}
          label="JSON"
          onCopy={onCopy}
        />
      )}
      {section === "headers" && (
        <div className="flex flex-col gap-4">
          <KeyValueTable
            keyHeader={lt("detail.reqHeaders")}
            valueHeader="Value"
            rows={reqHeaderRows}
          />
          <KeyValueTable
            keyHeader={lt("detail.respHeaders")}
            valueHeader="Value"
            rows={respHeaderRows}
          />
        </div>
      )}
    </div>
  );
}
