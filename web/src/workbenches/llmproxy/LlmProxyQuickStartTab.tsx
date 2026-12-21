import { useMemo, useState } from "react";
import { Copy, Send, Sparkles } from "lucide-react";
import { formatBytes } from "@/api/client";
import type { ServiceSnapshot } from "@/api/types";
import { Button } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { llmproxyMessages } from "@/i18n/workbenches/llmproxy";
import type { LlmProxyOverview } from "./types";

interface LlmProxyQuickStartTabProps {
  service: ServiceSnapshot;
  overview: LlmProxyOverview | null;
  running: boolean;
  baseUrl: string;
  onOpenSend: () => void;
  onSeedDemo: () => void;
  onCopy: (text: string) => void;
}

type SnippetTab = "curl" | "python" | "yaml" | "cli";

export function LlmProxyQuickStartTab({
  service,
  overview,
  running,
  baseUrl,
  onOpenSend,
  onSeedDemo,
  onCopy,
}: LlmProxyQuickStartTabProps) {
  const { t } = useI18n();
  const lt = useScopedT(llmproxyMessages);
  const [tab, setTab] = useState<SnippetTab>("curl");

  const openAIBase = `${baseUrl}/v1`;
  const snippets = useMemo(
    () => ({
      curl: `curl -X POST "${openAIBase}/chat/completions" \\
  -H "Content-Type: application/json" \\
  -H "Authorization: Bearer $LLM_API_KEY" \\
  -d '{"model":"deepseek-flash","temperature":0,"messages":[{"role":"user","content":"hello"}]}'`,
      python: `from openai import OpenAI

client = OpenAI(
    base_url="${openAIBase}",
    api_key="sk-offline-replay",  # real key only needed on record/miss
)
resp = client.chat.completions.create(
    model="deepseek-flash",
    temperature=0,
    messages=[{"role": "user", "content": "hello"}],
)
print(resp.choices[0].message.content)`,
      yaml: `profiles:
  eval:
    services:
      llmproxy:
        enabled: true
        options:
          mode: auto
          upstream_url: https://api.openai.com`,
      cli: `# Configure upstream & record once, then switch to offline replay
midbox config set llmproxy --set upstream_url=https://api.openai.com --set mode=auto --enable
midbox inspect llmproxy set_mode --param mode=replay
midbox env --services llmproxy --format export`,
    }),
    [openAIBase],
  );

  const hitPct = overview ? `${Math.round((overview.hit_rate || 0) * 100)}%` : "0%";
  const upstream = overview?.upstream_url || String(service.options?.upstream_url || "");

  return (
    <div className="flex-1 overflow-y-auto min-h-0">
      <div className="w-full max-w-[980px] mx-auto flex flex-col gap-4 pb-4">
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{lt("metric.cassettes")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {(overview?.entries ?? service.metrics.item_count).toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{lt("metric.hits")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5 text-ok">
              {(overview?.hits ?? 0).toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{lt("metric.misses")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {(overview?.misses ?? 0).toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{lt("metric.storage")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {formatBytes(overview?.storage_bytes ?? service.metrics.storage_bytes)}
            </div>
          </div>
        </div>

        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
          <div>
            <div className="text-[13.5px] font-semibold text-ink">{lt("demo.title")}</div>
            <div className="text-[12px] text-muted mt-0.5">{lt("demo.desc")}</div>
          </div>
          <div className="flex items-center gap-2">
            <Button size="sm" disabled={!running} onClick={onOpenSend}>
              <Send className="w-3.5 h-3.5" />
              <span>{lt("btn.sendTest")}</span>
            </Button>
            <Button size="sm" variant="primary" disabled={!running} onClick={onSeedDemo}>
              <Sparkles className="w-3.5 h-3.5" />
              <span>{t("common.seedDemo")}</span>
            </Button>
          </div>
        </div>

        <KeyValueTable
          keyHeader={lt("runtime.header")}
          valueHeader={t("common.value")}
          rows={[
            {
              key: lt("runtime.endpoint"),
              value: (
                <div className="flex items-center justify-between gap-2">
                  <span className="font-mono">{openAIBase}</span>
                  <Button size="xs" variant="subtle" onClick={() => onCopy(openAIBase)}>
                    <Copy className="w-3 h-3" />
                    <span>{t("common.copy")}</span>
                  </Button>
                </div>
              ),
            },
            {
              key: lt("runtime.proxyUrl"),
              value: (
                <div className="flex items-center justify-between gap-2">
                  <span className="font-mono">{baseUrl}</span>
                  <Button size="xs" variant="subtle" onClick={() => onCopy(baseUrl)}>
                    <Copy className="w-3 h-3" />
                    <span>{t("common.copy")}</span>
                  </Button>
                </div>
              ),
            },
            { key: lt("runtime.mode"), value: overview?.mode || String(service.options?.mode || "auto") },
            { key: lt("runtime.upstream"), value: upstream || lt("runtime.upstreamEmpty") },
            { key: lt("runtime.hitRate"), value: hitPct },
            { key: lt("runtime.cassetteDir"), value: overview?.cassette_dir || service.data_dir || "-" },
          ]}
        />

        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <div className="text-[13px] font-semibold text-ink">{lt("snippets.title")}</div>
            <div className="flex items-center gap-1">
              {(["curl", "python", "yaml", "cli"] as const).map((k) => (
                <button
                  key={k}
                  type="button"
                  onClick={() => setTab(k)}
                  className={`px-2.5 py-1 rounded-[6px] text-[12px] font-medium transition-colors ${
                    tab === k ? "bg-accent text-accent-fg" : "text-muted hover:text-ink hover:bg-hover"
                  }`}
                >
                  {k.toUpperCase()}
                </button>
              ))}
            </div>
          </div>
          <JsonCodeBlock
            value={snippets[tab]}
            label={tab.toUpperCase()}
            onCopy={onCopy}
          />
        </div>
      </div>
    </div>
  );
}
