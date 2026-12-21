import { useEffect, useMemo, useState } from "react";
import { RefreshCw, Send, Sparkles, Trash2 } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, IconButton } from "@/components/ui";
import { SplitBrowser, WorkbenchShell, type BrowserItem } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { llmproxyMessages } from "@/i18n/workbenches/llmproxy";
import type { WorkbenchProps } from "@/workbenches/registry";
import { CassetteDetailBody, CassetteDetailHeader } from "./CassetteDetailPane";
import { DangerConfirmModal, SendTestLlmDrawer } from "./LlmProxyDialogs";
import { LlmProxyQuickStartTab } from "./LlmProxyQuickStartTab";
import { useLlmProxyState } from "./useLlmProxyState";
import type { LlmProxyTab, ProxyMode } from "./types";

function statusBadgeClass(code: number): string {
  if (code === 101 || (code >= 200 && code < 300)) return "bg-ok-soft text-ok";
  if (code >= 400) return "bg-err-soft text-err";
  return "bg-amber-soft text-amber";
}

export default function LlmProxyWorkbench({
  project,
  service,
  initialTab,
  onTabNavigate,
  onCopy,
  onToast,
  onRefresh,
  onConfigure,
  onServiceAction,
}: WorkbenchProps) {
  const { t } = useI18n();
  const lt = useScopedT(llmproxyMessages);
  const resolveTab = (tab?: string): LlmProxyTab =>
    tab === "quickstart" || tab === "runtime" ? "quickstart" : "cassettes";

  const [activeTab, setActiveTab] = useState<LlmProxyTab>(() => resolveTab(initialTab));
  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);

  const running = service.state === "running";
  const st = useLlmProxyState({ project, running, activeTab, onToast, onRefresh });

  const [sendOpen, setSendOpen] = useState(false);
  const [confirmClearOpen, setConfirmClearOpen] = useState(false);
  const [pendingDeleteKey, setPendingDeleteKey] = useState<string | null>(null);

  const host = st.overview?.host || service.host || "127.0.0.1";
  const port = st.overview?.port || service.port || 20490;
  const baseUrl = `http://${host === "0.0.0.0" ? "127.0.0.1" : host}:${port}`;
  const activeMode = (st.overview?.mode || service.options?.mode || "auto") as ProxyMode;

  const browserItems: BrowserItem[] = useMemo(
    () =>
      st.cassettes.map((c) => ({
        id: c.key,
        label: `${c.method} ${c.path}${c.model ? ` · ${c.model}` : ""}`,
        sublabel: `${c.key.slice(0, 10)} · ${formatBytes(c.response_bytes)} · ${c.duration_ms}ms${
          c.protocol === "websocket"
            ? ` · WS (${c.ws_frames ?? 0})`
            : c.stream
              ? " · SSE"
              : ""
        }`,
        badge: String(c.status_code),
        badgeClass: statusBadgeClass(c.status_code),
      })),
    [st.cassettes],
  );

  const handleTabChange = (id: string) => {
    const next = resolveTab(id);
    setActiveTab(next);
    onTabNavigate?.(next);
  };

  return (
    <>
      <WorkbenchShell
        service={service}
        allowWhenStopped={activeTab === "quickstart"}
        tabs={[
          { id: "cassettes", label: lt("tab.cassettes"), badge: running ? st.totalCount : undefined },
          { id: "quickstart", label: lt("tab.quickstart") },
        ]}
        activeTab={activeTab}
        onTabChange={handleTabChange}
        headerMeta={
          running && st.overview ? (
            <div className="flex items-center gap-2 text-[11.5px] font-mono text-muted">
              <span className="px-1.5 py-0.5 rounded bg-subtle border border-line text-ink">
                {activeMode}
              </span>
              <span>
                hits:{st.overview.hits} / miss:{st.overview.misses}
              </span>
            </div>
          ) : undefined
        }
        contextSlot={
          running && activeTab === "cassettes" ? (
            <div className="flex items-center gap-1.5">
              <span className="text-[12px] text-muted">{lt("mode.label")}:</span>
              {(["auto", "record", "replay"] as const).map((m) => (
                <button
                  key={m}
                  type="button"
                  onClick={() => void st.handleSetMode(m)}
                  className={`px-2 py-1 rounded-[6px] text-[11.5px] font-mono font-medium transition-colors ${
                    activeMode === m
                      ? "bg-accent text-accent-fg"
                      : "bg-subtle text-muted hover:text-ink border border-line"
                  }`}
                >
                  {m}
                </button>
              ))}
            </div>
          ) : undefined
        }
        actions={
          running && activeTab === "cassettes" ? (
            <div className="flex items-center gap-1.5">
              <IconButton title={t("common.refresh")} onClick={() => void st.loadList(false)}>
                <RefreshCw className={`w-3.5 h-3.5 ${st.loading ? "animate-spin" : ""}`} />
              </IconButton>
              <Button size="sm" onClick={() => setSendOpen(true)}>
                <Send className="w-3.5 h-3.5" />
                <span>{lt("btn.sendTest")}</span>
              </Button>
              <Button size="sm" onClick={() => void st.handleSeedDemo()}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{t("common.seedDemo")}</span>
              </Button>
              {st.totalCount > 0 && (
                <Button size="sm" variant="danger" onClick={() => setConfirmClearOpen(true)}>
                  <Trash2 className="w-3.5 h-3.5" />
                  <span>{lt("btn.clearAll")}</span>
                </Button>
              )}
            </div>
          ) : undefined
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
      >
        {activeTab === "quickstart" ? (
          <LlmProxyQuickStartTab
            service={service}
            overview={st.overview}
            running={running}
            baseUrl={baseUrl}
            onOpenSend={() => setSendOpen(true)}
            onSeedDemo={() => void st.handleSeedDemo()}
            onCopy={onCopy}
          />
        ) : (
          <SplitBrowser
            filter={st.search}
            filterPlaceholder={lt("search.placeholder")}
            filterResetValue=""
            liveFilter
            onFilterChange={st.setSearch}
            onFilterSubmit={() => void st.loadList(false)}
            countLabel={`${st.totalCount}`}
            defaultLeftWidth={328}
            items={browserItems}
            selectedId={st.selectedKey}
            emptyText={lt("empty.title")}
            onSelect={st.setSelectedKey}
            detailHeader={
              <CassetteDetailHeader
                detail={st.detail}
                baseUrl={baseUrl}
                onCopy={onCopy}
                onRequestDelete={setPendingDeleteKey}
              />
            }
            detailBody={
              <CassetteDetailBody
                detail={st.detail}
                loading={st.detailLoading}
                onCopy={onCopy}
              />
            }
          />
        )}
      </WorkbenchShell>

      <SendTestLlmDrawer
        open={sendOpen}
        baseUrl={baseUrl}
        onSend={st.handleSendTest}
        onClose={() => setSendOpen(false)}
      />

      <DangerConfirmModal
        open={confirmClearOpen}
        title={lt("clear.title")}
        desc={lt("clear.desc")}
        confirmLabel={lt("clear.confirm")}
        onConfirm={st.handleClearAll}
        onClose={() => setConfirmClearOpen(false)}
      />

      <DangerConfirmModal
        open={pendingDeleteKey !== null}
        title={lt("delete.title")}
        desc={lt("delete.desc")}
        confirmLabel={lt("btn.delete")}
        onConfirm={async () => {
          if (pendingDeleteKey) await st.handleDelete(pendingDeleteKey);
        }}
        onClose={() => setPendingDeleteKey(null)}
      />
    </>
  );
}
