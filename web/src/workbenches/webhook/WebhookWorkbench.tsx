import { useEffect, useMemo, useState } from "react";
import { RefreshCw, Send, Sparkles, Trash2 } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, IconButton } from "@/components/ui";
import { SplitBrowser, WorkbenchShell, type BrowserItem } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { webhookMessages } from "@/i18n/workbenches/webhook";
import type { WorkbenchProps } from "@/workbenches/registry";
import { WebhookDetailBody, WebhookDetailHeader } from "./WebhookDetailPane";
import {
  ClearRequestsModal,
  ReplayWebhookDrawer,
  SendTestWebhookDrawer,
} from "./WebhookDialogs";
import { WebhookQuickStartTab } from "./WebhookQuickStartTab";
import { WebhookRulesTab } from "./WebhookRulesTab";
import { TargetEditorDrawer, WebhookTargetsTab } from "./WebhookTargetsTab";
import { useWebhookState } from "./useWebhookState";
import type { WebhookTab, WebhookTarget } from "./types";
import { formatShortTime, statusBadgeClass } from "./utils";

export default function WebhookWorkbench({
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
  const wt = useScopedT(webhookMessages);
  const resolveTab = (tab?: string): WebhookTab => {
    if (tab === "targets") return "targets";
    if (tab === "rules") return "rules";
    if (tab === "quickstart" || tab === "runtime") return "quickstart";
    return "requests";
  };

  const [activeTab, setActiveTab] = useState<WebhookTab>(() => resolveTab(initialTab));
  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);

  const running = service.state === "running";
  const st = useWebhookState({ project, running, activeTab, onToast, onRefresh });

  const [sendOpen, setSendOpen] = useState(false);
  const [replayOpen, setReplayOpen] = useState(false);
  const [confirmClearOpen, setConfirmClearOpen] = useState(false);
  const [mapTargetOpen, setMapTargetOpen] = useState(false);
  const [mapTargetDraft, setMapTargetDraft] = useState<Partial<WebhookTarget> | null>(null);
  const [mapTargetSamplePath, setMapTargetSamplePath] = useState<string | undefined>(undefined);

  const [dockOpen, setDockOpen] = useState(false);
  const [dockMethod, setDockMethod] = useState("POST");
  const [dockPath, setDockPath] = useState("/hooks/quick");
  const [dockBody, setDockBody] = useState(`{"event":"ping","ok":true}`);
  const [dockSending, setDockSending] = useState(false);

  const handleDockSend = async () => {
    if (!running || dockSending) return;
    setDockSending(true);
    try {
      await st.handleSendTest({
        method: dockMethod,
        path: dockPath.trim() || "/hooks/quick",
        content_type: "application/json",
        headers: {},
        body: dockBody,
      });
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setDockSending(false);
    }
  };

  const handleOpenMapCurrentPath = (reqPath: string) => {
    const segs = reqPath.split("/").filter(Boolean);
    const suggestedPrefix = segs.length >= 2 ? `/${segs[0]}/${segs[1]}` : reqPath || "/";
    setMapTargetSamplePath(reqPath);
    setMapTargetDraft({
      name: segs[segs.length - 1] || "Local Service",
      base_url: "http://127.0.0.1:8080",
      path_prefix: suggestedPrefix,
      strip_prefix: suggestedPrefix,
      rewrite_prefix: "",
      is_default: st.targets.length === 0,
      auto_forward: false,
    });
    setMapTargetOpen(true);
  };

  const browserItems: BrowserItem[] = useMemo(
    () =>
      st.requests.map((r) => ({
        id: r.id,
        label: `${r.method} ${r.path}${r.raw_query ? `?${r.raw_query}` : ""}`,
        sublabel: `${formatShortTime(r.received_at)} · ${formatBytes(r.body_size)} · ${r.duration_ms}ms${r.matched_target_name ? ` → ${r.matched_target_name}` : ""}${r.rule_name ? ` · ${r.rule_name}` : ""}`,
        badge: String(r.status_code),
        badgeClass: statusBadgeClass(r.status_code),
      })),
    [st.requests],
  );

  const host = st.stats?.host || service.host || "127.0.0.1";
  const port = st.stats?.port || service.port || 9789;
  const baseUrl = `http://${host === "0.0.0.0" ? "127.0.0.1" : host}:${port}`;

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          { id: "requests", label: wt("tab.requests"), badge: running ? st.totalCount : undefined },
          { id: "targets", label: wt("tab.targets"), badge: running ? st.targets.length : undefined },
          { id: "rules", label: wt("tab.rules"), badge: running ? st.rules.length : undefined },
          { id: "examples", label: wt("tab.retryExample") },
          { id: "quickstart", label: t("common.quickStart") },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          // The isolated example is available even when the catcher is stopped.
          if (id === "examples") {
            onTabNavigate?.("examples");
            return;
          }
          const next = resolveTab(id);
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "quickstart"}
        contextSlot={
          activeTab === "requests" ? (
            <div className="flex items-center gap-2">
              <select
                value={st.methodFilter}
                onChange={(e) => st.setMethodFilter(e.target.value)}
                className="field-input h-7 !py-0 text-[12px] font-mono w-[124px]"
              >
                <option value="">{wt("filter.allMethods")}</option>
                <option value="POST">POST</option>
                <option value="GET">GET</option>
                <option value="PUT">PUT</option>
                <option value="PATCH">PATCH</option>
                <option value="DELETE">DELETE</option>
              </select>
              <label className="flex items-center gap-1.5 text-[12px] text-muted cursor-pointer select-none">
                <input
                  type="checkbox"
                  checked={st.autoRefresh}
                  onChange={(e) => st.setAutoRefresh(e.target.checked)}
                />
                <span>{wt("btn.autoRefresh")}</span>
              </label>
            </div>
          ) : undefined
        }
        actions={
          activeTab !== "quickstart" ? (
            <>
              <Button size="sm" disabled={!running} onClick={() => void st.handleSeedDemo()} title={wt("btn.seedDemoTitle")}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{t("common.seedDemo")}</span>
              </Button>
              <Button size="sm" variant="primary" disabled={!running} onClick={() => setSendOpen(true)}>
                <Send className="w-3.5 h-3.5" />
                <span>{wt("btn.sendTest")}</span>
              </Button>
            </>
          ) : undefined
        }
        dock={
          running && activeTab === "requests"
            ? {
                title: wt("dock.title"),
                open: dockOpen,
                onToggle: () => setDockOpen((v) => !v),
                defaultHeight: 168,
                children: (
                  <div className="flex flex-col gap-2 p-3 h-full">
                    <div className="flex items-center gap-2">
                      <select
                        value={dockMethod}
                        onChange={(e) => setDockMethod(e.target.value)}
                        className="field-input h-7 !py-0 text-[12px] font-mono w-[96px]"
                      >
                        <option value="POST">POST</option>
                        <option value="PUT">PUT</option>
                        <option value="PATCH">PATCH</option>
                        <option value="GET">GET</option>
                        <option value="DELETE">DELETE</option>
                      </select>
                      <input
                        type="text"
                        value={dockPath}
                        onChange={(e) => setDockPath(e.target.value)}
                        className="field-input h-7 !py-0 text-[12px] font-mono flex-1"
                        placeholder="/hooks/quick"
                      />
                      <Button size="xs" variant="primary" disabled={dockSending} onClick={() => void handleDockSend()}>
                        <Send className="w-3 h-3" />
                        <span>{wt("dock.send")}</span>
                      </Button>
                    </div>
                    <textarea
                      value={dockBody}
                      onChange={(e) => setDockBody(e.target.value)}
                      className="field-input font-mono text-[12px] flex-1 resize-none"
                      placeholder='{"event":"ping"}'
                    />
                  </div>
                ),
              }
            : undefined
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
      >
        {activeTab === "requests" ? (
          <SplitBrowser
            filter={st.filterText}
            filterPlaceholder={wt("filter.placeholder")}
            filterResetValue=""
            liveFilter
            onFilterChange={st.setFilterText}
            onFilterSubmit={(override) => {
              const next = override !== undefined ? override : st.filterText;
              st.setAppliedQuery(next);
              void st.loadRequests(next, st.methodFilter);
            }}
            countLabel={
              st.appliedQuery || st.methodFilter
                ? wt("filter.matchedCount", { matched: st.requests.length, total: st.totalCount })
                : wt("filter.totalCount", { total: st.totalCount })
            }
            toolbarExtra={
              <>
                <IconButton
                  subtle
                  onClick={() => {
                    void st.loadRequests();
                    void st.loadStats();
                  }}
                  title={wt("btn.refresh")}
                  aria-label={wt("btn.refresh")}
                >
                  <RefreshCw className="w-3.5 h-3.5" />
                </IconButton>
                {st.totalCount > 0 && (
                  <IconButton
                    subtle
                    onClick={() => setConfirmClearOpen(true)}
                    title={wt("btn.clearAllTitle")}
                    aria-label={wt("btn.clearAllTitle")}
                  >
                    <Trash2 className="w-3.5 h-3.5 text-err" />
                  </IconButton>
                )}
              </>
            }
            items={browserItems}
            selectedId={st.selectedId}
            emptyText={st.appliedQuery || st.methodFilter ? wt("filter.searchEmpty") : wt("filter.empty")}
            onSelect={(id) => void st.selectRequest(id)}
            defaultLeftWidth={360}
            detailHeader={
              <WebhookDetailHeader
                project={project}
                detail={st.detail}
                targets={st.targets}
                baseUrl={baseUrl}
                replaying={st.replaying}
                onQuickReplay={(opts) => void st.handleQuickReplay(opts)}
                onOpenReplayDrawer={() => setReplayOpen(true)}
                onMapCurrentPath={handleOpenMapCurrentPath}
                onCopyCurl={(cmd) => {
                  onCopy(cmd);
                  onToast(wt("toast.curlCopied"));
                }}
                onDelete={() => void st.handleDeleteRequest()}
              />
            }
            detailBody={
              <WebhookDetailBody
                detail={st.detail}
                loading={st.loadingDetail}
                replaying={st.replaying}
                totalCount={st.totalCount}
                baseUrl={baseUrl}
                detailTab={st.detailTab}
                onDetailTabChange={st.setDetailTab}
                onReplayRecordAgain={(rep) => void st.handleReplayRecordAgain(rep)}
                onVerifySignature={st.handleVerifySignature}
                onSeedDemo={() => void st.handleSeedDemo()}
                onOpenSend={() => setSendOpen(true)}
                onCopy={onCopy}
              />
            }
          />
        ) : activeTab === "targets" ? (
          <WebhookTargetsTab
            targets={st.targets}
            onSaveTarget={st.handleSaveTarget}
            onDeleteTarget={st.handleDeleteTarget}
            onSetDefault={st.handleSetDefaultTarget}
          />
        ) : activeTab === "rules" ? (
          <WebhookRulesTab
            rules={st.rules}
            targets={st.targets}
            onSaveRule={st.handleSaveRule}
            onDeleteRule={st.handleDeleteRule}
            onResetHits={st.handleResetHits}
          />
        ) : (
          <WebhookQuickStartTab
            service={service}
            stats={st.stats}
            running={running}
            baseUrl={baseUrl}
            onOpenSend={() => setSendOpen(true)}
            onSeedDemo={() => void st.handleSeedDemo()}
            onCopy={onCopy}
          />
        )}
      </WorkbenchShell>

      <SendTestWebhookDrawer
        open={sendOpen}
        baseUrl={baseUrl}
        onSend={st.handleSendTest}
        onClose={() => setSendOpen(false)}
      />

      <ReplayWebhookDrawer
        open={replayOpen}
        detail={st.detail}
        targets={st.targets}
        onReplay={st.handleReplay}
        onClose={() => setReplayOpen(false)}
      />

      <TargetEditorDrawer
        open={mapTargetOpen}
        initial={mapTargetDraft}
        samplePath={mapTargetSamplePath}
        onSave={st.handleSaveTarget}
        onClose={() => setMapTargetOpen(false)}
      />

      <ClearRequestsModal
        open={confirmClearOpen}
        totalCount={st.totalCount}
        clearing={st.clearingAll}
        onConfirm={() => void st.handleClearAll(() => setConfirmClearOpen(false))}
        onClose={() => setConfirmClearOpen(false)}
      />
    </>
  );
}
