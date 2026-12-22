import { useEffect, useMemo, useState } from "react";
import { KeyRound, Plus, RefreshCw, Sparkles, Trash2, UserX } from "lucide-react";
import { Button, IconButton } from "@/components/ui";
import { SplitBrowser, WorkbenchShell, type BrowserItem } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { livekitMessages } from "@/i18n/workbenches/livekit";
import type { WorkbenchProps } from "@/workbenches/registry";
import { CreateRoomDrawer, DangerConfirmModal, MintTokenDrawer } from "./LiveKitDialogs";
import { LiveKitQuickStartTab } from "./LiveKitQuickStartTab";
import { useLiveKitState } from "./useLiveKitState";
import type { LiveKitTab } from "./types";

export default function LiveKitWorkbench({
  project,
  service,
  initialTab,
  onTabNavigate,
  onCopy,
  onToast,
  onRefresh,
  onConfigure,
  onServiceAction,
  onStartupControl,
}: WorkbenchProps) {
  const { t } = useI18n();
  const lt = useScopedT(livekitMessages);
  const resolveTab = (tab?: string): LiveKitTab =>
    tab === "quickstart" || tab === "runtime" ? "quickstart" : "rooms";

  const [activeTab, setActiveTab] = useState<LiveKitTab>(() => resolveTab(initialTab));
  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);

  const running = service.state === "running";
  const st = useLiveKitState({ project, running, activeTab, onToast, onRefresh });

  const [createOpen, setCreateOpen] = useState(false);
  const [mintOpen, setMintOpen] = useState(false);
  const [pendingDeleteRoom, setPendingDeleteRoom] = useState<string | null>(null);

  const host = st.overview?.host || service.host || "127.0.0.1";
  const connectHost = host === "0.0.0.0" || host === "::" ? "127.0.0.1" : host;
  const port = st.overview?.port || service.port || 7880;
  const wsUrl = st.overview?.ws_url || `ws://${connectHost}:${port}`;
  const httpUrl = st.overview?.http_url || `http://${connectHost}:${port}`;

  const filteredRooms = useMemo(() => {
    const q = st.search.trim().toLowerCase();
    if (!q) return st.rooms;
    return st.rooms.filter(
      (r) => r.name.toLowerCase().includes(q) || r.sid.toLowerCase().includes(q),
    );
  }, [st.rooms, st.search]);

  const browserItems: BrowserItem[] = useMemo(
    () =>
      filteredRooms.map((r) => ({
        id: r.name,
        label: r.name,
        sublabel: `${r.sid || "-"} · ${r.num_participants} participants`,
        badge: `${r.num_participants}`,
        badgeClass: r.num_participants > 0 ? "bg-ok-soft text-ok" : "bg-subtle text-muted",
      })),
    [filteredRooms],
  );

  const currentRoom = useMemo(
    () => st.rooms.find((r) => r.name === st.selectedRoom) || null,
    [st.rooms, st.selectedRoom],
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
          { id: "rooms", label: lt("tab.rooms"), badge: running ? st.rooms.length : undefined },
          { id: "quickstart", label: lt("tab.quickstart") },
        ]}
        activeTab={activeTab}
        onTabChange={handleTabChange}
        headerMeta={
          running && st.overview ? (
            <div className="flex items-center gap-2 text-[11.5px] font-mono text-muted">
              <span className="px-1.5 py-0.5 rounded bg-subtle border border-line text-ink">
                v{st.overview.version || "1"}
              </span>
              {st.overview.rtc_tcp_port > 0 && <span>TCP:{st.overview.rtc_tcp_port}</span>}
              <span>rooms:{st.rooms.length}</span>
            </div>
          ) : undefined
        }
        actions={
          running && activeTab === "rooms" ? (
            <div className="flex items-center gap-1.5">
              <IconButton title={t("common.refresh")} onClick={() => void st.loadList(false)}>
                <RefreshCw className={`w-3.5 h-3.5 ${st.loading ? "animate-spin" : ""}`} />
              </IconButton>
              <Button size="sm" onClick={() => setMintOpen(true)}>
                <KeyRound className="w-3.5 h-3.5" />
                <span>{lt("btn.mintToken")}</span>
              </Button>
              <Button size="sm" variant="primary" onClick={() => setCreateOpen(true)}>
                <Plus className="w-3.5 h-3.5" />
                <span>{lt("btn.createRoom")}</span>
              </Button>
              <Button size="sm" onClick={() => void st.handleSeedDemo()}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{t("common.seedDemo")}</span>
              </Button>
            </div>
          ) : undefined
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
        onStartupControl={onStartupControl}
      >
        {activeTab === "quickstart" ? (
          <LiveKitQuickStartTab
            service={service}
            overview={st.overview}
            runtimeStatus={st.runtimeStatus}
            running={running}
            wsUrl={wsUrl}
            httpUrl={httpUrl}
            onOpenMint={() => setMintOpen(true)}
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
            countLabel={`${filteredRooms.length}`}
            defaultLeftWidth={300}
            items={browserItems}
            selectedId={st.selectedRoom}
            emptyText={lt("empty.title")}
            onSelect={st.setSelectedRoom}
            detailHeader={
              currentRoom ? (
                <div className="flex items-center justify-between gap-2 px-4 py-2.5 border-b border-line bg-surface">
                  <div className="min-w-0">
                    <div className="font-mono font-semibold text-[13.5px] text-ink truncate">
                      {currentRoom.name}
                    </div>
                    <div className="text-[11.5px] font-mono text-muted truncate">
                      {currentRoom.sid}
                    </div>
                  </div>
                  <div className="flex items-center gap-1.5 shrink-0">
                    <Button size="xs" onClick={() => setMintOpen(true)}>
                      <KeyRound className="w-3 h-3" />
                      <span>{lt("btn.mintToken")}</span>
                    </Button>
                    <Button
                      size="xs"
                      variant="danger"
                      onClick={() => setPendingDeleteRoom(currentRoom.name)}
                    >
                      <Trash2 className="w-3 h-3" />
                      <span>{lt("btn.deleteRoom")}</span>
                    </Button>
                  </div>
                </div>
              ) : null
            }
            detailBody={
              !currentRoom ? (
                <div className="flex-1 flex items-center justify-center text-[13px] text-muted p-6">
                  {lt("detail.selectPrompt")}
                </div>
              ) : (
                <div className="flex-1 overflow-y-auto p-4 flex flex-col gap-4">
                  <div className="grid grid-cols-3 gap-2.5 text-[12px]">
                    <div className="bg-subtle border border-line rounded-[8px] px-3 py-2">
                      <div className="text-muted text-[11px]">{lt("detail.maxParticipants")}</div>
                      <div className="font-mono font-medium mt-0.5">
                        {currentRoom.max_participants > 0
                          ? currentRoom.max_participants
                          : lt("detail.unlimited")}
                      </div>
                    </div>
                    <div className="bg-subtle border border-line rounded-[8px] px-3 py-2">
                      <div className="text-muted text-[11px]">{lt("detail.emptyTimeout")}</div>
                      <div className="font-mono font-medium mt-0.5">
                        {currentRoom.empty_timeout}s
                      </div>
                    </div>
                    <div className="bg-subtle border border-line rounded-[8px] px-3 py-2">
                      <div className="text-muted text-[11px]">{lt("detail.participants")}</div>
                      <div className="font-mono font-medium mt-0.5">
                        {currentRoom.num_participants}
                      </div>
                    </div>
                  </div>

                  {currentRoom.metadata && (
                    <div className="flex flex-col gap-1">
                      <div className="text-[11.5px] font-medium text-muted">
                        {lt("detail.metadata")}
                      </div>
                      <pre className="text-[12px] font-mono bg-code border border-line rounded-[7px] p-2.5 overflow-x-auto">
                        {currentRoom.metadata}
                      </pre>
                    </div>
                  )}

                  <div className="flex flex-col gap-2">
                    <div className="text-[12px] font-semibold text-ink">
                      {lt("detail.participants")} ({st.participants.length})
                    </div>
                    {st.detailLoading ? (
                      <div className="text-[12.5px] text-muted">Loading...</div>
                    ) : st.participants.length === 0 ? (
                      <div className="text-[12.5px] text-muted bg-subtle border border-line rounded-[8px] p-3">
                        {lt("detail.noParticipants")}
                      </div>
                    ) : (
                      <div className="flex flex-col divide-y divide-line border border-line rounded-[8px] overflow-hidden bg-surface">
                        {st.participants.map((p) => (
                          <div
                            key={p.sid || p.identity}
                            className="flex items-center justify-between gap-2 px-3 py-2 text-[12.5px]"
                          >
                            <div className="min-w-0">
                              <div className="font-mono font-medium text-ink truncate">
                                {p.identity}
                                {p.name && p.name !== p.identity ? ` (${p.name})` : ""}
                              </div>
                              <div className="text-[11px] font-mono text-muted truncate">
                                {p.sid}
                              </div>
                            </div>
                            <Button
                              size="xs"
                              variant="danger"
                              onClick={() =>
                                void st.handleRemoveParticipant(currentRoom.name, p.identity)
                              }
                            >
                              <UserX className="w-3 h-3" />
                              <span>{lt("btn.removeParticipant")}</span>
                            </Button>
                          </div>
                        ))}
                      </div>
                    )}
                  </div>
                </div>
              )
            }
          />
        )}
      </WorkbenchShell>

      <CreateRoomDrawer
        open={createOpen}
        onCreate={st.handleCreateRoom}
        onClose={() => setCreateOpen(false)}
      />

      <MintTokenDrawer
        open={mintOpen}
        defaultRoom={st.selectedRoom || "voice-lobby"}
        onMint={st.handleMintToken}
        onCopy={onCopy}
        onClose={() => setMintOpen(false)}
      />

      <DangerConfirmModal
        open={pendingDeleteRoom !== null}
        title={lt("delete.title")}
        desc={lt("delete.desc", { name: pendingDeleteRoom || "" })}
        confirmLabel={lt("btn.deleteRoom")}
        onConfirm={async () => {
          if (pendingDeleteRoom) await st.handleDeleteRoom(pendingDeleteRoom);
        }}
        onClose={() => setPendingDeleteRoom(null)}
      />
    </>
  );
}
