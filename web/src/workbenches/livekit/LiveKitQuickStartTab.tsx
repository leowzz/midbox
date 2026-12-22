import { useMemo, useState } from "react";
import { Copy, KeyRound, Sparkles } from "lucide-react";
import type { ServiceSnapshot } from "@/api/types";
import { Button } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { livekitMessages } from "@/i18n/workbenches/livekit";
import type { LiveKitOverview, LiveKitRuntimeStatus } from "./types";

interface LiveKitQuickStartTabProps {
  service: ServiceSnapshot;
  overview: LiveKitOverview | null;
  runtimeStatus: LiveKitRuntimeStatus | null;
  running: boolean;
  wsUrl: string;
  httpUrl: string;
  onOpenMint: () => void;
  onSeedDemo: () => void;
  onCopy: (text: string) => void;
}

type SnippetTab = "python" | "typescript" | "yaml" | "cli";

export function LiveKitQuickStartTab({
  service,
  overview,
  runtimeStatus,
  running,
  wsUrl,
  httpUrl,
  onOpenMint,
  onSeedDemo,
  onCopy,
}: LiveKitQuickStartTabProps) {
  const { t } = useI18n();
  const lt = useScopedT(livekitMessages);
  const [tab, setTab] = useState<SnippetTab>("python");

  const apiKey = overview?.api_key || String(service.options?.api_key || "devkey");
  const apiSecret = overview?.api_secret || String(service.options?.api_secret || "secret");
  const tcpPort = overview?.rtc_tcp_port ?? Number(service.options?.rtc_tcp_port ?? 7881);
  const udpPort = overview?.rtc_udp_port ?? Number(service.options?.rtc_udp_port ?? 7882);

  const snippets = useMemo(
    () => ({
      python: `from livekit import api

async with api.LiveKitAPI(
    url="${httpUrl}",
    api_key="${apiKey}",
    api_secret="${apiSecret}",
) as lk:
    rooms = await lk.room.list_rooms(api.ListRoomsRequest())
    print([r.name for r in rooms.rooms])

token = (
    api.AccessToken("${apiKey}", "${apiSecret}")
    .with_identity("dev-user")
    .with_grants(api.VideoGrants(room_join=True, room="voice-lobby"))
    .to_jwt()
)`,
      typescript: `import { Room } from "livekit-client";

const room = new Room();
await room.connect("${wsUrl}", "<jwt-from-mint-token>", {
  rtcConfig: { iceTransportPolicy: "all" },
});`,
      yaml: `livekit:
  enabled: true
  server_url:
    http: "${httpUrl}"
    websocket: "${wsUrl}"
    webrtc: "${wsUrl}"
  api_key: "${apiKey}"
  api_secret: "${apiSecret}"`,
      cli: `# Pre-install or inspect managed LiveKit binary
midbox runtime install livekit
midbox start livekit
midbox inspect livekit token.mint --param room=voice-lobby --param identity=dev-user
eval "$(midbox env --services livekit --format export)"`,
    }),
    [httpUrl, wsUrl, apiKey, apiSecret],
  );

  const resolved = runtimeStatus?.resolved;
  const runtimeLabel = resolved
    ? `${resolved.version} (${resolved.source}) · ${resolved.bin_dir}`
    : lt("runtime.notInstalled");

  return (
    <div className="flex-1 overflow-y-auto min-h-0">
      <div className="w-full max-w-[980px] mx-auto flex flex-col gap-4 pb-4">
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{lt("metric.rooms")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {(overview?.rooms ?? service.metrics.item_count).toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{lt("metric.participants")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5 text-ok">
              {(overview?.participants ?? service.metrics.connections).toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{lt("metric.rtcPorts")}</div>
            <div className="text-[15px] font-semibold font-mono mt-1">
              TCP {tcpPort || "off"} · UDP {udpPort || "off"}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{lt("metric.runtime")}</div>
            <div className="text-[15px] font-semibold font-mono mt-1">
              {resolved?.source || overview?.runtime_source || "pending"}
            </div>
          </div>
        </div>

        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
          <div>
            <div className="text-[13.5px] font-semibold text-ink">{lt("demo.title")}</div>
            <div className="text-[12px] text-muted mt-0.5">{lt("demo.desc")}</div>
          </div>
          <div className="flex items-center gap-2">
            <Button size="sm" disabled={!running} onClick={onOpenMint}>
              <KeyRound className="w-3.5 h-3.5" />
              <span>{lt("btn.mintToken")}</span>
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
              key: lt("runtime.wsUrl"),
              value: (
                <div className="flex items-center justify-between gap-2">
                  <span className="font-mono">{wsUrl}</span>
                  <Button size="xs" variant="subtle" onClick={() => onCopy(wsUrl)}>
                    <Copy className="w-3 h-3" />
                    <span>{t("common.copy")}</span>
                  </Button>
                </div>
              ),
            },
            {
              key: lt("runtime.httpUrl"),
              value: (
                <div className="flex items-center justify-between gap-2">
                  <span className="font-mono">{httpUrl}</span>
                  <Button size="xs" variant="subtle" onClick={() => onCopy(httpUrl)}>
                    <Copy className="w-3 h-3" />
                    <span>{t("common.copy")}</span>
                  </Button>
                </div>
              ),
            },
            {
              key: lt("runtime.apiKey"),
              value: (
                <div className="flex items-center justify-between gap-2">
                  <span className="font-mono">{apiKey}</span>
                  <Button size="xs" variant="subtle" onClick={() => onCopy(apiKey)}>
                    <Copy className="w-3 h-3" />
                    <span>{t("common.copy")}</span>
                  </Button>
                </div>
              ),
            },
            {
              key: lt("runtime.apiSecret"),
              value: (
                <div className="flex items-center justify-between gap-2">
                  <span className="font-mono">{apiSecret}</span>
                  <Button size="xs" variant="subtle" onClick={() => onCopy(apiSecret)}>
                    <Copy className="w-3 h-3" />
                    <span>{t("common.copy")}</span>
                  </Button>
                </div>
              ),
            },
            { key: lt("runtime.rtcTcp"), value: tcpPort ? String(tcpPort) : "disabled" },
            { key: lt("runtime.rtcUdp"), value: udpPort ? String(udpPort) : "disabled" },
            { key: lt("runtime.source"), value: runtimeLabel },
            { key: lt("runtime.cacheDir"), value: runtimeStatus?.cache_dir || "-" },
          ]}
        />

        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <div className="text-[13px] font-semibold text-ink">{lt("snippets.title")}</div>
            <div className="flex items-center gap-1">
              {(["python", "typescript", "yaml", "cli"] as const).map((k) => (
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
          <JsonCodeBlock value={snippets[tab]} label={tab.toUpperCase()} onCopy={onCopy} />
        </div>
      </div>
    </div>
  );
}
