import { useMemo, useState } from "react";
import { Sparkles } from "lucide-react";
import { formatBytes } from "@/api/client";
import type { ServiceSnapshot } from "@/api/types";
import { Button } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable, type CodeLanguage } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { nacosMessages } from "@/i18n/workbenches/nacos";
import type { NacosOverview } from "./types";

interface NacosQuickStartTabProps {
  service: ServiceSnapshot;
  overview: NacosOverview | null;
  running: boolean;
  host: string;
  port: number;
  grpcPort: number;
  onSeedDemo: () => void;
  onCopy: (text: string) => void;
}

type SnippetTab = "v3" | "curl" | "go" | "spring" | "python" | "cli";

const SNIPPET_META: Record<SnippetTab, { label: string; lang: CodeLanguage }> = {
  v3: { label: "SHELL · HTTP v3 (Nacos 3.x)", lang: "shell" },
  curl: { label: "SHELL · HTTP v1 (Nacos 1.x/2.x)", lang: "shell" },
  go: { label: "GO · nacos-sdk-go/v2", lang: "go" },
  spring: { label: "YAML · Spring Cloud Alibaba", lang: "yaml" },
  python: { label: "PYTHON · nacos-sdk-python", lang: "python" },
  cli: { label: "CLI · MidBox Env & World Snapshots", lang: "shell" },
};

export function NacosQuickStartTab({
  service,
  overview,
  running,
  host,
  port,
  grpcPort,
  onSeedDemo,
  onCopy,
}: NacosQuickStartTabProps) {
  const { t } = useI18n();
  const nt = useScopedT(nacosMessages);
  const [tab, setTab] = useState<SnippetTab>("v3");

  const connectHost = host === "0.0.0.0" ? "127.0.0.1" : host;
  const serverAddr = `${connectHost}:${port}`;
  const baseUrl = `http://${serverAddr}`;
  const effectiveGrpc = grpcPort > 0 ? grpcPort : port + 1000;

  const snippets = useMemo(
    () => ({
      v3: `# Nacos 3.x Admin API: publish a hosted config file
curl -X POST "${baseUrl}/nacos/v3/admin/cs/config" \\
  --data-urlencode "dataId=application.yaml" \\
  --data-urlencode "groupName=DEFAULT_GROUP" \\
  --data-urlencode "type=yaml" \\
  --data-urlencode $'content=server:\\n  port: 8080\\n'

# Nacos 3.x Client API: fetch config (returns {code:0, data:{content, md5, contentType, lastModified}})
curl "${baseUrl}/nacos/v3/client/cs/config?dataId=application.yaml&groupName=DEFAULT_GROUP"

# Nacos 3.x Client API: register & discover service instances
curl -X POST "${baseUrl}/nacos/v3/client/ns/instance" \\
  -H "Content-Type: application/json" \\
  -d '{"serviceName":"order-service","groupName":"DEFAULT_GROUP","ip":"127.0.0.1","port":9001}'
curl "${baseUrl}/nacos/v3/client/ns/instance/list?serviceName=order-service&groupName=DEFAULT_GROUP"`,

      curl: `# 1. Publish a hosted YAML config file (HTTP v1)
curl -X POST "${baseUrl}/nacos/v1/cs/configs" \\
  --data-urlencode "dataId=application.yaml" \\
  --data-urlencode "group=DEFAULT_GROUP" \\
  --data-urlencode "type=yaml" \\
  --data-urlencode $'content=server:\\n  port: 8080\\n'

# 2. Fetch raw config content (with Content-MD5 & Config-Type headers)
curl -i "${baseUrl}/nacos/v1/cs/configs?dataId=application.yaml&group=DEFAULT_GROUP"

# 3. Register & query a naming service instance
curl -X POST "${baseUrl}/nacos/v1/ns/instance?serviceName=order-service&ip=127.0.0.1&port=9001"
curl "${baseUrl}/nacos/v1/ns/instance/list?serviceName=order-service"`,

      go: `// Official nacos-sdk-go/v2 (uses Nacos 2.x/3.x gRPC on port ${effectiveGrpc})
sc := []constant.ServerConfig{
    *constant.NewServerConfig("${connectHost}", ${port}, constant.WithGrpcPort(${effectiveGrpc})),
}
cc := *constant.NewClientConfig(
    constant.WithNamespaceId(""),
    constant.WithNotLoadCacheAtStart(true),
)
cfgClient, _ := clients.NewConfigClient(vo.NacosClientParam{ClientConfig: &cc, ServerConfigs: sc})
content, _ := cfgClient.GetConfig(vo.ConfigParam{DataId: "application.yaml", Group: "DEFAULT_GROUP"})
_ = cfgClient.ListenConfig(vo.ConfigParam{
    DataId: "application.yaml",
    Group:  "DEFAULT_GROUP",
    OnChange: func(ns, group, dataId, data string) { fmt.Println("Updated:", data) },
})`,

      spring: `# Spring Cloud Alibaba (bootstrap.yml / application.yml)
spring:
  application:
    name: order-service
  cloud:
    nacos:
      server-addr: ${serverAddr}
      config:
        file-extension: yaml
        group: DEFAULT_GROUP
      discovery:
        group: DEFAULT_GROUP
  config:
    import:
      - optional:nacos:application.yaml`,

      python: `import nacos

client = nacos.NacosClient("${serverAddr}", namespace="")
client.publish_config("application.yaml", "DEFAULT_GROUP", "debug: true\\n", config_type="yaml")
print(client.get_config("application.yaml", "DEFAULT_GROUP"))
client.add_naming_instance("order-service", "127.0.0.1", 9001)`,

      cli: `# Export Nacos environment variables
eval "$(midbox env --services nacos --format export)"

# Create a global world snapshot (includes hosted Nacos config files + history)
midbox snapshot create baseline --desc "with nacos configs"

# Diff live Nacos config changes against baseline & rollback atomically
midbox diff baseline
midbox apply baseline`,
    }),
    [baseUrl, connectHost, port, effectiveGrpc, serverAddr],
  );

  const infoRows = [
    { key: "HTTP Open API (v1 / v2 / v3)", value: `${baseUrl}/nacos` },
    {
      key: "Nacos 2.x / 3.x gRPC (FuzzyWatch)",
      value: grpcPort > 0 ? `${connectHost}:${grpcPort}` : "disabled",
    },
    { key: "Auth Mode", value: "Zero-auth permissive (accepts any credentials / login token)" },
    { key: "Hosted Configs Dir", value: overview?.configs_dir || `${service.data_dir}/configs` },
    { key: "Storage", value: formatBytes(overview?.storage_bytes ?? service.metrics.storage_bytes) },
  ];

  const activeMeta = SNIPPET_META[tab];

  return (
    <div className="flex-1 overflow-y-auto min-h-0">
      <div className="w-full max-w-[980px] mx-auto flex flex-col gap-4 pb-4">
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{nt("metric.configs")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {(overview?.configs_count ?? 0).toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{nt("metric.services")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {(overview?.services_count ?? 0).toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{nt("metric.instances")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5 text-ok">
              {overview ? `${overview.instances_count} (${overview.healthy_instances})` : "0 (0)"}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{nt("metric.listeners")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {overview ? `${overview.grpc_connections} / ${overview.active_long_polls}` : "0 / 0"}
            </div>
          </div>
        </div>

        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <strong className="text-[13.5px] text-ink">{nt("qs.endpoints")}</strong>
            {running && (
              <Button size="sm" onClick={onSeedDemo}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{t("common.seedDemo")}</span>
              </Button>
            )}
          </div>
          <KeyValueTable rows={infoRows} />
        </div>

        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-2">
          <strong className="text-[13.5px] text-ink">{nt("qs.snapshotTitle")}</strong>
          <p className="m-0 text-[12.5px] text-muted leading-relaxed">{nt("qs.snapshotDesc")}</p>
        </div>

        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
          <div className="flex items-center gap-1.5 flex-wrap">
            {(["v3", "curl", "go", "spring", "python", "cli"] as const).map((k) => (
              <button
                key={k}
                type="button"
                onClick={() => setTab(k)}
                className={`px-2.5 py-1 rounded-[6px] text-[12px] font-mono cursor-pointer transition-colors ${
                  tab === k
                    ? "bg-accent text-accent-fg"
                    : "bg-subtle text-muted hover:text-ink border border-line"
                }`}
              >
                {k === "v3" ? "HTTP v3 (3.x)" : k === "curl" ? "HTTP v1" : k === "spring" ? "Spring Cloud" : k}
              </button>
            ))}
          </div>
          <JsonCodeBlock
            value={snippets[tab]}
            label={activeMeta.label}
            language={activeMeta.lang}
            onCopy={onCopy}
          />
        </div>
      </div>
    </div>
  );
}
