import { useMemo, useState } from "react";
import { Copy, Eye, EyeOff, Sparkles } from "lucide-react";
import { formatBytes } from "@/api/client";
import type { ServiceSnapshot } from "@/api/types";
import { Button, IconButton } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { s3Messages } from "@/i18n/workbenches/s3";
import type { S3Overview, SnippetKind } from "./types";
import { buildS3Snippets, formatDuration } from "./utils";

interface S3RuntimeTabProps {
  service: ServiceSnapshot;
  running: boolean;
  overview: S3Overview | null;
  bucketCount: number;
  endpoint: string;
  region: string;
  accessKey: string;
  secretKey: string;
  sampleBucket: string;
  onSeedDemo: () => void;
  onCopy: (text: string) => void;
}

export function S3RuntimeTab({
  service,
  running,
  overview,
  bucketCount,
  endpoint,
  region,
  accessKey,
  secretKey,
  sampleBucket,
  onSeedDemo,
  onCopy,
}: S3RuntimeTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(s3Messages);
  const [showSecret, setShowSecret] = useState(false);
  const [snippetKind, setSnippetKind] = useState<SnippetKind>("aws");

  const snippets = useMemo(
    () => buildS3Snippets({ endpoint, region, accessKey, secretKey, sampleBucket }),
    [accessKey, endpoint, region, sampleBucket, secretKey],
  );

  return (
    <div className="flex-1 overflow-y-auto min-h-0">
      <div className="w-full max-w-[980px] mx-auto flex flex-col gap-4 pb-4">
        {/* Live Metrics */}
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.buckets")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {bucketCount.toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.totalObjects")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {service.metrics.item_count.toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.storageUsed")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {formatBytes(service.metrics.storage_bytes)}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{t("common.throughput")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {Math.round(service.metrics.ops_per_sec).toLocaleString()}{" "}
              <span className="text-[11.5px] font-normal text-muted">ops/s</span>
            </div>
          </div>
        </div>

        {/* One-click Demo Seed Card */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
          <div>
            <div className="text-[13.5px] font-semibold text-ink">{wt("demo.title")}</div>
            <div className="text-[12px] text-muted mt-0.5">
              {wt("demo.descPrefix")}
              <code className="font-mono">demo-assets</code>
              {wt("demo.descMid")}
              <code className="font-mono">app-logs</code>
              {wt("demo.descSuffix")}
            </div>
          </div>
          <div className="flex items-center gap-2">
            <Button size="sm" variant="primary" disabled={!running} onClick={onSeedDemo}>
              <Sparkles className="w-3.5 h-3.5" />
              <span>{wt("btn.seedDemoBucket")}</span>
            </Button>
          </div>
        </div>

        {/* Credentials & Runtime Properties */}
        <KeyValueTable
          keyHeader={wt("runtime.connectionHeader")}
          valueHeader={t("common.value")}
          rows={[
            {
              key: wt("runtime.endpointUrl"),
              value: (
                <div className="flex items-center justify-between gap-2">
                  <span>{endpoint}</span>
                  <Button size="xs" variant="subtle" onClick={() => onCopy(endpoint)}>
                    <Copy className="w-3 h-3" />
                    <span>{t("common.copy")}</span>
                  </Button>
                </div>
              ),
            },
            { key: wt("runtime.region"), value: region },
            {
              key: wt("runtime.accessKeyId"),
              value: (
                <div className="flex items-center justify-between gap-2">
                  <span>{accessKey}</span>
                  <Button size="xs" variant="subtle" onClick={() => onCopy(accessKey)}>
                    <Copy className="w-3 h-3" />
                    <span>{t("common.copy")}</span>
                  </Button>
                </div>
              ),
            },
            {
              key: wt("runtime.secretAccessKey"),
              value: (
                <div className="flex items-center justify-between gap-2">
                  <span>{showSecret ? secretKey : "••••••••••••••••"}</span>
                  <div className="flex items-center gap-1">
                    <IconButton
                      subtle
                      onClick={() => setShowSecret((v) => !v)}
                      title={showSecret ? wt("btn.hideSecret") : wt("btn.revealSecret")}
                      aria-label={showSecret ? wt("btn.hideSecret") : wt("btn.revealSecret")}
                    >
                      {showSecret ? (
                        <EyeOff className="w-3.5 h-3.5" />
                      ) : (
                        <Eye className="w-3.5 h-3.5" />
                      )}
                    </IconButton>
                    <Button size="xs" variant="subtle" onClick={() => onCopy(secretKey)}>
                      <Copy className="w-3 h-3" />
                      <span>{t("common.copy")}</span>
                    </Button>
                  </div>
                </div>
              ),
            },
            {
              key: wt("runtime.authentication"),
              value: wt("runtime.authDisabledDesc"),
            },
            {
              key: wt("runtime.activeUploads"),
              value: String(overview?.active_uploads ?? 0),
            },
            { key: wt("runtime.engine"), value: service.meta.engine },
            { key: wt("runtime.dataDir"), value: service.data_dir || "-" },
            { key: wt("runtime.uptime"), value: formatDuration(service.metrics.uptime_seconds || 0) },
          ]}
        />

        {/* SDK & CLI Snippets */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <div className="text-[13.5px] font-semibold text-ink">
              {wt("quickstart.title")}
            </div>
            <div
              role="tablist"
              className="inline-flex items-center gap-1 p-0.5 rounded-[7px] bg-sidebar border border-line"
            >
              {(["aws", "mc", "go", "python"] as SnippetKind[]).map((kind) => (
                <button
                  key={kind}
                  type="button"
                  role="tab"
                  aria-selected={snippetKind === kind}
                  onClick={() => setSnippetKind(kind)}
                  className={`px-2.5 h-6 rounded-[5px] text-[11.5px] cursor-pointer border-0 transition-colors ${
                    snippetKind === kind
                      ? "bg-surface text-ink font-semibold shadow-xs"
                      : "bg-transparent text-muted hover:text-ink"
                  }`}
                >
                  {snippets[kind].label}
                </button>
              ))}
            </div>
          </div>
          <JsonCodeBlock
            label={snippets[snippetKind].label}
            value={snippets[snippetKind].code}
            onCopy={onCopy}
          />
        </div>
      </div>
    </div>
  );
}
