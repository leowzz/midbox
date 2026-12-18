import { useMemo } from "react";
import { Activity, Clock, GitBranch, Layers, Sparkles } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, SegmentedTabs, StatusPill } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useScopedT } from "@/i18n";
import { otlpMessages } from "@/i18n/workbenches/otlp";
import type { OtlpSummary, SnippetLang } from "./types";
import { formatRetentionLabel } from "./utils";

interface QuickStartTabProps {
  host: string;
  port: number;
  grpcPort?: number;
  endpoint: string;
  summary: OtlpSummary | null;
  snippetLang: SnippetLang;
  onSnippetLangChange: (lang: SnippetLang) => void;
  onBrowseMidboxMetrics: () => void;
  onBrowseMidboxTraces: () => void;
  onSeedDemo: () => void;
  onCopy: (text: string) => void;
}

export function QuickStartTab({
  host,
  port,
  grpcPort,
  endpoint,
  summary,
  snippetLang,
  onSnippetLangChange,
  onBrowseMidboxMetrics,
  onBrowseMidboxTraces,
  onSeedDemo,
  onCopy,
}: QuickStartTabProps) {
  const wt = useScopedT(otlpMessages);

  const grpcEndpoint = useMemo(() => {
    if (summary?.grpc_addr) return summary.grpc_addr;
    if (summary?.grpc_port === 0) return "";
    const resolved = summary?.grpc_port ?? grpcPort;
    return resolved && resolved > 0 ? `${host}:${resolved}` : "";
  }, [grpcPort, host, summary]);

  const snippets = useMemo<Record<SnippetLang, string>>(() => {
    const nowNs = `${Date.now()}000000`;
    const endNs = `${Date.now() + 25}000000`;
    return {
      curl: `curl -X POST ${endpoint}/v1/traces \\
  -H "Content-Type: application/json" \\
  -d '{
    "resourceSpans": [{
      "resource": {
        "attributes": [{"key": "service.name", "value": {"stringValue": "demo-app"}}]
      },
      "scopeSpans": [{
        "spans": [{
          "traceId": "4bf92f3577b34da6a3ce929d0e0e4736",
          "spanId": "00f067aa0ba902b7",
          "name": "GET /api/hello",
          "kind": 2,
          "startTimeUnixNano": "${nowNs}",
          "endTimeUnixNano": "${endNs}",
          "status": {"code": 1}
        }]
      }]
    }]
  }'`,
      go: `package main

import (
\t"context"
\t"go.opentelemetry.io/otel"
\t"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
\t"go.opentelemetry.io/otel/sdk/resource"
\tsdktrace "go.opentelemetry.io/otel/sdk/trace"
\tsemconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

func initTracer(ctx context.Context) (*sdktrace.TracerProvider, error) {
\texp, err := otlptracehttp.New(ctx,
\t\totlptracehttp.WithEndpoint("${host}:${port}"),
\t\totlptracehttp.WithInsecure(),
\t)
\tif err != nil {
\t\treturn nil, err
\t}
\ttp := sdktrace.NewTracerProvider(
\t\tsdktrace.WithBatcher(exp),
\t\tsdktrace.WithResource(resource.NewWithAttributes(
\t\t\tsemconv.SchemaURL,
\t\t\tsemconv.ServiceName("my-go-service"),
\t\t)),
\t)
\totel.SetTracerProvider(tp)
\treturn tp, nil
}`,
      python: `from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

provider = TracerProvider(resource=Resource.create({"service.name": "my-python-api"}))
exporter = OTLPSpanExporter(endpoint="${endpoint}/v1/traces")
provider.add_span_processor(BatchSpanProcessor(exporter))
trace.set_tracer_provider(provider)

tracer = trace.get_tracer("app")
with tracer.start_as_current_span("process-order") as span:
    span.set_attribute("order.id", "ord_1001")`,
      node: `import { NodeSDK } from "@opentelemetry/sdk-node";
import { OTLPTraceExporter } from "@opentelemetry/exporter-trace-otlp-http";
import { OTLPMetricExporter } from "@opentelemetry/exporter-metrics-otlp-http";
import { PeriodicExportingMetricReader } from "@opentelemetry/sdk-metrics";

const sdk = new NodeSDK({
  serviceName: "my-node-service",
  traceExporter: new OTLPTraceExporter({ url: "${endpoint}/v1/traces" }),
  metricReader: new PeriodicExportingMetricReader({
    exporter: new OTLPMetricExporter({ url: "${endpoint}/v1/metrics" }),
  }),
});

sdk.start();`,
    };
  }, [endpoint, host, port]);

  return (
    <div className="flex-1 overflow-y-auto min-h-0 flex flex-col gap-3.5 pr-0.5">
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-3.5">
        {/* Self-Monitoring Card */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
          <div className="flex items-start justify-between gap-3">
            <div className="flex items-center gap-2">
              <Layers className="w-4 h-4 text-ink" />
              <h2 className="m-0 text-[14px] font-semibold text-ink">
                {wt("quickstart.selfMonTitle")}
              </h2>
            </div>
            <StatusPill
              state={summary?.self_monitor ? "running" : "stopped"}
              label={
                summary?.self_monitor
                  ? wt("quickstart.statusActive")
                  : wt("quickstart.statusDisabled")
              }
            />
          </div>
          <p className="m-0 text-[12.5px] text-muted leading-relaxed">
            {wt("quickstart.selfMonDescPrefix")}
            <code className="font-mono text-ink bg-code px-1 py-0.5 rounded-[4px]">
              service.name=midbox
            </code>
            {wt("quickstart.selfMonDescSuffix")}
          </p>
          <div className="flex items-center gap-3 text-[12px] font-mono tnum text-muted flex-wrap">
            <span className="inline-flex items-center gap-1">
              <Clock className="w-3.5 h-3.5" />
              {wt("quickstart.scrapeInterval", { sec: summary?.scrape_interval_sec ?? 20 })}
            </span>
            <span>·</span>
            <span>
              {wt("quickstart.retention", {
                retention: formatRetentionLabel(
                  summary?.retention_hours,
                  wt("retention.unlimited"),
                ),
              })}
            </span>
            <span>·</span>
            <span>
              {wt("quickstart.wal", {
                value: summary?.persist
                  ? formatBytes(summary.storage_bytes)
                  : wt("quickstart.inMemory"),
              })}
            </span>
          </div>
          <div className="flex items-center gap-2 flex-wrap pt-1">
            <Button size="sm" variant="default" onClick={onBrowseMidboxMetrics}>
              <Activity className="w-3.5 h-3.5" />
              <span>{wt("quickstart.browseMetrics")}</span>
            </Button>
            <Button size="sm" variant="default" onClick={onBrowseMidboxTraces}>
              <GitBranch className="w-3.5 h-3.5" />
              <span>{wt("quickstart.browseTraces")}</span>
            </Button>
          </div>
        </div>

        {/* Endpoints & Demo Card */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2">
            <h2 className="m-0 text-[14px] font-semibold text-ink">
              {wt("quickstart.endpointsTitle")}
            </h2>
            <Button size="sm" variant="primary" onClick={onSeedDemo}>
              <Sparkles className="w-3.5 h-3.5" />
              <span>{wt("quickstart.seedDemoTelemetry")}</span>
            </Button>
          </div>
          <p className="m-0 text-[12.5px] text-muted leading-relaxed">
            {wt("quickstart.endpointsDescPart1")}
            <code className="font-mono text-ink">application/x-protobuf</code>
            {wt("quickstart.endpointsDescPart2")}
            <code className="font-mono text-ink">application/json</code>
            {wt("quickstart.endpointsDescPart3")}
            <code className="font-mono text-ink">Content-Encoding: gzip</code>
            {wt("quickstart.endpointsDescPart4")}
          </p>
          <KeyValueTable
            keyHeader={wt("quickstart.colSignal")}
            valueHeader={wt("quickstart.colEndpoint")}
            rows={[
              { key: wt("tab.traces"), value: `${endpoint}/v1/traces` },
              { key: wt("tab.metrics"), value: `${endpoint}/v1/metrics` },
              { key: wt("tab.logs"), value: `${endpoint}/v1/logs` },
              ...(grpcEndpoint ? [{ key: "OTLP/gRPC", value: grpcEndpoint }] : []),
              { key: "Prometheus Remote Write", value: `${endpoint}/api/v1/write` },
              { key: "Loki Push", value: `${endpoint}/loki/api/v1/push` },
              { key: wt("quickstart.signalHealth"), value: `${endpoint}/health` },
            ]}
          />
        </div>
      </div>

      {/* SDK Snippets */}
      <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
        <div className="flex items-center justify-between gap-3 flex-wrap">
          <h2 className="m-0 text-[14px] font-semibold text-ink">
            {wt("quickstart.sdkTitle")}
          </h2>
          <SegmentedTabs
            items={[
              { id: "curl", label: "curl" },
              { id: "go", label: "Go" },
              { id: "python", label: "Python" },
              { id: "node", label: "Node.js" },
            ]}
            value={snippetLang}
            onChange={(v) => onSnippetLangChange(v as SnippetLang)}
          />
        </div>
        <JsonCodeBlock
          label={
            snippetLang === "curl"
              ? "SHELL (OTLP/HTTP JSON)"
              : `${snippetLang.toUpperCase()} (OTLP/HTTP)`
          }
          value={snippets[snippetLang]}
          onCopy={onCopy}
        />
      </div>
    </div>
  );
}
