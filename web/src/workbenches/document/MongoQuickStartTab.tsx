import { useMemo } from "react";
import { Code2, Copy, Layers, Sparkles } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, SegmentedTabs } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mongoMessages } from "@/i18n/workbenches/mongo";
import type { WorkbenchProps } from "@/workbenches/registry";
import type { SnippetLang } from "./types";
import { formatDuration } from "./utils";

export interface MongoQuickStartTabProps {
  service: WorkbenchProps["service"];
  activeDb: string;
  collectionsCount: number;
  running: boolean;
  seeding: boolean;
  snippetLang: SnippetLang;
  onSnippetLangChange: (lang: SnippetLang) => void;
  onSeedDemo: () => void;
  onCompactSnapshot: () => void;
  onCopy: (text: string) => void;
}

export function MongoQuickStartTab({
  service,
  activeDb,
  collectionsCount,
  running,
  seeding,
  snippetLang,
  onSnippetLangChange,
  onSeedDemo,
  onCompactSnapshot,
  onCopy,
}: MongoQuickStartTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(mongoMessages);

  const uri = `mongodb://${service.host}:${service.port}/${activeDb}`;

  const codeSnippets: Record<SnippetLang, { label: string; code: string }> = useMemo(
    () => ({
      mongosh: {
        label: "mongosh",
        code: `mongosh "${uri}"\n\n# Inspect collections & run a quick find\nshow collections\ndb.users.find({ plan: "pro" }).sort({ age: -1 })`,
      },
      go: {
        label: "Go (mongo-go-driver)",
        code: `client, err := mongo.Connect(ctx, options.Client().ApplyURI("${uri}"))\nif err != nil {\n\tlog.Fatal(err)\n}\ndefer client.Disconnect(ctx)\n\ncoll := client.Database("${activeDb}").Collection("users")\ncur, err := coll.Find(ctx, bson.M{"plan": "pro"})`,
      },
      python: {
        label: "Python (pymongo)",
        code: `from pymongo import MongoClient\n\nclient = MongoClient("${uri}")\ndb = client["${activeDb}"]\nfor doc in db.users.find({"plan": "pro"}):\n    print(doc)`,
      },
      node: {
        label: "Node.js (mongodb)",
        code: `import { MongoClient } from "mongodb";\n\nconst client = new MongoClient("${uri}");\nawait client.connect();\nconst users = await client.db("${activeDb}").collection("users").find({ plan: "pro" }).toArray();\nconsole.log(users);`,
      },
    }),
    [activeDb, uri],
  );

  const runtimeRows = useMemo(() => {
    const rows: Array<{ key: string; value: string }> = [
      { key: "uri", value: uri },
      { key: "protocol", value: service.meta.protocol },
      { key: "engine", value: service.meta.engine },
      { key: "endpoint", value: `${service.host}:${service.port}` },
      { key: "data_dir", value: service.data_dir || "-" },
      { key: "uptime", value: formatDuration(service.metrics.uptime_seconds || 0) },
      { key: "error_count", value: String(service.metrics.error_count ?? 0) },
    ];
    for (const [k, v] of Object.entries(service.options ?? {})) {
      rows.push({ key: `option.${k}`, value: String(v) });
    }
    for (const [k, v] of Object.entries(service.metrics.extra ?? {})) {
      rows.push({
        key: `metric.${k}`,
        value: typeof v === "object" ? JSON.stringify(v) : String(v),
      });
    }
    return rows;
  }, [service, uri]);

  return (
    <div className="flex-1 overflow-y-auto min-h-0">
      <div className="w-full max-w-[960px] mx-auto flex flex-col gap-4 pb-4">
        {/* Live Metrics */}
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.documents")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {service.metrics.item_count.toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.collections")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {Number(service.metrics.extra?.collections ?? collectionsCount).toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{t("common.throughput")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {Math.round(service.metrics.ops_per_sec).toLocaleString()}{" "}
              <span className="text-[11.5px] font-normal text-muted">ops/s</span>
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("metric.walSnapshot")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {formatBytes(service.metrics.storage_bytes)}
            </div>
          </div>
        </div>

        {/* Demo Seed & Snapshot Compaction */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
          <div>
            <div className="text-[13.5px] font-semibold text-ink">{wt("maint.title")}</div>
            <div className="text-[12px] text-muted mt-0.5">
              {wt("maint.desc1")}
              <code>users</code>
              {wt("maint.desc2")}
              <code>products</code>
              {wt("maint.desc3")}
              <code>orders</code>
              {wt("maint.desc4")}
              <code>{activeDb}</code>
              {wt("maint.desc5")}
            </div>
          </div>
          <div className="flex items-center gap-2">
            <Button size="sm" variant="primary" disabled={!running || seeding} onClick={onSeedDemo}>
              <Sparkles className="w-3.5 h-3.5" />
              <span>{seeding ? wt("btn.seeding") : wt("btn.seedDemoDb")}</span>
            </Button>
            <Button size="sm" disabled={!running} onClick={onCompactSnapshot}>
              <Layers className="w-3.5 h-3.5" />
              <span>{wt("maint.compactSnapshot")}</span>
            </Button>
          </div>
        </div>

        {/* Connection URI & Driver Snippets */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <div className="flex items-center gap-2">
              <Code2 className="w-4 h-4 text-muted" />
              <span className="text-[13.5px] font-semibold text-ink">
                {wt("quickstart.title")}
              </span>
            </div>
            <SegmentedTabs
              items={[
                { id: "mongosh", label: "mongosh" },
                { id: "go", label: "Go" },
                { id: "python", label: "Python" },
                { id: "node", label: "Node.js" },
              ]}
              value={snippetLang}
              onChange={(v) => onSnippetLangChange(v as SnippetLang)}
            />
          </div>

          <div className="flex items-center justify-between gap-2 px-3 py-2 rounded-[8px] bg-code border border-line font-mono text-[12px]">
            <span className="truncate text-ink">{uri}</span>
            <Button size="xs" onClick={() => onCopy(uri)}>
              <Copy className="w-3 h-3" />
              <span>{wt("quickstart.copyUri")}</span>
            </Button>
          </div>

          <JsonCodeBlock
            value={codeSnippets[snippetLang].code}
            label={codeSnippets[snippetLang].label}
            onCopy={onCopy}
          />
        </div>

        <KeyValueTable
          keyHeader={wt("runtime.property")}
          valueHeader={t("common.value")}
          rows={runtimeRows}
        />
      </div>
    </div>
  );
}
