import { useCallback, useMemo, useState } from "react";
import { Copy, Table2 } from "lucide-react";
import { Button, EmptyState, SegmentedTabs } from "@/components/ui";
import { JsonCodeBlock, QueryStudio, StructuredTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mongoMessages } from "@/i18n/workbenches/mongo";
import {
  DEFAULT_AGG_PIPELINE,
  DEFAULT_FIND_QUERY,
  type MongoAggregateResult,
  type MongoCollectionEntry,
  type MongoDoc,
  type MongoFindResult,
  type MongoInspectFn,
  type QueryMode,
  type ResultView,
} from "./types";
import { buildDynamicColumns, formatDocId } from "./utils";

interface UseMongoQueryStudioOptions {
  collections: MongoCollectionEntry[];
  selectedColl: string | null;
  inspect: MongoInspectFn;
  onToast: (message: string, isError?: boolean) => void;
}

export function useMongoQueryStudio({
  collections,
  selectedColl,
  inspect,
  onToast,
}: UseMongoQueryStudioOptions) {
  const wt = useScopedT(mongoMessages);

  const [queryMode, setQueryMode] = useState<QueryMode>("find");
  const [queryColl, setQueryColl] = useState<string>("");
  const [queryText, setQueryText] = useState<string>(DEFAULT_FIND_QUERY);
  const [queryRunning, setQueryRunning] = useState(false);
  const [resultView, setResultView] = useState<ResultView>("table");
  const [queryDocs, setQueryDocs] = useState<MongoDoc[]>([]);
  const [queryRaw, setQueryRaw] = useState<unknown>(null);
  const [queryMeta, setQueryMeta] = useState<string>("");
  const [queryError, setQueryError] = useState<string | null>(null);
  const [lastQueryHasProjection, setLastQueryHasProjection] = useState(false);

  const handleSwitchQueryMode = (mode: QueryMode) => {
    setQueryMode(mode);
    setQueryError(null);
    if (mode === "find") {
      setQueryText(DEFAULT_FIND_QUERY);
    } else {
      setQueryText(DEFAULT_AGG_PIPELINE);
    }
  };

  const handleRunQuery = async () => {
    const coll = queryColl || selectedColl || "";
    if (!coll) {
      onToast(wt("toast.selectCollFirst"), true);
      return;
    }
    setQueryRunning(true);
    setQueryError(null);
    try {
      if (queryMode === "find") {
        const parsed = JSON.parse(queryText.trim() || "{}") as Record<string, unknown>;
        const isEnvelope =
          typeof parsed === "object" &&
          parsed !== null &&
          ("filter" in parsed ||
            "sort" in parsed ||
            "projection" in parsed ||
            "limit" in parsed ||
            "skip" in parsed);
        const params: Record<string, unknown> = isEnvelope
          ? {
              collection: coll,
              filter: parsed.filter ?? {},
              sort: parsed.sort ?? {},
              projection: parsed.projection ?? {},
              limit: Number(parsed.limit ?? 50),
              skip: Number(parsed.skip ?? 0),
            }
          : {
              collection: coll,
              filter: parsed,
              limit: 50,
            };
        const projObj =
          isEnvelope && parsed.projection && typeof parsed.projection === "object"
            ? (parsed.projection as Record<string, unknown>)
            : {};
        setLastQueryHasProjection(Object.keys(projObj).length > 0);
        const res = await inspect<MongoFindResult>("find", params);
        setQueryDocs(res.documents || []);
        setQueryRaw(res);
        setQueryMeta(
          wt("query.findMeta", {
            returned: res.returned,
            total: res.total,
            ms: (res.elapsed_us / 1000).toFixed(2),
          }),
        );
      } else {
        setLastQueryHasProjection(true);
        const parsed = JSON.parse(queryText.trim() || "[]");
        if (!Array.isArray(parsed)) {
          throw new Error(wt("err.pipelineArray"));
        }
        const res = await inspect<MongoAggregateResult>("aggregate", {
          collection: coll,
          pipeline: queryText,
        });
        setQueryDocs(res.documents || []);
        setQueryRaw(res);
        setQueryMeta(
          wt("query.aggMeta", { count: res.count, ms: (res.elapsed_us / 1000).toFixed(2) }),
        );
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      setQueryError(msg);
      onToast(msg, true);
    } finally {
      setQueryRunning(false);
    }
  };

  const applyPreset = (mode: QueryMode, payload: unknown, suggestedColl?: string) => {
    setQueryMode(mode);
    setQueryError(null);
    setQueryText(JSON.stringify(payload, null, 2));
    if (suggestedColl && collections.some((c) => c.name === suggestedColl)) {
      setQueryColl(suggestedColl);
    }
  };

  const syncQueryCollFromList = useCallback((list: MongoCollectionEntry[]) => {
    setQueryColl((prev) => {
      if (prev && list.some((c) => c.name === prev)) return prev;
      return list.length > 0 ? list[0].name : "";
    });
  }, []);

  return {
    queryMode,
    queryColl,
    setQueryColl,
    syncQueryCollFromList,
    queryText,
    setQueryText,
    queryRunning,
    resultView,
    setResultView,
    queryDocs,
    queryRaw,
    queryMeta,
    queryError,
    lastQueryHasProjection,
    handleSwitchQueryMode,
    handleRunQuery,
    applyPreset,
  };
}

export type MongoQueryStudioState = ReturnType<typeof useMongoQueryStudio>;

export interface MongoQueryTabProps {
  activeDb: string;
  collections: MongoCollectionEntry[];
  selectedColl: string | null;
  studio: MongoQueryStudioState;
  onInspectDoc: (doc: MongoDoc, collName: string | null, readOnly?: boolean) => void;
  onCopy: (text: string) => void;
}

export function MongoQueryTab({
  activeDb,
  collections,
  selectedColl,
  studio,
  onInspectDoc,
  onCopy,
}: MongoQueryTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(mongoMessages);

  const formatArrayCount = useCallback(
    (count: number) => wt("cell.arrayItems", { count }),
    [wt],
  );
  const noIdLabel = wt("doc.noId");

  const queryColumns = useMemo(
    () => buildDynamicColumns(studio.queryDocs, noIdLabel, formatArrayCount),
    [studio.queryDocs, noIdLabel, formatArrayCount],
  );

  return (
    <QueryStudio
      title={studio.queryMode === "find" ? wt("query.findTitle") : wt("query.aggTitle")}
      query={studio.queryText}
      onQueryChange={studio.setQueryText}
      onRun={() => void studio.handleRunQuery()}
      running={studio.queryRunning}
      placeholder={
        studio.queryMode === "find"
          ? '{"filter": {"plan": "pro"}, "sort": {"age": -1}, "projection": {"name": 1, "email": 1}, "limit": 20}'
          : '[{"$match": {"status": "paid"}}, {"$group": {"_id": "$userId", "revenue": {"$sum": "$total"}}}]'
      }
      editorToolbarExtra={
        <div className="flex items-center gap-1.5 flex-wrap">
          <SegmentedTabs
            items={[
              { id: "find", label: wt("query.modeFind") },
              { id: "aggregate", label: wt("query.modeAgg") },
            ]}
            value={studio.queryMode}
            onChange={(m) => studio.handleSwitchQueryMode(m as QueryMode)}
          />
          <select
            aria-label={wt("aria.targetColl")}
            value={studio.queryColl}
            onChange={(e) => studio.setQueryColl(e.target.value)}
            className="field-input font-mono h-6 !py-0 !px-2 text-[11.5px]"
          >
            {collections.length === 0 ? (
              <option value="">{wt("query.noColls")}</option>
            ) : (
              collections.map((c) => (
                <option key={c.name} value={c.name}>
                  {activeDb}.{c.name}
                </option>
              ))
            )}
          </select>
          <div className="hidden lg:flex items-center gap-1 ml-1">
            <Button
              size="xs"
              variant="subtle"
              onClick={() =>
                studio.applyPreset("find", { filter: {}, sort: { _id: 1 }, limit: 25 })
              }
            >
              {wt("preset.allDocs")}
            </Button>
            <Button
              size="xs"
              variant="subtle"
              onClick={() =>
                studio.applyPreset(
                  "find",
                  {
                    filter: { plan: { $in: ["pro", "enterprise"] } },
                    projection: { name: 1, email: 1, plan: 1, age: 1 },
                    sort: { age: -1 },
                  },
                  "users",
                )
              }
            >
              {wt("preset.filterProject")}
            </Button>
            <Button
              size="xs"
              variant="subtle"
              onClick={() =>
                studio.applyPreset(
                  "aggregate",
                  [
                    { $match: { status: "paid" } },
                    {
                      $group: {
                        _id: "$userId",
                        orders: { $sum: 1 },
                        totalSpent: { $sum: "$total" },
                        avgOrder: { $avg: "$total" },
                      },
                    },
                    { $sort: { totalSpent: -1 } },
                  ],
                  "orders",
                )
              }
            >
              {wt("preset.groupSum")}
            </Button>
            <Button
              size="xs"
              variant="subtle"
              onClick={() =>
                studio.applyPreset(
                  "aggregate",
                  [
                    {
                      $lookup: {
                        from: "users",
                        localField: "userId",
                        foreignField: "_id",
                        as: "customer",
                      },
                    },
                    { $unwind: "$customer" },
                    {
                      $project: {
                        status: 1,
                        total: 1,
                        customerName: "$customer.name",
                      },
                    },
                  ],
                  "orders",
                )
              }
            >
              {wt("preset.lookupJoin")}
            </Button>
          </div>
        </div>
      }
      resultMeta={studio.queryMeta || undefined}
      resultTabs={[
        { id: "table", label: wt("view.table"), badge: studio.queryDocs.length || undefined },
        { id: "json", label: "JSON" },
        { id: "raw", label: wt("view.raw") },
      ]}
      activeResultTab={studio.resultView}
      onResultTabChange={(v) => studio.setResultView(v as ResultView)}
      resultActions={
        studio.queryRaw ? (
          <Button
            size="xs"
            onClick={() =>
              onCopy(
                JSON.stringify(
                  studio.resultView === "raw" ? studio.queryRaw : studio.queryDocs,
                  null,
                  2,
                ),
              )
            }
          >
            <Copy className="w-3 h-3" />
            <span>{t("common.copy")}</span>
          </Button>
        ) : undefined
      }
      resultBody={
        studio.queryError ? (
          <div className="text-[12.5px] font-mono text-err bg-err-soft px-3.5 py-3 rounded-[8px]">
            {studio.queryError}
          </div>
        ) : studio.queryRaw === null ? (
          <EmptyState
            icon={<Table2 className="w-4 h-4" />}
            title={wt("query.emptyTitle")}
            description={wt("query.emptyDesc")}
          />
        ) : studio.resultView === "table" ? (
          <StructuredTable
            columns={queryColumns}
            rows={studio.queryDocs}
            rowKey={(row, i) => `${formatDocId(row._id)}-${i}`}
            onRowClick={(row) =>
              onInspectDoc(
                row,
                studio.queryColl || selectedColl,
                studio.queryMode === "aggregate" ||
                  studio.lastQueryHasProjection ||
                  !("_id" in row),
              )
            }
            emptyText={wt("query.zeroDocs")}
          />
        ) : studio.resultView === "json" ? (
          <JsonCodeBlock value={studio.queryDocs} label={wt("label.docsJson")} onCopy={onCopy} />
        ) : (
          <JsonCodeBlock
            value={studio.queryRaw}
            label={wt("label.rawResponse")}
            onCopy={onCopy}
          />
        )
      }
    />
  );
}
