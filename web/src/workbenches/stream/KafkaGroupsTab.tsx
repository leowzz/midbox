import { useEffect, useMemo, useState, type FormEvent } from "react";
import { RefreshCw, RotateCcw } from "lucide-react";
import { Button, IconButton, SlideDrawer, StatusPill } from "@/components/ui";
import { ResourceTable, StructuredTable } from "@/components/workbench";
import { useScopedT } from "@/i18n";
import { kafkaMessages } from "@/i18n/workbenches/kafka";
import type { KafkaGroupInfo, KafkaTopicInfo, SeekMode } from "./types";
import { groupPillState } from "./utils";

interface KafkaGroupsTabProps {
  groups: KafkaGroupInfo[];
  filter: string;
  onFilterChange: (value: string) => void;
  selectedGroupId: string | null;
  onSelectGroup: (group: KafkaGroupInfo) => void;
  onRefresh: () => void;
}

export function KafkaGroupsTab({
  groups,
  filter,
  onFilterChange,
  selectedGroupId,
  onSelectGroup,
  onRefresh,
}: KafkaGroupsTabProps) {
  const wt = useScopedT(kafkaMessages);

  return (
    <ResourceTable
      title={wt("groups.title")}
      filter={filter}
      filterPlaceholder={wt("groups.filterPlaceholder")}
      onFilterChange={onFilterChange}
      summary={wt("groups.summary", { count: groups.length })}
      actions={
        <IconButton
          subtle
          onClick={onRefresh}
          title={wt("action.refreshGroups")}
          aria-label={wt("action.refreshGroups")}
        >
          <RefreshCw className="w-3.5 h-3.5" />
        </IconButton>
      }
      columns={[
        {
          key: "group",
          header: wt("col.groupId"),
          render: (g) => <span className="font-semibold text-ink">{g.group_id}</span>,
        },
        {
          key: "state",
          header: wt("col.state"),
          width: "130px",
          render: (g) => <StatusPill state={groupPillState(g.state)} label={g.state} />,
        },
        {
          key: "members",
          header: wt("col.members"),
          width: "90px",
          align: "right",
          render: (g) => g.member_count,
        },
        {
          key: "topics",
          header: wt("col.topics"),
          render: (g) =>
            g.topics.length > 0 ? (
              <span className="text-muted">{g.topics.join(", ")}</span>
            ) : (
              <span className="text-faint">-</span>
            ),
        },
        {
          key: "offsets",
          header: wt("col.trackedPartitions"),
          width: "145px",
          align: "right",
          render: (g) => g.offsets.length,
        },
        {
          key: "lag",
          header: wt("col.totalLag"),
          width: "110px",
          align: "right",
          render: (g) => (
            <span className={g.total_lag > 0 ? "text-warn font-semibold" : "text-ok"}>
              {g.total_lag.toLocaleString()}
            </span>
          ),
        },
      ]}
      rows={groups}
      rowKey={(g) => g.group_id}
      selectedKey={selectedGroupId}
      onRowClick={onSelectGroup}
      emptyText={wt("groups.empty")}
    />
  );
}

export interface ResetOffsetParams {
  groupId: string;
  topic: string;
  partition: number;
  mode: SeekMode;
  offset: number;
}

interface KafkaGroupDrawerProps {
  group: KafkaGroupInfo | null;
  topics: KafkaTopicInfo[];
  onResetOffset: (params: ResetOffsetParams) => Promise<void>;
  onClose: () => void;
}

export function KafkaGroupDrawer({
  group,
  topics,
  onResetOffset,
  onClose,
}: KafkaGroupDrawerProps) {
  const wt = useScopedT(kafkaMessages);
  const [resetTopic, setResetTopic] = useState("");
  const [resetPart, setResetPart] = useState<number>(-1);
  const [resetMode, setResetMode] = useState<SeekMode>("earliest");
  const [resetOffsetVal, setResetOffsetVal] = useState("0");
  const [resettingOffset, setResettingOffset] = useState(false);

  const groupId = group?.group_id ?? null;

  useEffect(() => {
    if (!group) return;
    const firstTopic =
      group.topics.find((name) => topics.some((item) => item.name === name)) ||
      topics[0]?.name ||
      "";
    setResetTopic(firstTopic);
    setResetPart(-1);
    setResetMode("earliest");
    setResetOffsetVal("0");
    // Reset form only when opening a different consumer group
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [groupId]);

  const resetTopicObj = useMemo(
    () => topics.find((t) => t.name === resetTopic) ?? null,
    [resetTopic, topics],
  );

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    if (!group || !resetTopic) return;
    setResettingOffset(true);
    try {
      await onResetOffset({
        groupId: group.group_id,
        topic: resetTopic,
        partition: resetPart,
        mode: resetMode,
        offset: Number(resetOffsetVal) || 0,
      });
    } finally {
      setResettingOffset(false);
    }
  };

  return (
    <SlideDrawer
      open={group !== null}
      size="lg"
      title={group ? group.group_id : wt("drawer.groupTitle")}
      subtitle={
        group
          ? wt("drawer.groupSubtitle", {
              state: group.state,
              gen: group.generation_id,
              lag: group.total_lag,
            })
          : undefined
      }
      onClose={onClose}
    >
      {group && (
        <div className="flex flex-col gap-5">
          <div>
            <div className="text-[12px] font-semibold text-ink mb-2">
              {wt("drawer.committedOffsets")}
            </div>
            <StructuredTable
              columns={[
                { key: "topic", header: wt("col.topic"), render: (o) => o.topic },
                {
                  key: "part",
                  header: wt("col.part"),
                  width: "64px",
                  align: "right",
                  render: (o) => `P${o.partition}`,
                },
                {
                  key: "committed",
                  header: wt("col.committed"),
                  width: "96px",
                  align: "right",
                  render: (o) => o.committed_offset,
                },
                {
                  key: "leo",
                  header: wt("col.end"),
                  width: "80px",
                  align: "right",
                  render: (o) => o.log_end_offset,
                },
                {
                  key: "lag",
                  header: wt("col.lag"),
                  width: "76px",
                  align: "right",
                  render: (o) => (
                    <span className={o.lag > 0 ? "text-warn font-semibold" : "text-ok"}>
                      {o.lag}
                    </span>
                  ),
                },
              ]}
              rows={group.offsets}
              rowKey={(o) => `${o.topic}-${o.partition}`}
              emptyText={wt("drawer.noOffsets")}
            />
          </div>

          {group.members.length > 0 && (
            <div>
              <div className="text-[12px] font-semibold text-ink mb-2">
                {wt("drawer.activeMembers", { count: group.members.length })}
              </div>
              <StructuredTable
                columns={[
                  { key: "member", header: wt("col.memberId"), render: (m) => m.member_id },
                  { key: "client", header: wt("col.client"), render: (m) => m.client_id || "-" },
                  { key: "host", header: wt("col.host"), render: (m) => m.client_host || "-" },
                ]}
                rows={group.members}
                rowKey={(m) => m.member_id}
              />
            </div>
          )}

          <form
            onSubmit={(e) => void handleSubmit(e)}
            className="border border-line rounded-[10px] p-3.5 bg-subtle flex flex-col gap-3"
          >
            <div className="text-[12.5px] font-semibold text-ink">{wt("reset.title")}</div>
            <div className="grid grid-cols-2 gap-2.5">
              <label className="flex flex-col gap-1">
                <span className="text-[11.5px] text-muted">{wt("field.topic")}</span>
                <select
                  value={resetTopic}
                  onChange={(e) => {
                    setResetTopic(e.target.value);
                    setResetPart(-1);
                  }}
                  className="field-input font-mono text-[12px]"
                >
                  {topics.map((topic) => (
                    <option key={topic.name} value={topic.name}>
                      {topic.name}
                    </option>
                  ))}
                </select>
              </label>
              <label className="flex flex-col gap-1">
                <span className="text-[11.5px] text-muted">{wt("field.partition")}</span>
                <select
                  value={resetPart}
                  onChange={(e) => setResetPart(Number(e.target.value))}
                  className="field-input font-mono text-[12px]"
                >
                  <option value={-1}>{wt("reset.allPartitions")}</option>
                  {(resetTopicObj?.partitions ?? []).map((p) => (
                    <option key={p.id} value={p.id}>
                      P{p.id} ({p.base_offset}..{p.next_offset})
                    </option>
                  ))}
                </select>
              </label>
            </div>
            <div className="grid grid-cols-2 gap-2.5">
              <label className="flex flex-col gap-1">
                <span className="text-[11.5px] text-muted">{wt("reset.targetPosition")}</span>
                <select
                  value={resetMode}
                  onChange={(e) => setResetMode(e.target.value as SeekMode)}
                  className="field-input font-mono text-[12px]"
                >
                  <option value="earliest">{wt("reset.earliest")}</option>
                  <option value="latest">{wt("reset.latest")}</option>
                  <option value="offset">{wt("reset.explicit")}</option>
                </select>
              </label>
              {resetMode === "offset" && (
                <label className="flex flex-col gap-1">
                  <span className="text-[11.5px] text-muted">{wt("field.offset")}</span>
                  <input
                    type="number"
                    min={0}
                    value={resetOffsetVal}
                    onChange={(e) => setResetOffsetVal(e.target.value)}
                    className="field-input font-mono text-[12px]"
                  />
                </label>
              )}
            </div>
            <div className="flex justify-end">
              <Button
                type="submit"
                size="sm"
                variant="primary"
                disabled={resettingOffset || !resetTopic}
              >
                <RotateCcw className="w-3 h-3" />
                <span>{resettingOffset ? wt("btn.resetting") : wt("btn.applyReset")}</span>
              </Button>
            </div>
          </form>
        </div>
      )}
    </SlideDrawer>
  );
}
