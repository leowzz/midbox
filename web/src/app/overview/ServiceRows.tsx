import { ArrowUpRight, Loader2, Play, Rocket, RotateCw, SlidersHorizontal, Square } from "lucide-react";
import { formatBytes } from "@/api/client";
import type { ServiceSnapshot, StartupAction } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import { AddrChip, Button, IconButton, StatusPill } from "@/components/ui";
import { StartupProgressCard } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { overviewMessages } from "@/i18n/messages/overview";
import type { SidebarServiceGroup } from "../serviceGroups";
import { endpoint } from "./filters";

export type ServiceAction = "start" | "stop" | "restart";
export type PendingAction = ServiceAction | StartupAction;

export interface ServiceActions {
  onCopy: (text: string) => void;
  onOpenWorkbench: (type: string, tab?: string) => void;
  onConfigure: (service: ServiceSnapshot) => void;
  onServiceAction: (type: string, action: ServiceAction) => Promise<void>;
  onStartupControl?: (type: string, action: StartupAction) => Promise<void>;
}

interface RowProps extends ServiceActions {
  service: ServiceSnapshot;
  pending?: PendingAction;
  stale: boolean;
  locked: boolean;
}

// Rows and headings share tracks. Use the content width so a resized sidebar
// can never squeeze a desktop row into the mobile layout's available space.
const tracks = "@min-[920px]:grid-cols-[minmax(0,1.1fr)_90px_minmax(0,1fr)_minmax(0,1.3fr)_184px]";
const metrics = "grid min-w-0 grid-cols-3 gap-2 @min-[640px]:text-right";

export function ServiceRows({
  groups, pending, ...actions
}: Omit<RowProps, "service" | "pending"> & {
  groups: SidebarServiceGroup[];
  pending: ReadonlyMap<string, PendingAction>;
}) {
  const { t } = useI18n();
  const ot = useScopedT(overviewMessages);
  return (
    <div className="divide-y divide-line rounded-xl border border-line bg-surface shadow-xs">
      {groups.map(({ id, labelKey, services }) => (
        <section key={id} aria-labelledby={"service-" + id} className="first:rounded-t-xl last:rounded-b-xl">
          <div className={`grid items-center gap-3 rounded-t-[inherit] border-b border-line bg-subtle px-3 py-2 text-[11.5px] text-muted @min-[640px]:px-4 ${tracks}`}>
            <h2 id={"service-" + id} className="m-0 flex items-center gap-2 text-xs font-semibold text-heading @min-[920px]:col-span-2">
              {t(labelKey)} <span className="font-mono font-normal text-muted tnum">{services.length}</span>
            </h2>
            <span className="hidden @min-[920px]:block">{ot("address")}</span>
            <div aria-hidden="true" className={"@max-[920px]:hidden " + metrics}>
              <span>{t("common.items")}</span>
              <span>{t("common.opsPerSec")}</span>
              <span>{t("common.storage")}</span>
            </div>
          </div>
          <ul className="m-0 list-none divide-y divide-line p-0">
            {services.map((service) => (
              <ServiceRow key={service.meta.type} service={service} pending={pending.get(service.meta.type)} {...actions} />
            ))}
          </ul>
        </section>
      ))}
    </div>
  );
}

function ServiceRow({
  service, pending, locked, stale, onCopy, onConfigure, onOpenWorkbench, onServiceAction, onStartupControl,
}: RowProps) {
  const { t } = useI18n();
  const { meta, state, last_error: error } = service;
  const name = meta.display_name;
  const running = state === "running";
  const starting = state === "starting" || pending === "start";
  const disabled = locked || stale || Boolean(pending);
  const address = endpoint(service);
  const values = [
    [t("common.items"), running ? service.metrics.item_count.toLocaleString() : "—"],
    [t("common.opsPerSec"), running ? Math.round(service.metrics.ops_per_sec).toLocaleString() : "—"],
    [t("common.storage"), formatBytes(service.metrics.storage_bytes)],
  ];
  return (
    <li className="space-y-2 px-3 py-3 transition-colors hover:bg-subtle @min-[640px]:px-4 @min-[920px]:py-2.5" aria-busy={Boolean(pending)}>
      <div className={`grid grid-cols-[minmax(0,1fr)_auto] items-center gap-x-3 gap-y-2 @min-[640px]:grid-cols-[minmax(0,1fr)_auto_minmax(230px,1fr)] ${tracks}`}>
        <button
          type="button" disabled={stale} onClick={() => onOpenWorkbench(meta.type)}
          title={t("palette.openWorkbench", { name })} aria-label={t("palette.openWorkbench", { name })}
          className="group flex min-w-0 cursor-pointer items-center gap-3 rounded text-left disabled:cursor-not-allowed"
        >
          <EngineLogo type={meta.type} size={22} />
          <span className="min-w-0">
            <span className="flex items-center gap-1 font-semibold tracking-tight text-ink">
              <span className="truncate" title={name}>{name}</span>
              <ArrowUpRight aria-hidden="true" className="size-3.5 shrink-0 text-muted group-hover:text-ink" />
            </span>
            <span className="block truncate text-[11.5px] text-muted" title={meta.protocol + " · " + meta.engine}>
              {meta.protocol} · {meta.engine}
            </span>
          </span>
        </button>
        <div className="justify-self-end @min-[920px]:justify-self-start">
          {stale ? <span className="text-muted">—</span> : <StatusPill state={state} />}
        </div>
        <div className="col-span-2 min-w-0 @min-[920px]:col-span-1 [&>button]:max-w-full [&>button>span]:truncate">
          {stale ? <span className="block truncate font-mono text-xs text-muted">{address}</span> : <AddrChip addr={address} onCopy={onCopy} />}
        </div>
        <dl className={`col-span-2 m-0 tnum @min-[640px]:col-span-1 @min-[640px]:col-start-3 @min-[640px]:row-start-1 @min-[920px]:col-start-4 ${metrics}`}>
          {values.map(([label, value]) => (
            <div key={label} className="min-w-0">
              <dt className="text-[11px] text-muted @min-[920px]:sr-only">{label}</dt>
              <dd title={value} className="m-0 truncate font-mono text-xs">{value}</dd>
            </div>
          ))}
        </dl>
        <div className="col-span-2 flex flex-wrap items-center justify-end gap-1 @min-[640px]:col-span-1">
          <IconButton
            subtle disabled={stale} onClick={() => onOpenWorkbench(meta.type, "runtime")}
            title={t("overview.quickStartTitle")} aria-label={t("palette.openQuickStart", { name })}
          >
            <Rocket className="size-3.5" />
          </IconButton>
          <IconButton
            subtle disabled={disabled || starting} onClick={() => onConfigure(service)}
            title={t("common.configure")} aria-label={t("palette.configureService", { name })}
          >
            <SlidersHorizontal className="size-3.5" />
          </IconButton>
          {running && (
            <IconButton
              subtle disabled={disabled} onClick={() => void onServiceAction(meta.type, "restart")}
              title={t("common.restart")} aria-label={pending === "restart" ? t("wb.restartingBtn") : t("wb.restartService", { name })}
            >
              <RotateCw className={pending === "restart" ? "size-3.5 motion-safe:animate-spin" : "size-3.5"} />
            </IconButton>
          )}
          <Button
            size="sm" disabled={disabled || starting}
            onClick={() => void onServiceAction(meta.type, running ? "stop" : "start")}
            aria-label={t(running ? "palette.stopService" : "palette.startService", { name })}
            className={running ? "ml-1 min-w-[70px] enabled:hover:text-err" : "ml-1 min-w-[70px]"}
          >
            {starting || pending === "stop" ? (
              <Loader2 className="size-3 motion-safe:animate-spin" />
            ) : running ? <Square className="size-3" /> : <Play className="size-3 fill-current" />}
            {pending === "stop" ? t("wb.stoppingBtn") : starting ? t("wb.startingBtn") : t(running ? "common.stop" : "common.start")}
          </Button>
        </div>
      </div>
      {!running && (state === "starting" || service.startup_progress) && (
        <StartupProgressCard service={service} variant="mini" onCopy={onCopy}
          onStartupControl={locked || stale ? undefined : onStartupControl} />
      )}
      {error && (
        <div className="flex flex-wrap items-center justify-between gap-2 rounded-md bg-err-soft px-2.5 py-2 text-xs text-err">
          <span className="min-w-0 flex-[1_1_12rem] font-mono [overflow-wrap:anywhere]">{error}</span>
          {/(?:already in use|port)/i.test(error) && (
            <Button size="xs" disabled={disabled || starting} onClick={() => onConfigure(service)}>{t("common.changePort")}</Button>
          )}
        </div>
      )}
    </li>
  );
}
