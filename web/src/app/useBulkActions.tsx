import { useCallback, useEffect, useRef, useState } from "react";
import { api, ApiError } from "@/api/client";
import type { ServiceSnapshot } from "@/api/types";
import { Button, Modal } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import type { PaletteItem } from "./CommandPalette";
import { isFiltered, type OverviewFilter } from "./overview/useOverviewControls";

const messages = {
  zh: {
    title: "停止此命名空间的所有服务？",
    detail: "将停止 {count} 个正在运行或启动中的服务，并关闭它们的自动启动。其他命名空间和独立常驻进程不受影响。",
    stop: "停止 {count} 个服务",
    changed: "命名空间或运行中的服务已变化，请重新核对后再停止。",
  },
  en: {
    title: "Stop all services in this namespace?",
    detail: "Stop {count} running or starting services and disable their auto-start. Other namespaces and standalone receivers are unaffected.",
    stop: "Stop {count} services",
    changed: "The namespace or active services changed. Review the list before stopping.",
  },
};

type Action = "start-all" | "stop-all";

export function bulkAvailability(
  services: ServiceSnapshot[], ready: boolean, revision: string, filter: OverviewFilter, pendingCount: number,
) {
  const enabled = ready && !isFiltered(filter) && pendingCount === 0;
  return {
    canStartAll: enabled && services.some((s) => s.state === "stopped" || s.state === "error"),
    canStopAll: enabled && !!revision && services.some((s) => s.state === "running" || s.state === "starting"),
  };
}

export function bulkCommands(
  t: ReturnType<typeof useI18n>["t"], project: string, canStartAll: boolean, canStopAll: boolean,
  run: (action: Action) => void,
): PaletteItem[] {
  return [
    {
      id: "a-start-all", label: t("palette.startAll", { project }), hint: t("palette.hintBulk"),
      disabled: !canStartAll, keywords: "start all services 启动 全部 全部启动",
      run: () => run("start-all"),
    },
    {
      id: "a-stop-all", label: t("palette.stopAll", { project }), hint: t("palette.hintBulk"),
      disabled: !canStopAll, keywords: "stop all services 停止 全部 全部停止",
      run: () => run("stop-all"),
    },
  ];
}

export function useBulkActions(
  activeProject: string, services: ServiceSnapshot[], ready: boolean, revision: string,
  filter: OverviewFilter, pendingCount: number,
  refreshAll: () => Promise<void>, showToast: (message: string, error?: boolean) => void,
) {
  const { t } = useI18n();
  const b = useScopedT(messages);
  const [bulkBusy, setBulkBusy] = useState<Action | null>(null);
  const [pending, setPending] = useState<string | null>(null);
  const inFlight = useRef(false);
  const targets = services.filter((s) => s.state === "running" || s.state === "starting");
  const { canStartAll, canStopAll } = bulkAvailability(services, ready && !bulkBusy, revision, filter, pendingCount);
  const valid = canStopAll && pending === revision;
  useEffect(() => {
    if (pending && !valid) {
      setPending(null);
      showToast(b("changed"), true);
    }
  }, [pending, valid, b, showToast]);

  const execute = useCallback(
    async (action: "start-all" | "stop-all") => {
      if (inFlight.current || !(action === "start-all" ? canStartAll : canStopAll)) return;
      inFlight.current = true;
      setPending(null);
      setBulkBusy(action);
      try {
        const res = await api.bulkServiceAction(activeProject, action, action === "start-all", action === "stop-all" ? revision : undefined);
        const errEntries = Object.entries(res.errors ?? {});
        if (action === "start-all") {
          const count = (res.started?.length ?? 0) + (res.starting?.length ?? 0);
          if (errEntries.length > 0) {
            const firstReason = errEntries[0][1];
            showToast(
              t("app.bulkStartedPartial", {
                count,
                failed: errEntries.length,
                names: errEntries.map(([k]) => k).join(", "),
                reason: firstReason,
              }),
              true,
            );
          } else {
            showToast(count > 0 ? t("app.bulkStarted", { count }) : t("app.bulkAlreadyRunning"));
          }
        } else {
          const count = res.stopped?.length ?? 0;
          if (errEntries.length > 0) {
            showToast(t("app.bulkStoppedPartial", { count, failed: errEntries.length }), true);
          } else {
            showToast(count > 0 ? t("app.bulkStopped", { count }) : t("app.bulkNoneRunning"));
          }
        }
        await refreshAll();
      } catch (err) {
        showToast(err instanceof ApiError && err.status === 409
          ? b("changed") : err instanceof Error ? err.message : String(err), true);
        await refreshAll();
      } finally {
        inFlight.current = false;
        setBulkBusy(null);
      }
    },
    [activeProject, refreshAll, showToast, t, b, revision, canStartAll, canStopAll],
  );

  const handleBulkServiceAction = useCallback((action: Action) => {
    if (inFlight.current) return;
    if (action === "start-all") void execute(action);
    else if (canStopAll) setPending(revision);
  }, [execute, canStopAll, revision]);

  const cancel = () => setPending(null);
  const count = targets.length;
  const confirmation = valid && (
    <Modal open title={b("title")} onClose={cancel}>
      <div className="p-4">
        <strong className="font-mono text-[14px] break-all">{activeProject}</strong>
        <p className="mt-2 mb-3 text-[13px] leading-5 text-muted">{b("detail", { count })}</p>
        <ul className="m-0 p-0 list-none flex flex-wrap gap-1.5 max-h-[30dvh] overflow-y-auto">
          {targets.map((s) => (
            <li key={s.meta.type} className="rounded-[5px] bg-subtle px-2 py-1 text-xs">
              {s.meta.display_name} <span className="font-mono text-muted">:{s.port}</span>
            </li>
          ))}
        </ul>
        <div className="flex justify-end gap-2 mt-5">
          <Button autoFocus onClick={cancel}>{t("common.cancel")}</Button>
          <Button variant="danger" onClick={() => void execute("stop-all")}>{b("stop", { count })}</Button>
        </div>
      </div>
    </Modal>
  );
  return { bulkBusy, canStartAll, canStopAll, handleBulkServiceAction, confirmation };
}
