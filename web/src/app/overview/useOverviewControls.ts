import { useCallback, useLayoutEffect, useRef, useState } from "react";
import type { StatusFilter } from "./filters";
import type { PendingAction, ServiceActions } from "./ServiceRows";

export type OverviewFilter = { query: string; status: StatusFilter };
export const allServices: OverviewFilter = { query: "", status: "all" };

export function isFiltered(filter: OverviewFilter) {
  return !!filter.query.trim() || filter.status !== "all";
}

// Commands and rows must share the same work, even when a command starts it.
export function useOverviewControls(
  project: string, inOverview: boolean,
  onServiceAction: ServiceActions["onServiceAction"],
  onStartupControl: NonNullable<ServiceActions["onStartupControl"]>,
) {
  const [filter, setFilter] = useState(allServices);
  const jobs = useRef(new Map<string, PendingAction>());
  const [pending, setPending] = useState<ReadonlyMap<string, PendingAction>>(() => new Map());

  useLayoutEffect(() => {
    jobs.current = new Map();
    setPending(new Map());
  }, [project]);

  useLayoutEffect(() => {
    setFilter(allServices);
  }, [project, inOverview]);

  const act = useCallback(async (type: string, action: PendingAction) => {
    const scope = jobs.current;
    if (scope.has(type)) return;
    scope.set(type, action);
    setPending(new Map(scope));
    try {
      if (action === "start" || action === "stop" || action === "restart") {
        await onServiceAction(type, action);
      } else {
        await onStartupControl(type, action);
      }
    } finally {
      scope.delete(type);
      // An older request must never unlock the same engine in a new namespace.
      if (scope === jobs.current) setPending(new Map(scope));
    }
  }, [onServiceAction, onStartupControl]);

  return { filter, setFilter, pending, act };
}
