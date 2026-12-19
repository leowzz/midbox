import { useEffect, useMemo, useState } from "react";
import type { Strategy } from "./model";
import { initialView, scenarioRequests, watchGeneration } from "./requests";

export function useScenarios(project: string, enabled: boolean, clearDetails: () => void) {
  const client = useMemo(() => scenarioRequests(project), [project]);
  const [view, setView] = useState(initialView);
  const generation = view.data?.generation;

  useEffect(() => {
    if (enabled) void client.load(setView);
    return client.cancel;
  }, [client, enabled]);

  useEffect(() => {
    if (!enabled || !generation) return;
    return watchGeneration(project, generation, () => {
      clearDetails();
      void client.load(setView);
    });
  }, [client, enabled, generation, project, clearDetails]);

  return {
    ...view,
    refresh: () => void client.load(setView),
    run: (strategy: Strategy) => {
      if (view.data) void client.load(setView, { state: view.data, strategy });
    },
  };
}
