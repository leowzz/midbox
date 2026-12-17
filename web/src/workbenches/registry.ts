import { lazy, type ComponentType, type LazyExoticComponent } from "react";
import type { ServiceSnapshot } from "@/api/types";

export interface WorkbenchProps {
  project: string;
  service: ServiceSnapshot;
  onCopy: (text: string) => void;
  onToast: (msg: string, isError?: boolean) => void;
  onRefresh: () => Promise<void>;
  onServiceAction: (type: string, action: "start" | "stop" | "restart") => Promise<void>;
}

type LazyWorkbench = LazyExoticComponent<ComponentType<WorkbenchProps>>;

const FallbackWorkbench = lazy(() => import("./fallback/FallbackWorkbench"));

// Register dedicated lazy-loaded workbenches here as new middlewares land:
// sql (mysql/postgres), s3, stream (kafka/mqtt), json (mongo/es/vector)...
const WORKBENCH_REGISTRY: Record<string, LazyWorkbench> = {
  redis: lazy(() => import("./redis/RedisWorkbench")),
};

export function resolveWorkbench(service: ServiceSnapshot): LazyWorkbench {
  const key = service.meta.workbench || service.meta.type;
  return WORKBENCH_REGISTRY[key] ?? FallbackWorkbench;
}
