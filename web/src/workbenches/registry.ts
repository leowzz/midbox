import { lazy, type ComponentType, type LazyExoticComponent } from "react";
import type { ServiceSnapshot, StartupAction } from "@/api/types";

export interface WorkbenchProps {
  project: string;
  service: ServiceSnapshot;
  initialTab?: string;
  onTabNavigate?: (tab: string) => void;
  onCopy: (text: string) => void;
  onToast: (msg: string, isError?: boolean) => void;
  onRefresh: () => Promise<void>;
  onConfigure: (service: ServiceSnapshot) => void;
  onServiceAction: (type: string, action: "start" | "stop" | "restart") => Promise<void>;
  onStartupControl?: (type: string, action: StartupAction) => Promise<void>;
}

type LazyWorkbench = LazyExoticComponent<ComponentType<WorkbenchProps>>;

const FallbackWorkbench = lazy(() => import("./fallback/FallbackWorkbench"));

// Register dedicated lazy-loaded workbenches here as new middlewares land:
// vector (qdrant)...
const WORKBENCH_REGISTRY: Record<string, LazyWorkbench> = {
  redis: lazy(() => import("./redis/RedisWorkbench")),
  sql: lazy(() => import("./sql/SqlWorkbench")),
  stream: lazy(() => import("./stream/KafkaWorkbench")),
  search: lazy(() => import("./search/EsWorkbench")),
  document: lazy(() => import("./document/MongoWorkbench")),
  storage: lazy(() => import("./storage/S3Workbench")),
  pubsub: lazy(() => import("./pubsub/MqttWorkbench")),
  mail: lazy(() => import("./mail/MailWorkbench")),
  webhook: lazy(() => import("./webhook/WebhookWorkbench")),
  llmproxy: lazy(() => import("./llmproxy/LlmProxyWorkbench")),
  livekit: lazy(() => import("./livekit/LiveKitWorkbench")),
  amqp: lazy(() => import("./amqp/RabbitMQWorkbench")),
  nats: lazy(() => import("./nats/NatsWorkbench")),
  nacos: lazy(() => import("./nacos/NacosWorkbench")),
  observability: lazy(() => import("./observability/OtlpWorkbench")),
};

export function resolveWorkbench(service: ServiceSnapshot): LazyWorkbench {
  const key = service.meta.workbench || service.meta.type;
  return WORKBENCH_REGISTRY[key] ?? FallbackWorkbench;
}
