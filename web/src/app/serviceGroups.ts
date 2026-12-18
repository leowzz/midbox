import type { ServiceSnapshot } from "@/api/types";

export type ServiceGroupId = "db_cache" | "search_storage" | "messaging" | "obs_mail";

export type ServiceGroupLabelKey =
  | "nav.groupDbCache"
  | "nav.groupSearchStorage"
  | "nav.groupMessaging"
  | "nav.groupObsMail";

export interface SidebarServiceGroup {
  id: ServiceGroupId;
  labelKey: ServiceGroupLabelKey;
  services: ServiceSnapshot[];
  runningCount: number;
}

const GROUP_ORDER: Array<{ id: ServiceGroupId; labelKey: ServiceGroupLabelKey }> = [
  { id: "db_cache", labelKey: "nav.groupDbCache" },
  { id: "search_storage", labelKey: "nav.groupSearchStorage" },
  { id: "messaging", labelKey: "nav.groupMessaging" },
  { id: "obs_mail", labelKey: "nav.groupObsMail" },
];

const TYPE_PRIORITY: Record<string, number> = {
  postgres: 10,
  mysql: 11,
  mongo: 12,
  redis: 13,
  es: 20,
  s3: 21,
  qdrant: 22,
  kafka: 30,
  rabbitmq: 31,
  nats: 32,
  mqtt: 33,
  otlp: 40,
  smtp: 41,
  webhook: 42,
};

function resolveGroupId(category: string): ServiceGroupId {
  switch (category) {
    case "database":
    case "cache":
    case "graph":
      return "db_cache";
    case "search":
    case "storage":
    case "vector":
      return "search_storage";
    case "queue":
      return "messaging";
    default:
      return "obs_mail";
  }
}

export function groupSidebarServices(services: ServiceSnapshot[]): SidebarServiceGroup[] {
  const buckets: Record<ServiceGroupId, ServiceSnapshot[]> = {
    db_cache: [],
    search_storage: [],
    messaging: [],
    obs_mail: [],
  };

  for (const svc of services) {
    buckets[resolveGroupId(svc.meta.category)].push(svc);
  }

  const result: SidebarServiceGroup[] = [];
  for (const def of GROUP_ORDER) {
    const list = buckets[def.id];
    if (list.length === 0) continue;
    list.sort((a, b) => {
      const pa = TYPE_PRIORITY[a.meta.type] ?? 999;
      const pb = TYPE_PRIORITY[b.meta.type] ?? 999;
      if (pa !== pb) return pa - pb;
      return a.meta.display_name.localeCompare(b.meta.display_name);
    });
    const runningCount = list.reduce((acc, s) => acc + (s.state === "running" ? 1 : 0), 0);
    result.push({
      id: def.id,
      labelKey: def.labelKey,
      services: list,
      runningCount,
    });
  }
  return result;
}
