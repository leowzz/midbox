import type { ServiceMeta, ServiceSnapshot } from "@/api/types";

export type ServiceGroupId = "db_cache" | "search_storage" | "messaging" | "obs_mail";

export type ServiceGroupLabelKey =
  | "nav.groupDbCache"
  | "nav.groupSearchStorage"
  | "nav.groupMessaging"
  | "nav.groupObsMail";

export interface SidebarServiceGroup<T = ServiceSnapshot> {
  id: ServiceGroupId;
  labelKey: ServiceGroupLabelKey;
  services: T[];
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
  livekit: 34,
  otlp: 40,
  smtp: 41,
  webhook: 42,
  llmproxy: 43,
  nacos: 44,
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
    case "rtc":
      return "messaging";
    default:
      return "obs_mail";
  }
}

export function groupSidebarServices<T extends { meta: Pick<ServiceMeta, "type" | "display_name" | "category"> }>(
  services: T[],
): SidebarServiceGroup<T>[] {
  const buckets: Record<ServiceGroupId, T[]> = {
    db_cache: [],
    search_storage: [],
    messaging: [],
    obs_mail: [],
  };

  for (const svc of services) {
    buckets[resolveGroupId(svc.meta.category)].push(svc);
  }

  const result: SidebarServiceGroup<T>[] = [];
  for (const def of GROUP_ORDER) {
    const list = buckets[def.id];
    if (list.length === 0) continue;
    list.sort((a, b) => {
      const pa = TYPE_PRIORITY[a.meta.type] ?? 999;
      const pb = TYPE_PRIORITY[b.meta.type] ?? 999;
      if (pa !== pb) return pa - pb;
      return a.meta.display_name.localeCompare(b.meta.display_name);
    });
    result.push({
      id: def.id,
      labelKey: def.labelKey,
      services: list,
    });
  }
  return result;
}
