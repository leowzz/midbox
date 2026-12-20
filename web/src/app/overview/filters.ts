import type { CatalogResponse, PlannedService, ServiceSnapshot, ServiceState } from "@/api/types";
import type { I18nContextValue } from "@/i18n";
import { groupSidebarServices } from "../serviceGroups";

export const states = ["running", "stopped", "starting", "error"] as const;
export type StatusFilter = ServiceState | "all";
export type Availability = "all" | "registered" | "planned";

export function endpoint(service: ServiceSnapshot): string {
  const { host, port } = service;
  return host.includes(":") && !host.startsWith("[") ? `[${host}]:${port}` : `${host}:${port}`;
}

function matches(query: string, meta: PlannedService, group: string, extra: string) {
  const text = [group, meta.category, meta.type, meta.display_name, meta.protocol, meta.engine, extra]
    .join(" ").toLowerCase();
  return query.toLowerCase().trim().split(/\s+/).every((token) => text.includes(token));
}

export function serviceGroups(
  services: ServiceSnapshot[], status: StatusFilter, query: string, t: I18nContextValue["t"],
) {
  return groupSidebarServices(services)
    .map((group) => ({
      ...group,
      services: group.services.filter((s) =>
        (status === "all" || status === s.state) &&
        matches(query, s.meta, t(group.labelKey), endpoint(s)),
      ),
    }))
    .filter((group) => group.services.length);
}

export function catalogGroups(
  catalog: CatalogResponse, availability: Availability, query: string,
  { t, serviceDescription }: Pick<I18nContextValue, "t" | "serviceDescription">,
) {
  const entries = (["registered", "planned"] as const)
    .filter((type) => availability === "all" || type === availability)
    .flatMap((type) => catalog[type].map((meta) => ({
      meta, available: type === "registered", description: serviceDescription(meta.type, meta.description),
    })));
  return groupSidebarServices(entries)
    .map((group) => ({
      ...group,
      services: group.services.filter(({ meta, description }) =>
        matches(query, meta, t(group.labelKey), `${description} :${meta.default_port}`),
      ),
    }))
    .filter((group) => group.services.length);
}
