import { consoleUrl } from "./base";
import type {
  CatalogResponse,
  OverviewResponse,
  ProjectsResponse,
  ProjectStorageOverview,
  ServicesResponse,
  StartupAction,
} from "./types";

export class ApiError extends Error {
  constructor(public readonly status: number, message: string) {
    super(message);
  }
}

export async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(consoleUrl(path), {
    headers: { "Content-Type": "application/json" },
    ...init,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new ApiError(res.status, (data as { error?: string }).error || `HTTP ${res.status}`);
  }
  return data as T;
}

export const api = {
  overview: () => request<OverviewResponse>("/api/overview"),

  catalog: () => request<CatalogResponse>("/api/catalog"),

  listProjects: () => request<ProjectsResponse>("/api/projects"),

  projectStorage: () => request<ProjectStorageOverview>("/api/projects/storage"),

  deleteOrphanedProjectData: (name: string) =>
    request<{ deleted: string }>(`/api/projects/orphaned-data/${encodeURIComponent(name)}`, {
      method: "DELETE",
    }),

  createProject: (body: {
    name: string;
    description: string;
    activate: boolean;
    enabled_services?: string[];
  }) =>
    request<{ status: string; name: string }>("/api/projects", {
      method: "POST",
      body: JSON.stringify(body),
    }),

  updateProject: (
    name: string,
    body: { description?: string; enabled_services?: string[]; sync_running?: boolean },
  ) =>
    request<{ status: string; name: string }>(`/api/projects/${encodeURIComponent(name)}`, {
      method: "PUT",
      body: JSON.stringify(body),
    }),

  deleteProject: (name: string, purge = false) =>
    request<{ deleted: string }>(
      `/api/projects/${encodeURIComponent(name)}?purge=${purge ? "true" : "false"}`,
      { method: "DELETE" },
    ),

  activateProject: (name: string) =>
    request<{ active: string }>(`/api/projects/${encodeURIComponent(name)}/activate`, {
      method: "POST",
    }),

  listServices: (project: string) =>
    request<ServicesResponse>(`/api/services?project=${encodeURIComponent(project)}`),

  serviceAction: (
    project: string,
    type: string,
    action: "start" | "stop" | "restart",
    asyncMode = false,
  ) =>
    request<{ status: string }>(
      `/api/services/${encodeURIComponent(type)}/${action}?project=${encodeURIComponent(project)}${asyncMode ? "&async=true" : ""}`,
      { method: "POST" },
    ),

  startupControl: (project: string, type: string, action: StartupAction) =>
    request<{ status: string }>(
      `/api/services/${encodeURIComponent(type)}/startup/${action}?project=${encodeURIComponent(project)}`,
      { method: "POST" },
    ),

  bulkServiceAction: (
    project: string,
    action: "start-all" | "stop-all",
    asyncMode = false,
    revision?: string,
  ) =>
    request<{
      status: string;
      project: string;
      started?: string[];
      starting?: string[];
      stopped?: string[];
      errors?: Record<string, string>;
    }>(
      `/api/services/${action}?project=${encodeURIComponent(project)}${asyncMode ? "&async=true" : ""}`,
      { method: "POST", ...(revision && { headers: { "Midbox-Stop-Revision": revision } }) },
    ),

  updateServiceConfig: (
    project: string,
    type: string,
    body: { host: string; port: number; options: Record<string, unknown> },
    asyncMode = false,
  ) =>
    request<{ status: string }>(
      `/api/services/${encodeURIComponent(type)}/config?project=${encodeURIComponent(project)}${asyncMode ? "&async=true" : ""}`,
      { method: "PUT", body: JSON.stringify(body) },
    ),

  inspectService: <T = unknown>(
    project: string,
    type: string,
    action: string,
    params: Record<string, unknown> = {},
  ) =>
    request<T>(
      `/api/services/${encodeURIComponent(type)}/inspect?project=${encodeURIComponent(project)}`,
      { method: "POST", body: JSON.stringify({ action, params }) },
    ),
};

export function formatBytes(bytes: number): string {
  if (!bytes) return "0 B";
  const units = ["B", "KB", "MB", "GB"];
  let idx = 0;
  let value = bytes;
  while (value >= 1024 && idx < units.length - 1) {
    value /= 1024;
    idx++;
  }
  return `${value.toFixed(idx === 0 ? 0 : 1)} ${units[idx]}`;
}

export function formatSpeed(bytesPerSec: number): string {
  if (!bytesPerSec || bytesPerSec <= 0) return "0 B/s";
  return `${formatBytes(bytesPerSec)}/s`;
}

export function formatEta(seconds?: number): string {
  if (!seconds || seconds <= 0) return "";
  if (seconds < 60) return `${Math.ceil(seconds)}s`;
  const m = Math.floor(seconds / 60);
  const s = Math.ceil(seconds % 60);
  return s > 0 ? `${m}m ${s}s` : `${m}m`;
}
