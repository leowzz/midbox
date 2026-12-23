export type NacosTab = "configs" | "services" | "namespaces" | "quickstart";

export interface NacosOverview {
  host: string;
  port: number;
  grpc_port: number;
  grpc_addr?: string;
  data_dir: string;
  configs_dir: string;
  persist: boolean;
  namespaces_count: number;
  configs_count: number;
  services_count: number;
  instances_count: number;
  healthy_instances: number;
  active_long_polls: number;
  grpc_connections: number;
  storage_bytes: number;
}

export interface NacosNamespace {
  namespace: string;
  namespaceShowName: string;
  namespaceDesc: string;
  quota: number;
  type: number;
  config_count: number;
  service_count: number;
  created_at?: string;
  updated_at?: string;
}

export interface NacosConfigSummary {
  id: number;
  tenant: string;
  group: string;
  data_id: string;
  md5: string;
  type: string;
  desc?: string;
  app_name?: string;
  tags?: string;
  size_bytes: number;
  rel_file?: string;
  revisions: number;
  created_at: string;
  updated_at: string;
}

export interface NacosConfigItem {
  id: number;
  tenant: string;
  group: string;
  data_id: string;
  content: string;
  md5: string;
  type: string;
  desc?: string;
  app_name?: string;
  tags?: string;
  rel_file?: string;
  created_at: string;
  updated_at: string;
}

export interface NacosConfigHistory {
  id: number;
  tenant: string;
  group: string;
  data_id: string;
  content: string;
  md5: string;
  type: string;
  desc?: string;
  app_name?: string;
  tags?: string;
  op_type: "I" | "U" | "D" | string;
  src_user?: string;
  src_ip?: string;
  created_at: string;
  updated_at: string;
}

export interface NacosConfigDetail {
  config: NacosConfigItem;
  file_path: string;
  history_count: number;
  history: NacosConfigHistory[];
}

export interface NacosInstance {
  instanceId: string;
  ip: string;
  port: number;
  weight: number;
  healthy: boolean;
  enabled: boolean;
  ephemeral: boolean;
  clusterName: string;
  serviceName: string;
  groupName?: string;
  namespaceId?: string;
  metadata?: Record<string, string>;
  lastBeat: number;
}

export interface NacosServiceSummary {
  namespace_id: string;
  group_name: string;
  service_name: string;
  protect_threshold: number;
  cluster_count: number;
  instance_count: number;
  healthy_instance_count: number;
  ephemeral_count: number;
  persistent_count: number;
  metadata?: Record<string, string>;
  updated_at: string;
}

export interface NacosServiceDetail {
  service: {
    namespace_id: string;
    group_name: string;
    service_name: string;
    protect_threshold: number;
    metadata?: Record<string, string>;
  };
  instances: NacosInstance[];
}

export function configItemId(group: string, dataId: string): string {
  return `${group}\u0000${dataId}`;
}

export function parseConfigItemId(id: string): { group: string; dataId: string } {
  const idx = id.indexOf("\u0000");
  if (idx < 0) return { group: "DEFAULT_GROUP", dataId: id };
  return { group: id.slice(0, idx), dataId: id.slice(idx + 1) };
}
