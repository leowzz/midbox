export interface RabbitOverview {
  exchanges: number;
  queues: number;
  bindings: number;
  connections: number;
  consumers: number;
  ready: number;
  unacked: number;
  total_messages: number;
  storage_bytes: number;
  published_total: number;
  delivered_total: number;
  acked_total: number;
  nacked_total: number;
  dlx_total: number;
  vhost: string;
  username: string;
  auth_enabled: boolean;
  amqp_url: string;
  uptime_seconds: number;
}

export interface ExchangeInfo {
  name: string;
  type: string;
  durable: boolean;
  auto_delete: boolean;
  internal: boolean;
  built_in: boolean;
  bindings: number;
  arguments?: Record<string, unknown>;
}

export interface QueueInfo {
  name: string;
  durable: boolean;
  exclusive: boolean;
  auto_delete: boolean;
  ready: number;
  unacked: number;
  total: number;
  consumers: number;
  dlx?: string;
  dlx_routing_key?: string;
  message_ttl_ms?: number;
  arguments?: Record<string, unknown>;
}

export interface BindingInfo {
  exchange: string;
  queue: string;
  routing_key: string;
  arguments?: Record<string, unknown>;
}

export interface BasicProperties {
  content_type?: string;
  content_encoding?: string;
  headers?: Record<string, unknown>;
  delivery_mode?: number;
  priority?: number;
  correlation_id?: string;
  reply_to?: string;
  expiration?: string;
  message_id?: string;
  timestamp?: number;
  type?: string;
  user_id?: string;
  app_id?: string;
}

export interface PeekMessage {
  id: number;
  exchange: string;
  routing_key: string;
  payload: string;
  payload_b64: string;
  size: number;
  is_binary: boolean;
  redelivered: boolean;
  enqueued_at: number;
  expires_at?: number;
  properties: BasicProperties;
}

export interface ActivityEvent {
  seq: number;
  timestamp: number;
  event: string;
  exchange: string;
  routing_key: string;
  queue?: string;
  payload: string;
  size: number;
  is_binary: boolean;
  content_type?: string;
  delivery_mode?: number;
  headers?: Record<string, unknown>;
  client?: string;
}

export interface ConnectionInfo {
  id: number;
  remote_addr: string;
  username: string;
  vhost: string;
  client_product?: string;
  channels: number;
  consumers: number;
  heartbeat_sec: number;
  connected_at: string;
}

export interface HeaderDraft {
  id: number;
  key: string;
  value: string;
}

export interface QuickPublishLog {
  id: string;
  time: string;
  exchange: string;
  routingKey: string;
  routed: number;
  payload: string;
}

export type AmqpTab = "queues" | "exchanges" | "publish" | "quickstart";
export type SnippetLang = "go" | "python" | "node" | "spring";
export type ExchangeType = "direct" | "fanout" | "topic" | "headers";
