export interface NatsHistoryMessage {
  seq: number;
  ts: string;
  subject: string;
  reply_to?: string;
  headers?: Record<string, string>;
  status?: string;
  payload: string;
  payload_b64: string;
  size: number;
  is_binary: boolean;
  client_id?: number;
  client_name: string;
}

export interface NatsMessagesResponse {
  messages: NatsHistoryMessage[];
  last_seq: number;
  total_in_ring: number;
  subject_filter: string;
}

export interface NatsSubjectSummary {
  subject: string;
  msg_count: number;
  last_ts: string;
  last_size: number;
  subscribers: number;
}

export interface NatsSubjectsResponse {
  subjects: NatsSubjectSummary[];
  total: number;
}

export interface NatsSubscriptionView {
  subject: string;
  queue_group: string;
  sid: string;
  client_id: number;
  client_name: string;
  delivered_count: number;
  max_msgs?: number;
}

export interface NatsSubscriptionsResponse {
  subscriptions: NatsSubscriptionView[];
  total: number;
}

export interface NatsClientView {
  id: number;
  name: string;
  lang: string;
  version: string;
  remote_addr: string;
  headers: boolean;
  echo: boolean;
  no_responders: boolean;
  verbose: boolean;
  pedantic: boolean;
  subs: number;
  in_msgs: number;
  out_msgs: number;
  in_bytes: number;
  out_bytes: number;
  connected_at: string;
  connected_seconds: number;
  subscriptions: NatsSubscriptionView[];
}

export interface NatsClientsResponse {
  clients: NatsClientView[];
  connected: number;
  total: number;
}

export interface NatsPublishResponse {
  status: string;
  seq: number;
  subject: string;
  reply_to?: string;
  size: number;
  headers_count: number;
  matched_subscribers: number;
}

export interface NatsRequestResponse {
  status: "ok" | "no_responders" | "timeout";
  subject: string;
  reply_subject: string;
  headers?: Record<string, string>;
  header_status?: string;
  payload: string;
  payload_b64: string;
  size: number;
  is_binary: boolean;
  latency_ms: number;
  error?: string;
}

export interface NatsSeedResponse {
  status: string;
  published: number;
  ring_size: number;
}

export interface HeaderPair {
  id: number;
  key: string;
  value: string;
}

export interface PublishHistoryEntry {
  id: number;
  ts: string;
  subject: string;
  replyTo?: string;
  headersCount: number;
  payload: string;
  matched: number;
}

export interface PublishPreset {
  subject: string;
  replyTo?: string;
  headers?: Record<string, string>;
  payload: string;
}

export interface PublishPresetEvent {
  seq: number;
  preset: PublishPreset;
}

export type WorkbenchTab = "stream" | "subscriptions" | "clients" | "quickstart";
export type SnippetLang = "cli" | "go" | "python" | "js";
