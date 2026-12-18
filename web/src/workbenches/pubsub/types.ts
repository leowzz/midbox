export interface MqttStreamMessage {
  seq: number;
  ts: string;
  topic: string;
  qos: number;
  retain: boolean;
  client_id: string;
  payload: string;
  payload_b64: string;
  size: number;
  is_binary: boolean;
  content_type?: string;
}

export interface MqttMessagesResponse {
  messages: MqttStreamMessage[];
  last_seq: number;
  total_in_ring: number;
  topic_filter: string;
}

export interface MqttRetainedItem {
  topic: string;
  payload: string;
  payload_b64: string;
  size: number;
  is_binary: boolean;
  qos: number;
  client_id: string;
  updated_at: string;
  content_type?: string;
}

export interface MqttRetainedResponse {
  retained: MqttRetainedItem[];
  total: number;
}

export interface MqttClientSub {
  filter: string;
  qos: number;
  no_local?: boolean;
  retain_as_published?: boolean;
  retain_handling?: number;
}

export interface MqttClientInfo {
  client_id: string;
  connected: boolean;
  protocol_version: string;
  remote_addr: string;
  transport: string;
  keep_alive: number;
  clean_start: boolean;
  username?: string;
  connected_at?: string;
  connected_seconds: number;
  last_active: string;
  subscriptions: MqttClientSub[];
  subscription_count: number;
  offline_queue_len: number;
}

export interface MqttClientsResponse {
  clients: MqttClientInfo[];
  connected: number;
  total: number;
}

export interface MqttTopicSummary {
  topic: string;
  msg_count: number;
  last_ts: string;
  last_qos: number;
  last_size: number;
  retained: boolean;
  subscribers: number;
}

export interface MqttTopicsResponse {
  topics: MqttTopicSummary[];
  total: number;
}

export interface MqttPublishResponse {
  status: string;
  seq: number;
  topic: string;
  qos: number;
  retain: boolean;
  size: number;
  matched_subscribers: number;
}

export interface MqttSeedResponse {
  status: string;
  published: number;
  retained_count: number;
}

export interface PublishHistoryEntry {
  id: number;
  ts: string;
  topic: string;
  qos: number;
  retain: boolean;
  payload: string;
  matched: number;
}

export interface PublishPreset {
  topic: string;
  payload: string;
  qos: number;
  retain: boolean;
}

export type WorkbenchTab = "stream" | "retained" | "clients" | "runtime";
export type SnippetLang = "mosquitto" | "mqttjs" | "go" | "python";
