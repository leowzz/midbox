export interface KafkaPartitionInfo {
  id: number;
  base_offset: number;
  next_offset: number;
  message_count: number;
  storage_bytes: number;
}

export interface KafkaTopicInfo {
  name: string;
  num_partitions: number;
  message_count: number;
  storage_bytes: number;
  created_at: string;
  partitions: KafkaPartitionInfo[];
}

export interface KafkaTopicsResult {
  topics: KafkaTopicInfo[];
  total_topics: number;
  total_messages: number;
}

export interface KafkaMessage {
  topic: string;
  partition: number;
  offset: number;
  timestamp: number;
  key: string;
  value: string;
  headers?: Record<string, string>;
  size_bytes: number;
}

export interface KafkaMessagesResult {
  topic: string;
  partition: number;
  seek: string;
  messages: KafkaMessage[];
}

export interface KafkaProduceResult {
  topic: string;
  partition: number;
  offset: number;
  timestamp: number;
}

export interface KafkaGroupMember {
  member_id: string;
  client_id: string;
  client_host: string;
  last_heartbeat: string;
}

export interface KafkaGroupOffset {
  topic: string;
  partition: number;
  committed_offset: number;
  log_start_offset: number;
  log_end_offset: number;
  lag: number;
  metadata?: string;
  committed_at: string;
}

export interface KafkaGroupInfo {
  group_id: string;
  state: string;
  protocol_type: string;
  protocol_name: string;
  generation_id: number;
  leader: string;
  member_count: number;
  members: KafkaGroupMember[];
  topics: string[];
  total_lag: number;
  offsets: KafkaGroupOffset[];
}

export interface KafkaGroupsResult {
  groups: KafkaGroupInfo[];
  total: number;
}

export interface QuickProduceLogEntry {
  id: string;
  time: string;
  topic: string;
  partition: number;
  offset: number;
  key: string;
  value: string;
}

export interface HeaderDraft {
  id: number;
  key: string;
  value: string;
}

export type StreamTab = "stream" | "groups" | "runtime";
export type SeekMode = "latest" | "earliest" | "offset";
export type SnippetLang = "kcat" | "go" | "node" | "python";
