export type LiveKitTab = "rooms" | "quickstart";

export interface LiveKitRuntimeResolved {
  engine: string;
  version: string;
  bin_dir: string;
  source: string;
  installed_at?: string;
}

export interface LiveKitRuntimeStatus {
  engine: string;
  version: string;
  resolved: LiveKitRuntimeResolved | null;
  installed: LiveKitRuntimeResolved[];
  supported_versions: string[];
  cache_dir: string;
}

export interface LiveKitOverview {
  running: boolean;
  version: string;
  runtime_source?: string;
  bin_dir?: string;
  host?: string;
  port?: number;
  ws_url?: string;
  http_url?: string;
  rtc_tcp_port: number;
  rtc_udp_port: number;
  node_ip: string;
  api_key: string;
  api_secret: string;
  rooms?: number;
  participants?: number;
  pid?: number;
  runtime_status?: LiveKitRuntimeStatus;
}

export interface LiveKitRoom {
  sid: string;
  name: string;
  empty_timeout: number;
  max_participants: number;
  creation_time: number;
  metadata: string;
  num_participants: number;
  num_publishers: number;
  active_recording: boolean;
}

export interface LiveKitParticipant {
  sid: string;
  identity: string;
  state: unknown;
  name: string;
  metadata: string;
  joined_at: number;
  version: number;
  is_publisher: boolean;
}

export interface MintedTokenResult {
  token: string;
  room: string;
  identity: string;
  name: string;
  ws_url: string;
  expires_at: string;
}
