import type { LucideIcon } from "lucide-react";
import {
  Activity,
  Box,
  Cpu,
  Database,
  FileCode2,
  FileJson2,
  HardDrive,
  Layers,
  Mail,
  Radio,
  Repeat2,
  Search,
  Send,
  Waves,
  Webhook,
  Zap,
} from "lucide-react";

export interface EngineVisual {
  shortCode: string;
  navLabel?: string;
  colorVar: string;
  icon: LucideIcon;
  primitiveLabel: string;
}

const ENGINE_VISUALS: Record<string, EngineVisual> = {
  redis: {
    shortCode: "RD",
    colorVar: "var(--engine-redis)",
    icon: Zap,
    primitiveLabel: "SplitBrowser + Dock",
  },
  postgres: {
    shortCode: "PG",
    colorVar: "var(--engine-postgres)",
    icon: Database,
    primitiveLabel: "QueryStudio + SplitBrowser",
  },
  sql: {
    shortCode: "SQ",
    colorVar: "var(--engine-postgres)",
    icon: Database,
    primitiveLabel: "QueryStudio + SplitBrowser",
  },
  mysql: {
    shortCode: "MY",
    colorVar: "var(--engine-mysql)",
    icon: Database,
    primitiveLabel: "QueryStudio + SplitBrowser",
  },
  kafka: {
    shortCode: "KF",
    colorVar: "var(--engine-kafka)",
    icon: Waves,
    primitiveLabel: "LiveStreamDeck + ResourceTable",
  },
  mqtt: {
    shortCode: "MQ",
    colorVar: "var(--engine-mqtt)",
    icon: Radio,
    primitiveLabel: "LiveStreamDeck + ResourceTable",
  },
  es: {
    shortCode: "ES",
    colorVar: "var(--engine-es)",
    icon: Search,
    primitiveLabel: "QueryStudio + ResourceTable",
  },
  mongo: {
    shortCode: "MG",
    colorVar: "var(--engine-mongo)",
    icon: FileJson2,
    primitiveLabel: "SplitBrowser + QueryStudio",
  },
  s3: {
    shortCode: "S3",
    colorVar: "var(--engine-s3)",
    icon: HardDrive,
    primitiveLabel: "SplitBrowser",
  },
  smtp: {
    shortCode: "SM",
    navLabel: "SMTP Mail",
    colorVar: "var(--engine-smtp)",
    icon: Mail,
    primitiveLabel: "SplitBrowser + MailViewer",
  },
  webhook: {
    shortCode: "WH",
    navLabel: "Webhook",
    colorVar: "var(--engine-webhook)",
    icon: Webhook,
    primitiveLabel: "SplitBrowser + Rules + Replay",
  },
  llmproxy: {
    shortCode: "LP",
    navLabel: "LLM Proxy",
    colorVar: "var(--engine-llmproxy)",
    icon: Repeat2,
    primitiveLabel: "SplitBrowser + Cassettes + Replay",
  },
  livekit: {
    shortCode: "LK",
    navLabel: "LiveKit",
    colorVar: "var(--engine-livekit)",
    icon: Radio,
    primitiveLabel: "Managed Native SFU + Rooms",
  },
  rabbitmq: {
    shortCode: "RM",
    navLabel: "RabbitMQ",
    colorVar: "var(--engine-rabbitmq)",
    icon: Layers,
    primitiveLabel: "ResourceTable + LiveStreamDeck",
  },
  nats: {
    shortCode: "NT",
    navLabel: "NATS Core",
    colorVar: "var(--engine-nats)",
    icon: Send,
    primitiveLabel: "LiveStreamDeck + ResourceTable",
  },
  nacos: {
    shortCode: "NC",
    navLabel: "Nacos",
    colorVar: "var(--engine-nacos)",
    icon: FileCode2,
    primitiveLabel: "SplitBrowser + ResourceTable",
  },
  otlp: {
    shortCode: "OT",
    navLabel: "OTLP",
    colorVar: "var(--engine-otlp)",
    icon: Activity,
    primitiveLabel: "Waterfall + SplitBrowser",
  },
  vector: {
    shortCode: "VC",
    colorVar: "var(--engine-vector)",
    icon: Cpu,
    primitiveLabel: "SplitBrowser + QueryStudio",
  },
};

export function getEngineVisual(type: string): EngineVisual {
  const key = type.toLowerCase();
  if (ENGINE_VISUALS[key]) return ENGINE_VISUALS[key];
  return {
    shortCode: key.slice(0, 2).toUpperCase() || "SV",
    colorVar: "var(--engine-default)",
    icon: Box,
    primitiveLabel: "WorkbenchShell",
  };
}
