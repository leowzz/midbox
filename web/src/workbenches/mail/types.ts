export interface MailAttachmentMeta {
  id: string;
  index: number;
  filename: string;
  content_type: string;
  size: number;
  inline: boolean;
  content_id?: string;
}

export interface MailMessageSummary {
  id: string;
  envelope_from: string;
  envelope_to: string[];
  from: string;
  to: string[];
  cc?: string[];
  subject: string;
  snippet: string;
  date: string;
  received_at: string;
  message_id?: string;
  size: number;
  read: boolean;
  has_html: boolean;
  has_text: boolean;
  attachment_count: number;
  attachments: MailAttachmentMeta[];
  otp_codes: string[];
  otp_code?: string;
}

export interface MailMessagesResult {
  messages: MailMessageSummary[];
  total: number;
  unread: number;
  matched: number;
  limit: number;
  offset: number;
}

export interface MailMessageDetail {
  id: string;
  envelope_from: string;
  envelope_to: string[];
  from: string;
  to: string[];
  cc?: string[];
  subject: string;
  date: string;
  received_at: string;
  message_id?: string;
  size: number;
  read: boolean;
  remote_addr?: string;
  helo?: string;
  headers: Record<string, string[]>;
  text_body: string;
  html_body: string;
  attachments: MailAttachmentMeta[];
  otp_codes: string[];
  otp_code?: string;
  raw: string;
}

export interface MailAttachmentDownload {
  message_id: string;
  id: string;
  index: number;
  filename: string;
  content_type: string;
  size: number;
  content_base64: string;
}

export interface MailStats {
  total_messages: number;
  unread_messages: number;
  storage_bytes: number;
  connections: number;
  total_ops: number;
  ops_per_sec: number;
  error_count: number;
  messages_received: number;
  uptime_seconds: number;
  host: string;
  port: number;
  auth_enabled: boolean;
  username: string;
  max_messages: number;
  max_size_mb: number;
  persist: boolean;
}

export type MailTab = "inbox" | "quickstart";
export type DetailSubTab = "html" | "text" | "headers" | "raw" | "attachments";
export type SnippetKind = "go" | "python" | "node" | "swaks";
