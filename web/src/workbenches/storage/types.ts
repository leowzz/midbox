export interface S3BucketInfo {
  name: string;
  created_at: string;
  object_count: number;
  total_bytes: number;
  has_cors: boolean;
}

export interface S3Overview {
  endpoint: string;
  host: string;
  region: string;
  access_key: string;
  secret_key: string;
  require_auth: boolean;
  bucket_count: number;
  object_count: number;
  total_bytes: number;
  active_uploads: number;
  buckets: S3BucketInfo[];
}

export interface S3FolderEntry {
  prefix: string;
  name: string;
}

export interface S3ObjectEntry {
  key: string;
  name: string;
  size: number;
  etag: string;
  content_type: string;
  last_modified: string;
  storage_class: string;
  metadata?: Record<string, string>;
}

export interface S3ListObjectsResult {
  bucket: string;
  prefix: string;
  delimiter: string;
  folders: S3FolderEntry[];
  objects: S3ObjectEntry[];
  total_folders: number;
  total_objects: number;
  is_truncated: boolean;
  next_continuation_token?: string;
}

export interface S3ObjectDetail {
  bucket: string;
  key: string;
  size: number;
  etag: string;
  content_type: string;
  last_modified: string;
  storage_class: string;
  metadata?: Record<string, string>;
  preview_mode: "json" | "text" | "image" | "binary";
  preview_text: string;
  preview_base64: string;
  preview_bytes: number;
  truncated: boolean;
  presigned_url: string;
  s3_uri: string;
}

export interface S3PresignResult {
  url: string;
  method: string;
  bucket: string;
  key: string;
  expires_seconds: number;
  expires_at: string;
}

export interface MetaPair {
  id: number;
  key: string;
  value: string;
}

export type S3Tab = "objects" | "buckets" | "runtime";
export type SnippetKind = "aws" | "mc" | "go" | "python";
