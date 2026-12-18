import type { SnippetKind } from "./types";

export function formatTimestamp(iso?: string): string {
  if (!iso) return "-";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString(undefined, {
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

export function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  const m = Math.floor(seconds / 60);
  if (m < 60) return `${m}m ${Math.floor(seconds % 60)}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

export function shortMime(ct: string): string {
  if (!ct) return "binary";
  const base = ct.split(";")[0].trim().toLowerCase();
  if (base === "application/json") return "json";
  if (base === "application/octet-stream") return "binary";
  if (base === "application/x-ndjson") return "ndjson";
  if (base === "image/svg+xml") return "svg";
  const parts = base.split("/");
  return parts[1] || base;
}

export function inferMimeFromName(name: string): string {
  const lower = name.toLowerCase();
  if (lower.endsWith(".json")) return "application/json";
  if (lower.endsWith(".ndjson") || lower.endsWith(".jsonl")) return "application/x-ndjson";
  if (lower.endsWith(".yaml") || lower.endsWith(".yml")) return "text/yaml";
  if (lower.endsWith(".md")) return "text/markdown";
  if (lower.endsWith(".txt") || lower.endsWith(".log")) return "text/plain";
  if (lower.endsWith(".csv")) return "text/csv";
  if (lower.endsWith(".xml")) return "application/xml";
  if (lower.endsWith(".html")) return "text/html";
  if (lower.endsWith(".css")) return "text/css";
  if (lower.endsWith(".js")) return "application/javascript";
  if (lower.endsWith(".svg")) return "image/svg+xml";
  if (lower.endsWith(".png")) return "image/png";
  if (lower.endsWith(".jpg") || lower.endsWith(".jpeg")) return "image/jpeg";
  if (lower.endsWith(".webp")) return "image/webp";
  if (lower.endsWith(".gif")) return "image/gif";
  return "application/octet-stream";
}

export function readFileAsBase64(file: File, fallbackErr = "Failed to read file"): Promise<string> {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => {
      const result = typeof reader.result === "string" ? reader.result : "";
      const commaIdx = result.indexOf(",");
      resolve(commaIdx >= 0 ? result.slice(commaIdx + 1) : result);
    };
    reader.onerror = () => reject(reader.error ?? new Error(fallbackErr));
    reader.readAsDataURL(file);
  });
}

export function buildS3Snippets(params: {
  endpoint: string;
  region: string;
  accessKey: string;
  secretKey: string;
  sampleBucket: string;
}): Record<SnippetKind, { label: string; code: string }> {
  const { endpoint, region, accessKey, secretKey, sampleBucket } = params;
  return {
    aws: {
      label: "AWS CLI",
      code: `export AWS_ACCESS_KEY_ID=${accessKey}
export AWS_SECRET_ACCESS_KEY=${secretKey}
export AWS_DEFAULT_REGION=${region}

# List buckets & objects
aws --endpoint-url ${endpoint} s3 ls
aws --endpoint-url ${endpoint} s3 mb s3://${sampleBucket}
aws --endpoint-url ${endpoint} s3 cp ./README.md s3://${sampleBucket}/README.md
aws --endpoint-url ${endpoint} s3 ls s3://${sampleBucket}/ --recursive`,
    },
    mc: {
      label: "MinIO mc",
      code: `mc alias set midbox ${endpoint} ${accessKey} ${secretKey}
mc ls midbox
mc mb midbox/${sampleBucket}
mc cp ./README.md midbox/${sampleBucket}/README.md`,
    },
    go: {
      label: "Go (aws-sdk-go-v2)",
      code: `cfg, err := config.LoadDefaultConfig(ctx,
    config.WithRegion("${region}"),
    config.WithCredentialsProvider(
        credentials.NewStaticCredentialsProvider("${accessKey}", "${secretKey}", ""),
    ),
)
client := s3.NewFromConfig(cfg, func(o *s3.Options) {
    o.BaseEndpoint = aws.String("${endpoint}")
    o.UsePathStyle = true
})
out, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
    Bucket: aws.String("${sampleBucket}"),
})`,
    },
    python: {
      label: "Python (boto3)",
      code: `import boto3
from botocore.config import Config

s3 = boto3.client(
    "s3",
    endpoint_url="${endpoint}",
    aws_access_key_id="${accessKey}",
    aws_secret_access_key="${secretKey}",
    region_name="${region}",
    config=Config(signature_version="s3v4"),
)

print(s3.list_buckets()["Buckets"])
s3.put_object(Bucket="${sampleBucket}", Key="hello.txt", Body=b"hello midbox")`,
    },
  };
}
