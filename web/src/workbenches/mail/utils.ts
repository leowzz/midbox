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

export function formatShortTime(iso?: string): string {
  if (!iso) return "";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "";
  const now = new Date();
  const sameDay =
    d.getFullYear() === now.getFullYear() &&
    d.getMonth() === now.getMonth() &&
    d.getDate() === now.getDate();
  if (sameDay) {
    return d.toLocaleTimeString(undefined, {
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    });
  }
  return d.toLocaleDateString(undefined, {
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  });
}

export function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  const m = Math.floor(seconds / 60);
  if (m < 60) return `${m}m ${Math.floor(seconds % 60)}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

export function triggerBlobDownload(
  bytes: Uint8Array<ArrayBuffer>,
  mimeType: string,
  filename: string,
) {
  const blob = new Blob([bytes], { type: mimeType || "application/octet-stream" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
  window.setTimeout(() => URL.revokeObjectURL(url), 1000);
}

export function base64ToUint8Array(b64: string): Uint8Array<ArrayBuffer> {
  const bin = atob(b64);
  const buf = new ArrayBuffer(bin.length);
  const arr = new Uint8Array(buf);
  for (let i = 0; i < bin.length; i++) {
    arr[i] = bin.charCodeAt(i);
  }
  return arr;
}

export function buildMailSnippets(opts: {
  smtpHost: string;
  smtpPort: number;
  authEnabled: boolean;
  authUsername: string;
  authPassword: string;
}): Record<SnippetKind, { label: string; code: string }> {
  const { smtpHost, smtpPort, authEnabled, authUsername, authPassword } = opts;
  const user = authUsername || "mailer";
  const pass = authPassword || "secret";
  return {
    go: {
      label: "Go (net/smtp)",
      code: authEnabled
        ? `package main

import (
	"log"
	"net/smtp"
)

func main() {
	auth := smtp.PlainAuth("", "${user}", "${pass}", "${smtpHost}")
	msg := []byte("From: app@midbox.local\\r\\n" +
		"To: dev@midbox.local\\r\\n" +
		"Subject: Verify your account\\r\\n\\r\\n" +
		"Your verification code is 482910.\\r\\n")
	if err := smtp.SendMail("${smtpHost}:${smtpPort}", auth, "app@midbox.local", []string{"dev@midbox.local"}, msg); err != nil {
		log.Fatal(err)
	}
}`
        : `package main

import (
	"log"
	"net/smtp"
)

func main() {
	msg := []byte("From: app@midbox.local\\r\\n" +
		"To: dev@midbox.local\\r\\n" +
		"Subject: Verify your account\\r\\n\\r\\n" +
		"Your verification code is 482910.\\r\\n")
	if err := smtp.SendMail("${smtpHost}:${smtpPort}", nil, "app@midbox.local", []string{"dev@midbox.local"}, msg); err != nil {
		log.Fatal(err)
	}
}`,
    },
    python: {
      label: "Python (smtplib)",
      code: `import smtplib
from email.message import EmailMessage

msg = EmailMessage()
msg["Subject"] = "Hello from Python"
msg["From"] = "app@midbox.local"
msg["To"] = "dev@midbox.local"
msg.set_content("Your one-time code is 482910.")
msg.add_alternative("<h2>Hello!</h2><p>Your code is <b>482910</b>.</p>", subtype="html")

with smtplib.SMTP("${smtpHost}", ${smtpPort}) as server:${
        authEnabled ? `\n    server.login("${user}", "${pass}")` : ""
      }
    server.send_message(msg)`,
    },
    node: {
      label: "Node (nodemailer)",
      code: `import nodemailer from "nodemailer";

const transporter = nodemailer.createTransport({
  host: "${smtpHost}",
  port: ${smtpPort},
  secure: false,${
    authEnabled ? `\n  auth: { user: "${user}", pass: "${pass}" },` : ""
  }
});

await transporter.sendMail({
  from: '"MidBox App" <app@midbox.local>',
  to: "dev@midbox.local",
  subject: "Your verification code is 482910",
  text: "Your verification code is 482910.",
  html: "<p>Your verification code is <strong>482910</strong>.</p>",
});`,
    },
    swaks: {
      label: "swaks CLI",
      code: authEnabled
        ? `swaks --server ${smtpHost}:${smtpPort} \\
  --auth PLAIN --auth-user "${user}" --auth-password "${pass}" \\
  --from app@midbox.local --to dev@midbox.local \\
  --header "Subject: Hello from swaks" \\
  --body "Your verification code is 482910."`
        : `swaks --server ${smtpHost}:${smtpPort} \\
  --from app@midbox.local --to dev@midbox.local \\
  --header "Subject: Hello from swaks" \\
  --body "Your verification code is 482910."`,
    },
  };
}
