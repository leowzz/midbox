import { formatBytes } from "@/api/client";
import type { SnippetLang } from "./types";

export function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  const m = Math.floor(seconds / 60);
  if (m < 60) return `${m}m ${Math.floor(seconds % 60)}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

export function formatClock(iso: string): string {
  if (!iso) return "-";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleTimeString([], {
    hour12: false,
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

export function formatHexDump(
  b64: string,
  fallbackText: string,
  emptyLabel = "(empty payload · 0 bytes)",
): string {
  let bytes: Uint8Array;
  try {
    const raw = atob(b64 || "");
    bytes = new Uint8Array(raw.length);
    for (let i = 0; i < raw.length; i++) {
      bytes[i] = raw.charCodeAt(i);
    }
  } catch {
    bytes = new TextEncoder().encode(fallbackText || "");
  }
  if (bytes.length === 0) return emptyLabel;

  const lines: string[] = [];
  for (let offset = 0; offset < bytes.length; offset += 16) {
    const slice = bytes.subarray(offset, offset + 16);
    const hexParts: string[] = [];
    const asciiParts: string[] = [];
    for (let i = 0; i < 16; i++) {
      if (i < slice.length) {
        const b = slice[i];
        hexParts.push(b.toString(16).padStart(2, "0"));
        asciiParts.push(b >= 32 && b <= 126 ? String.fromCharCode(b) : ".");
      } else {
        hexParts.push("  ");
      }
    }
    const addr = offset.toString(16).padStart(4, "0");
    lines.push(
      `${addr}  ${hexParts.slice(0, 8).join(" ")}  ${hexParts.slice(8).join(" ")}  |${asciiParts.join("")}|`,
    );
  }
  return lines.join("\n");
}

export function compactPreview(
  payload: string,
  isBinary: boolean,
  size: number,
  formatBinary: (size: string) => string,
  emptyLabel: string,
): string {
  if (isBinary) return formatBinary(formatBytes(size));
  const clean = payload.replace(/\s+/g, " ").trim();
  if (!clean) return emptyLabel;
  return clean.length > 140 ? `${clean.slice(0, 140)}…` : clean;
}

export function buildMqttSnippet(
  lang: SnippetLang,
  host: string,
  port: number,
  configuredUser: string,
): string {
  const authCliFlags = configuredUser ? ` -u ${configuredUser} -P '<password>'` : "";
  const authOptsJs = configuredUser
    ? `,\n  username: "${configuredUser}",\n  password: "<password>"`
    : "";
  const authOptsPy = configuredUser
    ? `client.username_pw_set("${configuredUser}", "<password>")\n`
    : "";
  const authOptsGo = configuredUser
    ? `\topts.SetUsername("${configuredUser}")\n\topts.SetPassword("<password>")\n`
    : "";

  switch (lang) {
    case "mosquitto":
      return `# Subscribe to all factory telemetry (wildcards + and #)
mosquitto_sub -h ${host} -p ${port}${authCliFlags} -t 'factory/+/temp' -v

# Publish a retained JSON sensor reading (QoS 1)
mosquitto_pub -h ${host} -p ${port}${authCliFlags} -t 'factory/line-a/temp' -q 1 -r \\
  -m '{"sensor":"T-104","celsius":68.4}'

# MQTT 5.0 shared subscription worker pool
mosquitto_sub -V mqttv5 -h ${host} -p ${port}${authCliFlags} -t '$share/workers/jobs/+' -v`;

    case "mqttjs":
      return `import mqtt from "mqtt";

// Native TCP (Node.js) or Browser WebSocket on the same port:
// TCP: mqtt://${host}:${port}
// WS:  ws://${host}:${port}/mqtt
const client = mqtt.connect("ws://${host}:${port}/mqtt", {
  protocolVersion: 5,
  clientId: "web-studio-" + Math.random().toString(16).slice(2, 8)${authOptsJs}
});

client.on("connect", () => {
  client.subscribe("factory/#", { qos: 1 });
  client.publish("factory/line-a/temp", JSON.stringify({ celsius: 69.2 }), { qos: 1, retain: true });
});

client.on("message", (topic, payload) => {
  console.log(topic, payload.toString());
});`;

    case "go":
      return `package main

import (
\t"fmt"
\tmqtt "github.com/eclipse/paho.mqtt.golang"
)

func main() {
\topts := mqtt.NewClientOptions().
\t\tAddBroker("tcp://${host}:${port}").
\t\tSetClientID("go-worker-1")
${authOptsGo}\tclient := mqtt.NewClient(opts)
\tif token := client.Connect(); token.Wait() && token.Error() != nil {
\t\tpanic(token.Error())
\t}
\tdefer client.Disconnect(250)

\tclient.Subscribe("factory/+/temp", 1, func(_ mqtt.Client, msg mqtt.Message) {
\t\tfmt.Printf("%s -> %s\\n", msg.Topic(), msg.Payload())
\t})
\tclient.Publish("factory/line-a/temp", 1, true, \`{"celsius":68.5}\`).Wait()
}`;

    case "python":
      return `import json
import paho.mqtt.client as mqtt

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="py-sensor-1", protocol=mqtt.MQTTv5)
${authOptsPy}client.connect("${host}", ${port}, keepalive=60)
client.subscribe("factory/+/temp", qos=1)
client.publish("factory/line-a/temp", json.dumps({"celsius": 68.4}), qos=1, retain=True)
client.loop_forever()`;
  }
}
