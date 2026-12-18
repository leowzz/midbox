import type { BindingInfo, ExchangeInfo, QueueInfo, SnippetLang } from "./types";

export function formatExchangeName(name: string, defaultLabel: string): string {
  return name === "" ? defaultLabel : name;
}

export function sampleRoutingKeyForPattern(pattern: string): string {
  const trimmed = pattern.trim();
  if (!trimmed) return "";
  return trimmed
    .split(".")
    .map((seg, idx) => {
      if (seg === "#") return idx === 0 ? "demo.event" : "sample";
      if (seg === "*") return idx === 0 ? "demo" : "us";
      return seg;
    })
    .join(".");
}

export function pickDefaultPublishTarget(
  exchanges: ExchangeInfo[],
  queues: QueueInfo[],
  bindings: BindingInfo[],
): { exchange: string; routingKey: string } {
  const isDlx = (name: string) => /(^|[._-])(dlx|dlq|dead)/i.test(name);
  const nonDlxBinding = bindings.find((b) => b.exchange !== "" && !isDlx(b.exchange));
  if (nonDlxBinding) {
    return {
      exchange: nonDlxBinding.exchange,
      routingKey: sampleRoutingKeyForPattern(nonDlxBinding.routing_key),
    };
  }
  const anyBinding = bindings.find((b) => b.exchange !== "");
  if (anyBinding) {
    return {
      exchange: anyBinding.exchange,
      routingKey: sampleRoutingKeyForPattern(anyBinding.routing_key),
    };
  }
  if (queues.length > 0) {
    return { exchange: "", routingKey: queues[0].name };
  }
  const nonDlxCustom = exchanges.find((e) => !e.built_in && !isDlx(e.name));
  if (nonDlxCustom) {
    return { exchange: nonDlxCustom.name, routingKey: "demo.event" };
  }
  return { exchange: "", routingKey: "" };
}

export function suggestRoutingKeyForExchange(
  exchangeName: string,
  queues: QueueInfo[],
  bindings: BindingInfo[],
): string {
  if (exchangeName === "") {
    return queues[0]?.name || "";
  }
  const matchingBinding = bindings.find((b) => b.exchange === exchangeName);
  if (matchingBinding) {
    return sampleRoutingKeyForPattern(matchingBinding.routing_key);
  }
  return "";
}

export function formatClock(tsMs: number): string {
  const d = new Date(tsMs);
  if (Number.isNaN(d.getTime())) return "--:--:--";
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  const ss = String(d.getSeconds()).padStart(2, "0");
  const ms = String(d.getMilliseconds()).padStart(3, "0");
  return `${hh}:${mm}:${ss}.${ms}`;
}

export function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  const m = Math.floor(seconds / 60);
  if (m < 60) return `${m}m ${Math.floor(seconds % 60)}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

export function buildClientSnippets(
  amqpUrl: string,
  sampleQueue: string,
  host: string,
  port: number,
  vhost: string,
): Record<SnippetLang, { label: string; code: string }> {
  return {
    go: {
      label: "Go (rabbitmq/amqp091-go)",
      code: `package main

import (
\t"context"
\t"fmt"
\tamqp "github.com/rabbitmq/amqp091-go"
)

func main() {
\tconn, err := amqp.Dial("${amqpUrl}")
\tif err != nil {
\t\tpanic(err)
\t}
\tdefer conn.Close()

\tch, _ := conn.Channel()
\tdefer ch.Close()

\tq, _ := ch.QueueDeclare("${sampleQueue}", true, false, false, false, nil)
\t_ = ch.PublishWithContext(context.Background(), "", q.Name, false, false, amqp.Publishing{
\t\tContentType:  "application/json",
\t\tDeliveryMode: amqp.Persistent,
\t\tBody:         []byte(\`{"order_id":"ORD-1001"}\`),
\t})

\tmsgs, _ := ch.Consume(q.Name, "", false, false, false, false, nil)
\tfor d := range msgs {
\t\tfmt.Printf("received: %s\\n", d.Body)
\t\t_ = d.Ack(false)
\t\tbreak
\t}
}`,
    },
    python: {
      label: "Python (pika)",
      code: `import json, pika

params = pika.URLParameters("${amqpUrl}")
conn = pika.BlockingConnection(params)
ch = conn.channel()

ch.queue_declare(queue="${sampleQueue}", durable=True)
ch.basic_publish(
    exchange="",
    routing_key="${sampleQueue}",
    body=json.dumps({"order_id": "ORD-1001"}),
    properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
)

method, props, body = ch.basic_get("${sampleQueue}", auto_ack=False)
if method:
    print("received:", body.decode())
    ch.basic_ack(method.delivery_tag)
conn.close()`,
    },
    node: {
      label: "Node.js (amqplib)",
      code: `import amqp from "amqplib";

const conn = await amqp.connect("${amqpUrl}");
const ch = await conn.createConfirmChannel();

await ch.assertQueue("${sampleQueue}", { durable: true });
ch.sendToQueue(
  "${sampleQueue}",
  Buffer.from(JSON.stringify({ order_id: "ORD-1001" })),
  { persistent: true, contentType: "application/json" }
);
await ch.waitForConfirms();

await ch.consume("${sampleQueue}", (msg) => {
  if (!msg) return;
  console.log("received:", msg.content.toString());
  ch.ack(msg);
});`,
    },
    spring: {
      label: "Spring AMQP (application.yml)",
      code: `spring:
  rabbitmq:
    host: ${host}
    port: ${port}
    virtual-host: "${vhost}"
    # Any existing username/password in your dev config is accepted and ignored.

# Java usage:
# rabbitTemplate.convertAndSend("orders.topic", "order.created.us", payload);`,
    },
  };
}
