import type { ServiceSnapshot } from "@/api/types";
import type { KafkaMessage, SnippetLang } from "./types";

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

export function msgRowId(m: KafkaMessage): string {
  return `${m.topic}:${m.partition}:${m.offset}`;
}

export function groupPillState(state: string): "running" | "stopped" | "error" | "neutral" {
  const s = state.toLowerCase();
  if (s === "stable") return "running";
  if (s === "dead") return "error";
  return "neutral";
}

export function buildKafkaSnippets(
  brokerAddr: string,
  sampleTopic: string,
): Record<SnippetLang, { label: string; code: string }> {
  return {
    kcat: {
      label: "Shell (kcat)",
      code: `# Produce messages\necho 'ord-1:{"event":"order.created","amount":99}' | kcat -P -b ${brokerAddr} -t ${sampleTopic} -K:\n\n# Consume from beginning\nkcat -C -b ${brokerAddr} -t ${sampleTopic} -o beginning -f 'P%p #%o key=%k value=%s\\n'`,
    },
    go: {
      label: "Go (segmentio/kafka-go)",
      code: `package main\n\nimport (\n\t"context"\n\t"fmt"\n\t"github.com/segmentio/kafka-go"\n)\n\nfunc main() {\n\tw := &kafka.Writer{\n\t\tAddr:                   kafka.TCP("${brokerAddr}"),\n\t\tTopic:                  "${sampleTopic}",\n\t\tBalancer:               &kafka.LeastBytes{},\n\t\tAllowAutoTopicCreation: true,\n\t}\n\tdefer w.Close()\n\t_ = w.WriteMessages(context.Background(), kafka.Message{\n\t\tKey:   []byte("ord-1"),\n\t\tValue: []byte(\`{"event":"order.created"}\`),\n\t})\n\n\tr := kafka.NewReader(kafka.ReaderConfig{\n\t\tBrokers:     []string{"${brokerAddr}"},\n\t\tGroupID:     "demo-group",\n\t\tTopic:       "${sampleTopic}",\n\t\tStartOffset: kafka.FirstOffset,\n\t})\n\tdefer r.Close()\n\tmsg, _ := r.ReadMessage(context.Background())\n\tfmt.Printf("P%d #%d %s=%s\\n", msg.Partition, msg.Offset, msg.Key, msg.Value)\n}`,
    },
    node: {
      label: "Node.js (kafkajs)",
      code: `import { Kafka } from "kafkajs";\n\nconst kafka = new Kafka({ clientId: "midbox-app", brokers: ["${brokerAddr}"] });\n\nconst producer = kafka.producer();\nawait producer.connect();\nawait producer.send({\n  topic: "${sampleTopic}",\n  messages: [{ key: "ord-1", value: JSON.stringify({ event: "order.created" }) }],\n});\nawait producer.disconnect();\n\nconst consumer = kafka.consumer({ groupId: "demo-group" });\nawait consumer.connect();\nawait consumer.subscribe({ topic: "${sampleTopic}", fromBeginning: true });\nawait consumer.run({\n  eachMessage: async ({ partition, message }) => {\n    console.log({ partition, offset: message.offset, value: message.value?.toString() });\n  },\n});`,
    },
    python: {
      label: "Python (kafka-python)",
      code: `from kafka import KafkaProducer, KafkaConsumer\nimport json\n\nproducer = KafkaProducer(\n    bootstrap_servers="${brokerAddr}",\n    value_serializer=lambda v: json.dumps(v).encode("utf-8"),\n)\nproducer.send("${sampleTopic}", key=b"ord-1", value={"event": "order.created"})\nproducer.flush()\n\nconsumer = KafkaConsumer(\n    "${sampleTopic}",\n    bootstrap_servers="${brokerAddr}",\n    group_id="demo-group",\n    auto_offset_reset="earliest",\n)\nfor msg in consumer:\n    print(f"P{msg.partition} #{msg.offset} {msg.key} -> {msg.value.decode()}")`,
    },
  };
}

export function buildKafkaRuntimeRows(
  service: ServiceSnapshot,
  brokerAddr: string,
): Array<{ key: string; value: string }> {
  const rows: Array<{ key: string; value: string }> = [
    { key: "protocol", value: service.meta.protocol },
    { key: "engine", value: service.meta.engine },
    { key: "bootstrap_servers", value: brokerAddr },
    { key: "data_dir", value: service.data_dir || "-" },
    { key: "uptime", value: formatDuration(service.metrics.uptime_seconds || 0) },
    { key: "connections", value: String(service.metrics.connections ?? 0) },
    { key: "total_ops", value: String(service.metrics.total_ops ?? 0) },
    { key: "error_count", value: String(service.metrics.error_count ?? 0) },
  ];
  for (const [k, v] of Object.entries(service.options ?? {})) {
    rows.push({ key: `option.${k}`, value: String(v) });
  }
  for (const [k, v] of Object.entries(service.metrics.extra ?? {})) {
    rows.push({
      key: `metric.${k}`,
      value: typeof v === "object" ? JSON.stringify(v) : String(v),
    });
  }
  return rows;
}
