import type { LocaleMessages } from "../index";

export const dashboardRuntimeMessages = {
  zh: {
    "metric.memory": "内存",
    "metric.cpu": "CPU",
    "col.memory": "内存 (RSS)",
    "col.cpu": "CPU",
    "kpi.managedLine": "+ 托管进程 {mem} · CPU {cpu} · {procs} 进程",
    "chart.managedMemory": "托管进程内存 (RSS)",
    "chart.managedMeta": "CPU {cpu} · {procs} 进程",
    "table.procsShort": "{count} 进程",
  },
  en: {
    "metric.memory": "Memory",
    "metric.cpu": "CPU",
    "col.memory": "Memory (RSS)",
    "col.cpu": "CPU",
    "kpi.managedLine": "+ Managed {mem} · CPU {cpu} · {procs} procs",
    "chart.managedMemory": "Managed Runtime Memory (RSS)",
    "chart.managedMeta": "CPU {cpu} · {procs} procs",
    "table.procsShort": "{count}p",
  },
} satisfies LocaleMessages;
