import { useState } from "react";
import { Check, Copy } from "lucide-react";
import { IconButton } from "@/components/ui";
import { useScopedT } from "@/i18n";

const labels = {
  zh: { copy: "复制命令", copied: "已复制", cliCopyFailed: "复制失败，请手动选中命令。" },
  en: { copy: "Copy command", copied: "Copied", cliCopyFailed: "Copy failed. Select the command manually." },
};

export function CopyCommand({ title, command }: { title: string; command: string }) {
  const t = useScopedT(labels);
  const [status, setStatus] = useState<"copy" | "copied" | "cliCopyFailed">("copy");
  async function copy() {
    try {
      await navigator.clipboard.writeText(command);
      setStatus("copied");
    } catch {
      setStatus("cliCopyFailed");
    }
  }
  return (
    <div className="mt-5">
      <h3 className="m-0 mb-2 text-[12.5px] font-semibold text-ink">{title}</h3>
      <div className="flex items-start gap-2 rounded-[7px] border border-line bg-subtle p-2.5">
        <code className="flex-1 min-w-0 text-ink text-[12px] leading-5 [overflow-wrap:anywhere] select-all">
          {command}
        </code>
        <IconButton subtle title={t(status)} aria-label={t(status)} onClick={() => void copy()}>
          {status === "copied" ? <Check className="size-3.5 text-ok" /> : <Copy className="size-3.5" />}
        </IconButton>
      </div>
      <div role="status" className={status === "cliCopyFailed" ? "text-err mt-1 text-xs" : "sr-only"}>
        {status !== "copy" && t(status)}
      </div>
    </div>
  );
}
