import { useEffect, useRef, useState } from "react";
import { Button } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { mongoMessages } from "@/i18n/workbenches/mongo";
import {
  DEFAULT_CMD_HISTORY,
  type CmdLogEntry,
  type MongoCommandResult,
  type MongoInspectFn,
} from "./types";

interface UseMongoCommandDockOptions {
  activeDb: string;
  inspect: MongoInspectFn;
  onToast: (message: string, isError?: boolean) => void;
  onAfterCommand: () => Promise<void>;
}

export function useMongoCommandDock({
  activeDb,
  inspect,
  onToast,
  onAfterCommand,
}: UseMongoCommandDockOptions) {
  const { t } = useI18n();
  const wt = useScopedT(mongoMessages);

  const [dockOpen, setDockOpen] = useState(false);
  const [cmdInput, setCmdInput] = useState('{"ping": 1}');
  const [cmdLog, setCmdLog] = useState<CmdLogEntry[]>([]);
  const [cmdHistory, setCmdHistory] = useState<string[]>(DEFAULT_CMD_HISTORY);
  const [histIdx, setHistIdx] = useState(-1);
  const cmdOutRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (cmdOutRef.current) {
      cmdOutRef.current.scrollTop = cmdOutRef.current.scrollHeight;
    }
  }, [cmdLog, dockOpen]);

  const handleRunDockCommand = async (e: React.FormEvent) => {
    e.preventDefault();
    const raw = cmdInput.trim();
    if (!raw) return;
    setCmdHistory((prev) => [...prev.slice(-40), raw]);
    setHistIdx(-1);
    setDockOpen(true);
    try {
      try {
        const parsed = JSON.parse(raw);
        if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
          throw new Error(wt("err.cmdJsonObject"));
        }
      } catch (parseErr) {
        if (/^(db\.|show\s+|use\s+)/i.test(raw)) {
          throw new Error(wt("err.cmdMongoshHint"));
        }
        throw new Error(
          wt("err.cmdInvalidJson", {
            reason: parseErr instanceof Error ? parseErr.message : String(parseErr),
          }),
        );
      }
      const res = await inspect<MongoCommandResult>("command", { command: raw });
      setCmdLog((prev) => [
        ...prev.slice(-40),
        {
          id: Date.now() + Math.random(),
          db: activeDb,
          cmd: raw,
          reply: JSON.stringify(res.reply, null, 2),
          ok: res.ok,
          elapsedUs: res.elapsed_us,
        },
      ]);
      await onAfterCommand();
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      setCmdLog((prev) => [
        ...prev.slice(-40),
        {
          id: Date.now() + Math.random(),
          db: activeDb,
          cmd: raw,
          reply: msg,
          ok: false,
          elapsedUs: 0,
        },
      ]);
      onToast(msg, true);
    }
  };

  const handleDockKeyDown = (e: React.KeyboardEvent<HTMLInputElement>) => {
    if (e.key === "ArrowUp" && cmdHistory.length) {
      e.preventDefault();
      const next = histIdx === -1 ? cmdHistory.length - 1 : Math.max(0, histIdx - 1);
      setHistIdx(next);
      setCmdInput(cmdHistory[next]);
    } else if (e.key === "ArrowDown" && cmdHistory.length) {
      e.preventDefault();
      if (histIdx === -1 || histIdx >= cmdHistory.length - 1) {
        setHistIdx(-1);
        setCmdInput("");
      } else {
        const next = histIdx + 1;
        setHistIdx(next);
        setCmdInput(cmdHistory[next]);
      }
    }
  };

  const lastCmdEntry = cmdLog[cmdLog.length - 1];

  const renderDockForm = (compact: boolean) => (
    <form
      onSubmit={(e) => void handleRunDockCommand(e)}
      className={`flex items-center gap-2 ${
        compact ? "w-full" : "px-3.5 py-2 border-t border-line bg-surface shrink-0"
      }`}
    >
      <span className="font-mono text-ok font-bold text-[12px] shrink-0">{activeDb}&gt;</span>
      <input
        type="text"
        value={cmdInput}
        onChange={(e) => setCmdInput(e.target.value)}
        onKeyDown={handleDockKeyDown}
        autoComplete="off"
        placeholder='{"ping": 1} | {"dbStats": 1} | {"listCollections": 1}'
        className="flex-1 min-w-0 border-0 bg-transparent outline-none font-mono text-[12px] text-ink placeholder:text-faint"
      />
      <Button type="submit" variant={compact ? "default" : "primary"} size="xs">
        {t("common.run")}
      </Button>
    </form>
  );

  return {
    title: wt("dock.title", { db: activeDb }),
    summary: lastCmdEntry
      ? `${lastCmdEntry.cmd} (${lastCmdEntry.elapsedUs} µs)`
      : wt("dock.summaryDefault"),
    open: dockOpen,
    onToggle: () => setDockOpen((o) => !o),
    collapsedBar: renderDockForm(true),
    children: (
      <>
        <div
          ref={cmdOutRef}
          className="flex-1 overflow-y-auto px-3.5 py-2.5 font-mono text-[12px] flex flex-col gap-2.5 min-h-0"
        >
          {cmdLog.length === 0 ? (
            <div className="text-faint text-[12px]">
              {wt("dock.hintPrefix")}
              <code>{activeDb}</code>
              {wt("dock.hintSuffix")}
            </div>
          ) : (
            cmdLog.map((entry) => (
              <div key={entry.id} className="flex flex-col gap-1">
                <div className="text-muted flex items-center gap-2">
                  <span>
                    {entry.db}&gt; {entry.cmd}
                  </span>
                  <span className="text-faint text-[10.5px] tnum">{entry.elapsedUs} µs</span>
                </div>
                <pre
                  className={`m-0 whitespace-pre-wrap break-words text-[11.5px] leading-relaxed ${
                    entry.ok ? "text-ok" : "text-err"
                  }`}
                >
                  {entry.reply}
                </pre>
              </div>
            ))
          )}
        </div>
        {renderDockForm(false)}
      </>
    ),
  };
}
