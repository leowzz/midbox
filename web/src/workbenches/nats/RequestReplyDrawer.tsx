import { useState, type FormEvent } from "react";
import { ArrowLeftRight, Trash2 } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, SlideDrawer, StatusPill } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { natsMessages } from "@/i18n/workbenches/nats";
import { HeaderPairsEditor } from "./HeaderPairsEditor";
import type { HeaderPair, NatsRequestResponse } from "./types";
import { formatHexDump, pairsToHeaderMap } from "./utils";

interface RequestReplyDrawerProps {
  open: boolean;
  serviceAddr: string;
  inspect: <T>(action: string, params?: Record<string, unknown>) => Promise<T>;
  onClose: () => void;
  onCopy: (text: string) => void;
  onToast: (message: string, isError?: boolean) => void;
  onAfterRequest: () => void;
}

export function RequestReplyDrawer({
  open,
  serviceAddr,
  inspect,
  onClose,
  onCopy,
  onToast,
  onAfterRequest,
}: RequestReplyDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(natsMessages);

  const [reqSubject, setReqSubject] = useState("rpc.pricing.quote");
  const [reqTimeoutMs, setReqTimeoutMs] = useState("2000");
  const [reqHeaders, setReqHeaders] = useState<HeaderPair[]>([
    { id: 1, key: "X-Caller", value: "midbox-console" },
  ]);
  const [reqPayload, setReqPayload] = useState(
    '{\n  "sku": "MIDBOX-PRO-01",\n  "qty": 2\n}',
  );
  const [requesting, setRequesting] = useState(false);
  const [reqResult, setReqResult] = useState<NatsRequestResponse | null>(null);
  const [prevOpen, setPrevOpen] = useState(open);

  if (open !== prevOpen) {
    setPrevOpen(open);
    if (open) {
      setReqResult(null);
    }
  }

  const handleRequestSubmit = async (e: FormEvent) => {
    e.preventDefault();
    const cleanSubject = reqSubject.trim();
    if (!cleanSubject) {
      onToast(wt("toast.subjectRequired"), true);
      return;
    }
    setRequesting(true);
    setReqResult(null);
    try {
      const timeoutMs = Math.max(50, Math.min(30000, Number(reqTimeoutMs) || 2000));
      const res = await inspect<NatsRequestResponse>("request", {
        subject: cleanSubject,
        payload: reqPayload,
        headers: pairsToHeaderMap(reqHeaders),
        timeout_ms: timeoutMs,
      });
      setReqResult(res);
      if (res.status === "ok") {
        onToast(wt("toast.replyReceived", { ms: res.latency_ms }));
      } else if (res.status === "no_responders") {
        onToast(wt("toast.noResponders"), true);
      } else {
        onToast(res.error || wt("toast.requestTimeout"), true);
      }
      onAfterRequest();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setRequesting(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={wt("drawer.requestTitle")}
      subtitle={`nats://${serviceAddr}`}
      size="lg"
      onClose={onClose}
      footer={
        <>
          {reqResult && (
            <Button variant="subtle" onClick={() => setReqResult(null)}>
              <Trash2 className="w-3.5 h-3.5" />
              <span>{wt("btn.clearResult")}</span>
            </Button>
          )}
          <Button onClick={onClose}>{t("common.close")}</Button>
          <Button
            type="submit"
            form="nats-request-form"
            variant="primary"
            disabled={requesting}
          >
            <ArrowLeftRight className="w-3.5 h-3.5" />
            <span>{requesting ? wt("btn.waitingReply") : wt("btn.sendRequest")}</span>
          </Button>
        </>
      }
    >
      <div className="flex flex-col gap-4">
        <form
          id="nats-request-form"
          noValidate
          onSubmit={(e) => void handleRequestSubmit(e)}
          className="flex flex-col gap-3.5"
        >
          <div className="grid grid-cols-1 sm:grid-cols-[1fr_120px] gap-3">
            <label className="flex flex-col gap-1">
              <span className="text-[12px] font-medium text-muted">
                {wt("field.targetSubject")}
              </span>
              <input
                autoFocus
                type="text"
                required
                placeholder="rpc.pricing.quote"
                value={reqSubject}
                onChange={(e) => setReqSubject(e.target.value)}
                className="field-input font-mono"
              />
            </label>
            <label className="flex flex-col gap-1">
              <span className="text-[12px] font-medium text-muted">{wt("field.timeoutMs")}</span>
              <input
                type="number"
                min={50}
                max={30000}
                value={reqTimeoutMs}
                onChange={(e) => setReqTimeoutMs(e.target.value)}
                className="field-input font-mono tnum"
              />
            </label>
          </div>

          <HeaderPairsEditor pairs={reqHeaders} setPairs={setReqHeaders} />

          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">
              {wt("field.requestPayload")}
            </span>
            <textarea
              rows={5}
              placeholder='{"sku":"MIDBOX-PRO-01","qty":1}'
              value={reqPayload}
              onChange={(e) => setReqPayload(e.target.value)}
              className="field-input font-mono leading-relaxed"
            />
          </label>
        </form>

        {reqResult && (
          <div className="border-t border-line pt-4 flex flex-col gap-3">
            <div className="flex items-center justify-between gap-2 flex-wrap">
              <div className="flex items-center gap-2">
                <span className="text-[12.5px] font-semibold text-ink">
                  {wt("drawer.response")}
                </span>
                <StatusPill
                  state={reqResult.status === "ok" ? "running" : "error"}
                  label={
                    reqResult.status === "ok"
                      ? wt("req.statusOk", { ms: reqResult.latency_ms })
                      : reqResult.status === "no_responders"
                        ? wt("req.statusNoResponders", { ms: reqResult.latency_ms })
                        : wt("req.statusTimeout", { ms: reqResult.latency_ms })
                  }
                />
              </div>
              {reqResult.status === "ok" && (
                <span className="text-[11.5px] font-mono text-faint tnum">
                  {formatBytes(reqResult.size)}
                </span>
              )}
            </div>

            {reqResult.error ? (
              <div className="text-[12px] text-err bg-err-soft px-3 py-2.5 rounded-[8px] font-mono break-words">
                {reqResult.error}
              </div>
            ) : (
              <>
                {reqResult.headers && Object.keys(reqResult.headers).length > 0 && (
                  <KeyValueTable
                    keyHeader={wt("drawer.replyHeader")}
                    valueHeader={t("common.value")}
                    rows={Object.entries(reqResult.headers).map(([k, v]) => ({
                      key: k,
                      value: v,
                    }))}
                  />
                )}
                <JsonCodeBlock
                  value={
                    reqResult.is_binary
                      ? formatHexDump(
                          reqResult.payload_b64,
                          reqResult.payload,
                          wt("payload.emptyHex"),
                        )
                      : reqResult.payload
                  }
                  label={reqResult.is_binary ? "BINARY HEX" : undefined}
                  onCopy={onCopy}
                  maxHeight="max-h-[260px]"
                />
              </>
            )}
          </div>
        )}
      </div>
    </SlideDrawer>
  );
}
