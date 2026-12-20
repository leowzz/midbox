import { useEffect, useRef, useState } from "react";
import {
  CheckCircle2,
  ChevronDown,
  Copy,
  Link2,
  Lock,
  RotateCcw,
  Send,
  ShieldAlert,
  ShieldCheck,
  SlidersHorizontal,
  Sparkles,
  Star,
  TestTubeDiagonal,
  Trash2,
} from "lucide-react";
import { formatBytes } from "@/api/client";
import { webhookScenarioUrl } from "@/app/useConsoleRoute";
import { Button, IconButton } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { webhookMessages } from "@/i18n/workbenches/webhook";
import type {
  DetailSubTab,
  ReplayRecord,
  SignatureCheck,
  WebhookRequestDetail,
  WebhookTarget,
} from "./types";
import {
  buildCurlCommand,
  buildTargetUrlPreview,
  formatShortTime,
  methodBadgeClass,
  statusBadgeClass,
} from "./utils";

interface WebhookDetailHeaderProps {
  project: string;
  detail: WebhookRequestDetail | null;
  targets: WebhookTarget[];
  baseUrl: string;
  replaying: boolean;
  onQuickReplay: (targetIdOrUrl?: { targetId?: string; targetUrl?: string }) => void;
  onOpenReplayDrawer: () => void;
  onMapCurrentPath: (path: string) => void;
  onCopyCurl: (cmd: string) => void;
  onDelete: () => void;
}

export function WebhookDetailHeader({
  project,
  detail,
  targets,
  baseUrl,
  replaying,
  onQuickReplay,
  onOpenReplayDrawer,
  onMapCurrentPath,
  onCopyCurl,
  onDelete,
}: WebhookDetailHeaderProps) {
  const wt = useScopedT(webhookMessages);
  const [menuOpen, setMenuOpen] = useState(false);
  const menuRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (!menuOpen) return;
    const onDocClick = (e: MouseEvent) => {
      if (menuRef.current && !menuRef.current.contains(e.target as Node)) {
        setMenuOpen(false);
      }
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") setMenuOpen(false);
    };
    document.addEventListener("mousedown", onDocClick);
    document.addEventListener("keydown", onKey);
    return () => {
      document.removeEventListener("mousedown", onDocClick);
      document.removeEventListener("keydown", onKey);
    };
  }, [menuOpen]);

  if (!detail) {
    return <span className="text-[12px] text-muted">{wt("detail.selectPrompt")}</span>;
  }

  const resolved = detail.resolved_target;
  const primaryLabel = resolved
    ? wt("btn.replayTo", { target: resolved.target_name || resolved.url })
    : wt("btn.replay");

  return (
    <div className="flex flex-wrap items-center justify-between gap-2 w-full min-w-0">
      <div className="flex items-center gap-2 min-w-0">
        <span
          className={`text-[11px] font-mono font-semibold px-1.5 py-0.5 rounded-[5px] shrink-0 ${methodBadgeClass(detail.method)}`}
        >
          {detail.method}
        </span>
        <span
          className={`text-[11px] font-mono font-semibold px-1.5 py-0.5 rounded-[5px] shrink-0 tnum ${statusBadgeClass(detail.status_code)}`}
        >
          {detail.status_code}
        </span>
        <span className="text-[12.5px] font-mono font-medium text-ink truncate">
          {detail.path}
          {detail.raw_query ? `?${detail.raw_query}` : ""}
        </span>
        {detail.tls && (
          <span
            title="HTTPS / TLS"
            className="inline-flex items-center gap-1 text-[10.5px] font-mono px-1.5 py-0.5 rounded-[5px] bg-ok-soft text-ok shrink-0"
          >
            <Lock className="w-2.5 h-2.5" />
            <span>TLS</span>
          </span>
        )}
      </div>

      <div className="flex flex-wrap items-center gap-1.5 min-w-0">
        <a
          href={webhookScenarioUrl(project)}
          aria-label={wt("btn.retryExample")}
          title={wt("btn.retryExample")}
          className="inline-flex items-center gap-1.5 h-6 px-2 rounded-[5px] text-[11.5px] font-medium text-muted no-underline hover:bg-hover hover:text-ink"
        >
          <TestTubeDiagonal className="w-3 h-3" />
          <span className="hidden xl:inline">{wt("btn.retryExample")}</span>
        </a>
        <Button size="xs" variant="subtle" onClick={() => onCopyCurl(buildCurlCommand(detail, baseUrl))}>
          <Copy className="w-3 h-3" />
          <span>{wt("btn.copyCurl")}</span>
        </Button>

        {/* Split 1-Click Replay Button */}
        <div ref={menuRef} className="relative inline-flex items-stretch">
          <Button
            size="xs"
            variant="primary"
            disabled={replaying}
            className="!rounded-r-none max-w-[220px]"
            title={resolved ? `${resolved.url}` : wt("btn.replayCustom")}
            onClick={() => {
              if (resolved) {
                onQuickReplay({ targetId: resolved.target_id, targetUrl: resolved.target_id ? undefined : resolved.url });
              } else {
                onOpenReplayDrawer();
              }
            }}
          >
            <RotateCcw className={`w-3 h-3 shrink-0 ${replaying ? "animate-spin" : ""}`} />
            <span className="truncate">{primaryLabel}</span>
          </Button>
          <Button
            size="xs"
            variant="primary"
            disabled={replaying}
            aria-label={wt("btn.replayMenuTitle")}
            title={wt("btn.replayMenuTitle")}
            className="!rounded-l-none !px-1.5 border-l border-white/20"
            onClick={() => setMenuOpen((v) => !v)}
          >
            <ChevronDown className="w-3 h-3" />
          </Button>

          {menuOpen && (
            <div className="absolute right-0 top-full mt-1.5 w-[300px] bg-surface border border-line-strong rounded-[10px] shadow-md z-40 py-1.5 flex flex-col">
              {targets.length > 0 && (
                <>
                  <div className="px-3 py-1 text-[10.5px] font-medium uppercase tracking-wide text-faint">
                    {wt("btn.replaySavedSection")}
                  </div>
                  <div className="max-h-[210px] overflow-y-auto">
                    {targets.map((tgt) => {
                      const preview = buildTargetUrlPreview(tgt, detail.path, detail.raw_query);
                      const isResolved = resolved?.target_id === tgt.id;
                      return (
                        <button
                          key={tgt.id}
                          type="button"
                          onClick={() => {
                            setMenuOpen(false);
                            onQuickReplay({ targetId: tgt.id });
                          }}
                          className={`w-full text-left px-3 py-2 hover:bg-hover flex flex-col gap-0.5 cursor-pointer bg-transparent border-0 ${
                            isResolved ? "bg-subtle" : ""
                          }`}
                        >
                          <div className="flex items-center justify-between gap-2">
                            <span className="text-[12.5px] font-medium text-ink flex items-center gap-1.5 truncate">
                              <span>{tgt.name}</span>
                              {tgt.is_default && <Star className="w-3 h-3 text-warn fill-current shrink-0" />}
                            </span>
                            {tgt.last_status ? (
                              <span className={`text-[10.5px] font-mono px-1.5 py-0.5 rounded tnum ${statusBadgeClass(tgt.last_status)}`}>
                                {tgt.last_status}
                              </span>
                            ) : null}
                          </div>
                          <span className="text-[11px] font-mono text-faint truncate">{preview || tgt.base_url}</span>
                        </button>
                      );
                    })}
                  </div>
                  <div className="my-1 border-t border-line" />
                </>
              )}

              <button
                type="button"
                onClick={() => {
                  setMenuOpen(false);
                  onOpenReplayDrawer();
                }}
                className="w-full text-left px-3 py-2 text-[12.5px] text-ink hover:bg-hover flex items-center gap-2 cursor-pointer bg-transparent border-0"
              >
                <SlidersHorizontal className="w-3.5 h-3.5 text-muted" />
                <span>{wt("btn.replayCustom")}</span>
              </button>
              <button
                type="button"
                onClick={() => {
                  setMenuOpen(false);
                  onMapCurrentPath(detail.path);
                }}
                className="w-full text-left px-3 py-2 text-[12.5px] text-ink hover:bg-hover flex items-center gap-2 cursor-pointer bg-transparent border-0"
              >
                <Link2 className="w-3.5 h-3.5 text-muted" />
                <span>{wt("btn.mapCurrentPath")}</span>
              </button>
            </div>
          )}
        </div>

        <IconButton subtle onClick={onDelete} title={wt("btn.delete")} aria-label={wt("btn.delete")}>
          <Trash2 className="w-3.5 h-3.5 text-err" />
        </IconButton>
      </div>
    </div>
  );
}

interface WebhookDetailBodyProps {
  detail: WebhookRequestDetail | null;
  loading: boolean;
  replaying: boolean;
  totalCount: number;
  baseUrl: string;
  detailTab: DetailSubTab;
  onDetailTabChange: (tab: DetailSubTab) => void;
  onReplayRecordAgain: (rep: ReplayRecord) => void;
  onVerifySignature: (id: string, secret: string, scheme: string) => Promise<SignatureCheck | null>;
  onSeedDemo: () => void;
  onOpenSend: () => void;
  onCopy: (text: string) => void;
}

export function WebhookDetailBody({
  detail,
  loading,
  replaying,
  totalCount,
  baseUrl,
  detailTab,
  onDetailTabChange,
  onReplayRecordAgain,
  onVerifySignature,
  onSeedDemo,
  onOpenSend,
  onCopy,
}: WebhookDetailBodyProps) {
  const { t } = useI18n();
  const wt = useScopedT(webhookMessages);
  const [rawView, setRawView] = useState(false);
  const [sigSecret, setSigSecret] = useState("");
  const [sigScheme, setSigScheme] = useState("auto");
  const [manualSig, setManualSig] = useState<SignatureCheck | null>(null);
  const [verifying, setVerifying] = useState(false);

  if (loading && !detail) {
    return (
      <div className="p-6 text-[12.5px] text-muted">{wt("common.loading")}</div>
    );
  }

  if (!detail) {
    return (
      <div className="h-full flex flex-col items-center justify-center p-8 text-center gap-3">
        <div className="text-[14px] font-semibold text-ink">
          {totalCount === 0 ? wt("detail.emptyTitle") : wt("detail.selectPrompt")}
        </div>
        <div className="text-[12.5px] text-muted max-w-[460px]">
          {wt("detail.emptyDesc", { url: baseUrl })}
        </div>
        {totalCount === 0 && (
          <div className="flex items-center gap-2 mt-1">
            <Button size="sm" onClick={onOpenSend}>
              <Send className="w-3.5 h-3.5" />
              <span>{wt("btn.sendTest")}</span>
            </Button>
            <Button size="sm" variant="primary" onClick={onSeedDemo}>
              <Sparkles className="w-3.5 h-3.5" />
              <span>{t("common.seedDemo")}</span>
            </Button>
          </div>
        )}
      </div>
    );
  }

  const activeSig = manualSig ?? detail.signature ?? null;
  const headerRows = Object.entries(detail.headers ?? {})
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([k, vals]) => ({ key: k, value: vals.join(", ") }));
  const queryRows = Object.entries(detail.query ?? {})
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([k, vals]) => ({ key: k, value: vals.join(", ") }));
  const respHeaderRows = Object.entries(detail.response_headers ?? {})
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([k, vals]) => ({ key: k, value: vals.join(", ") }));

  const handleVerify = async () => {
    if (!sigSecret.trim()) return;
    setVerifying(true);
    try {
      const check = await onVerifySignature(detail.id, sigSecret.trim(), sigScheme);
      setManualSig(check);
    } finally {
      setVerifying(false);
    }
  };

  const tabs: Array<{ id: DetailSubTab; label: string; count?: number }> = [
    { id: "body", label: wt("detail.tabBody") },
    { id: "headers", label: wt("detail.tabHeaders"), count: headerRows.length },
    { id: "query", label: wt("detail.tabQuery"), count: queryRows.length },
    { id: "response", label: wt("detail.tabResponse") },
    { id: "replays", label: wt("detail.tabReplays"), count: detail.replays?.length ?? 0 },
  ];

  return (
    <div className="flex flex-col h-full min-h-0">
      {/* Meta strip */}
      <div className="px-4 py-2.5 border-b border-line bg-subtle flex items-center gap-x-4 gap-y-1.5 flex-wrap text-[11.5px] font-mono text-muted tnum">
        <span>{formatShortTime(detail.received_at)}</span>
        <span>{detail.duration_ms} ms</span>
        <span>{formatBytes(detail.body_size)}</span>
        {detail.remote_addr && <span>{wt("detail.metaSource")}: {detail.remote_addr}</span>}
        {detail.rule_name && (
          <span className="px-1.5 py-0.5 rounded bg-surface border border-line text-ink">
            {wt("detail.metaRule")}: {detail.rule_name}
          </span>
        )}
        {detail.forwarded_to && (
          <span className="px-1.5 py-0.5 rounded bg-badge-list-bg text-badge-list-fg">
            {wt("detail.metaForward")}: {detail.forwarded_to} ({detail.forward_status || "ERR"})
          </span>
        )}
        {activeSig?.checked && (
          <span
            className={`inline-flex items-center gap-1 px-1.5 py-0.5 rounded ${
              activeSig.valid ? "bg-ok-soft text-ok" : "bg-err-soft text-err"
            }`}
            title={activeSig.reason}
          >
            {activeSig.valid ? (
              <ShieldCheck className="w-3 h-3" />
            ) : (
              <ShieldAlert className="w-3 h-3" />
            )}
            <span>
              {activeSig.valid
                ? wt("detail.sigValid", { scheme: activeSig.scheme })
                : wt("detail.sigInvalid", { scheme: activeSig.scheme })}
            </span>
          </span>
        )}
      </div>

      {/* Sub-tabs */}
      <div className="px-4 border-b border-line flex items-center justify-between gap-2 bg-surface shrink-0">
        <div className="flex items-center gap-1">
          {tabs.map((tab) => (
            <button
              key={tab.id}
              type="button"
              onClick={() => onDetailTabChange(tab.id)}
              className={`px-2.5 py-2 text-[12px] font-medium border-b-2 transition-colors cursor-pointer bg-transparent ${
                detailTab === tab.id
                  ? "border-accent text-ink"
                  : "border-transparent text-muted hover:text-ink"
              }`}
            >
              {tab.label}
              {tab.count !== undefined && tab.count > 0 && (
                <span className="ml-1 text-[10.5px] font-mono text-faint tnum">
                  {tab.count}
                </span>
              )}
            </button>
          ))}
        </div>

        {detailTab === "body" && detail.body_json && (
          <div className="flex items-center gap-1">
            <Button size="xs" variant={!rawView ? "primary" : "subtle"} onClick={() => setRawView(false)}>
              {wt("detail.prettyMode")}
            </Button>
            <Button size="xs" variant={rawView ? "primary" : "subtle"} onClick={() => setRawView(true)}>
              {wt("detail.rawMode")}
            </Button>
          </div>
        )}
      </div>

      {/* Sub-tab content */}
      <div className="flex-1 overflow-y-auto p-4 min-h-0 flex flex-col gap-3">
        {detailTab === "body" && (
          <>
            {detail.body_truncated && (
              <div className="text-[12px] text-warn bg-warn-soft px-3 py-1.5 rounded-[7px]">
                {wt("detail.truncated")}
              </div>
            )}
            {detail.is_binary ? (
              <>
                <div className="text-[12px] text-muted">
                  {wt("detail.binaryNotice", { size: formatBytes(detail.body_size) })}
                </div>
                <JsonCodeBlock
                  value={detail.body_base64 || ""}
                  language="plain"
                  onCopy={() => onCopy(detail.body_base64 || "")}
                />
              </>
            ) : detail.body_text ? (
              <JsonCodeBlock
                value={!rawView && detail.body_json ? detail.body_json : detail.body_text}
                language={!rawView && detail.body_json ? "json" : "plain"}
                onCopy={() => onCopy(detail.body_text || "")}
              />
            ) : (
              <div className="text-[12.5px] text-faint font-mono py-4">{wt("detail.emptyBody")}</div>
            )}

            {/* Observational Signature Check bar */}
            <div className="mt-2 pt-3 border-t border-line flex items-center gap-2 flex-wrap">
              <select
                value={sigScheme}
                onChange={(e) => setSigScheme(e.target.value)}
                className="field-input h-7 !py-0 text-[12px] font-mono w-[124px]"
              >
                <option value="auto">auto</option>
                <option value="hmac-sha256">hmac-sha256</option>
                <option value="github">github</option>
                <option value="stripe">stripe</option>
                <option value="svix">svix</option>
              </select>
              <input
                type="text"
                value={sigSecret}
                onChange={(e) => setSigSecret(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter") void handleVerify();
                }}
                placeholder={wt("detail.sigSecretPlaceholder")}
                className="field-input h-7 !py-0 text-[12px] font-mono flex-1 min-w-[200px]"
              />
              <Button size="xs" disabled={verifying || !sigSecret.trim()} onClick={() => void handleVerify()}>
                <CheckCircle2 className="w-3 h-3" />
                <span>{wt("btn.verifySig")}</span>
              </Button>
              {activeSig?.reason && (
                <span className={`text-[11.5px] font-mono ${activeSig.valid ? "text-ok" : "text-err"}`}>
                  {activeSig.header ? `${activeSig.header}: ` : ""}{activeSig.reason}
                </span>
              )}
            </div>
          </>
        )}

        {detailTab === "headers" && (
          headerRows.length > 0 ? (
            <KeyValueTable keyHeader="Header" valueHeader={t("common.value")} rows={headerRows} />
          ) : (
            <div className="text-[12.5px] text-faint">{wt("detail.noHeaders")}</div>
          )
        )}

        {detailTab === "query" && (
          queryRows.length > 0 ? (
            <KeyValueTable keyHeader="Param" valueHeader={t("common.value")} rows={queryRows} />
          ) : (
            <div className="text-[12.5px] text-faint">{wt("detail.noQuery")}</div>
          )
        )}

        {detailTab === "response" && (
          <div className="flex flex-col gap-3">
            {respHeaderRows.length > 0 && (
              <KeyValueTable keyHeader="Response Header" valueHeader={t("common.value")} rows={respHeaderRows} />
            )}
            <JsonCodeBlock
              value={detail.response_body || wt("detail.emptyBody")}
              language="json"
              onCopy={() => onCopy(detail.response_body || "")}
            />
          </div>
        )}

        {detailTab === "replays" && (
          detail.replays && detail.replays.length > 0 ? (
            <div className="flex flex-col gap-2.5">
              {detail.replays.map((rep) => (
                <div
                  key={rep.id}
                  className="border border-line rounded-[8px] p-3 bg-subtle flex flex-col gap-2"
                >
                  <div className="flex items-center justify-between gap-2 flex-wrap font-mono text-[12px]">
                    <div className="flex items-center gap-2 min-w-0">
                      <span className={`px-1.5 py-0.5 rounded text-[11px] font-semibold ${methodBadgeClass(rep.method)}`}>
                        {rep.method}
                      </span>
                      <span
                        className={`px-1.5 py-0.5 rounded text-[11px] font-semibold tnum ${
                          rep.error ? "bg-err-soft text-err" : statusBadgeClass(rep.status_code)
                        }`}
                      >
                        {rep.error ? "ERR" : rep.status_code}
                      </span>
                      {rep.target_name && (
                        <span className="px-1.5 py-0.5 rounded bg-surface border border-line text-ink font-sans text-[11.5px] font-medium shrink-0">
                          {rep.target_name}
                        </span>
                      )}
                      <span className="text-ink truncate">{rep.target_url}</span>
                    </div>
                    <div className="flex items-center gap-2 shrink-0">
                      <span className="text-faint text-[11px] tnum">
                        {rep.duration_ms} ms · {formatShortTime(rep.replayed_at)}
                      </span>
                      <Button
                        size="xs"
                        variant="subtle"
                        disabled={replaying}
                        onClick={() => onReplayRecordAgain(rep)}
                      >
                        <RotateCcw className="w-3 h-3" />
                        <span>{wt("btn.replayAgain")}</span>
                      </Button>
                    </div>
                  </div>
                  {rep.error ? (
                    <div className="text-[12px] text-err font-mono">{rep.error}</div>
                  ) : rep.response_body ? (
                    <JsonCodeBlock value={rep.response_body} language="json" />
                  ) : null}
                </div>
              ))}
            </div>
          ) : (
            <div className="text-[12.5px] text-faint">{wt("detail.noReplays")}</div>
          )
        )}
      </div>
    </div>
  );
}
