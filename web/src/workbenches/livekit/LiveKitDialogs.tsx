import { useEffect, useState, type FormEvent } from "react";
import { Copy, KeyRound, Plus, Trash2 } from "lucide-react";
import { Button, Modal, SlideDrawer } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { livekitMessages } from "@/i18n/workbenches/livekit";
import type { MintedTokenResult } from "./types";

interface CreateRoomDrawerProps {
  open: boolean;
  onCreate: (payload: {
    name: string;
    empty_timeout: number;
    max_participants: number;
    metadata: string;
  }) => Promise<void>;
  onClose: () => void;
}

export function CreateRoomDrawer({ open, onCreate, onClose }: CreateRoomDrawerProps) {
  const { t } = useI18n();
  const lt = useScopedT(livekitMessages);
  const [name, setName] = useState("voice-room");
  const [emptyTimeout, setEmptyTimeout] = useState("300");
  const [maxParticipants, setMaxParticipants] = useState("16");
  const [metadata, setMetadata] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (open) setError(null);
  }, [open]);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    if (!name.trim()) return;
    setBusy(true);
    setError(null);
    try {
      await onCreate({
        name: name.trim(),
        empty_timeout: Number(emptyTimeout) || 300,
        max_participants: Number(maxParticipants) || 0,
        metadata: metadata.trim(),
      });
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={lt("create.title")}
      subtitle={lt("create.subtitle")}
      size="md"
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button type="submit" form="livekit-create-room" variant="primary" disabled={busy || !name.trim()}>
            <Plus className="w-3.5 h-3.5" />
            <span>{busy ? lt("create.creating") : lt("create.submit")}</span>
          </Button>
        </>
      }
    >
      <form id="livekit-create-room" onSubmit={(e) => void handleSubmit(e)} className="flex flex-col gap-3">
        {error && (
          <div className="text-[12.5px] text-err bg-err-soft px-3 py-2 rounded-[7px]">{error}</div>
        )}
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{lt("create.name")}</span>
          <input
            value={name}
            onChange={(e) => setName(e.target.value)}
            className="field-input font-mono text-[12.5px]"
            required
          />
        </label>
        <div className="grid grid-cols-2 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{lt("create.emptyTimeout")}</span>
            <input
              type="number"
              min={0}
              value={emptyTimeout}
              onChange={(e) => setEmptyTimeout(e.target.value)}
              className="field-input font-mono text-[12.5px]"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{lt("create.maxParticipants")}</span>
            <input
              type="number"
              min={0}
              value={maxParticipants}
              onChange={(e) => setMaxParticipants(e.target.value)}
              className="field-input font-mono text-[12.5px]"
            />
          </label>
        </div>
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{lt("create.metadata")}</span>
          <textarea
            rows={4}
            value={metadata}
            onChange={(e) => setMetadata(e.target.value)}
            className="field-input font-mono text-[12px]"
            placeholder='{"env":"local"}'
          />
        </label>
      </form>
    </SlideDrawer>
  );
}

interface MintTokenDrawerProps {
  open: boolean;
  defaultRoom: string;
  onMint: (payload: {
    room: string;
    identity: string;
    name: string;
    ttl_sec: number;
    can_publish: boolean;
    can_subscribe: boolean;
    can_publish_data: boolean;
    room_admin: boolean;
  }) => Promise<MintedTokenResult>;
  onCopy: (text: string) => void;
  onClose: () => void;
}

export function MintTokenDrawer({
  open,
  defaultRoom,
  onMint,
  onCopy,
  onClose,
}: MintTokenDrawerProps) {
  const { t } = useI18n();
  const lt = useScopedT(livekitMessages);
  const [room, setRoom] = useState(defaultRoom || "voice-lobby");
  const [identity, setIdentity] = useState("dev-user-1");
  const [name, setName] = useState("Dev User");
  const [ttlSec, setTtlSec] = useState("3600");
  const [canPublish, setCanPublish] = useState(true);
  const [canSubscribe, setCanSubscribe] = useState(true);
  const [canPublishData, setCanPublishData] = useState(true);
  const [roomAdmin, setRoomAdmin] = useState(false);
  const [busy, setBusy] = useState(false);
  const [result, setResult] = useState<MintedTokenResult | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (open) {
      if (defaultRoom) setRoom(defaultRoom);
      setError(null);
      setResult(null);
    }
  }, [open, defaultRoom]);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    if (!room.trim() || !identity.trim()) return;
    setBusy(true);
    setError(null);
    try {
      const res = await onMint({
        room: room.trim(),
        identity: identity.trim(),
        name: name.trim() || identity.trim(),
        ttl_sec: Number(ttlSec) || 3600,
        can_publish: canPublish,
        can_subscribe: canSubscribe,
        can_publish_data: canPublishData,
        room_admin: roomAdmin,
      });
      setResult(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={lt("token.title")}
      subtitle={lt("token.subtitle")}
      size="lg"
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button type="submit" form="livekit-mint-token" variant="primary" disabled={busy}>
            <KeyRound className="w-3.5 h-3.5" />
            <span>{busy ? lt("token.minting") : lt("token.submit")}</span>
          </Button>
        </>
      }
    >
      <form id="livekit-mint-token" onSubmit={(e) => void handleSubmit(e)} className="flex flex-col gap-3">
        {error && (
          <div className="text-[12.5px] text-err bg-err-soft px-3 py-2 rounded-[7px]">{error}</div>
        )}
        <div className="grid grid-cols-2 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{lt("token.room")}</span>
            <input
              value={room}
              onChange={(e) => setRoom(e.target.value)}
              className="field-input font-mono text-[12.5px]"
              required
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{lt("token.identity")}</span>
            <input
              value={identity}
              onChange={(e) => setIdentity(e.target.value)}
              className="field-input font-mono text-[12.5px]"
              required
            />
          </label>
        </div>
        <div className="grid grid-cols-2 gap-2.5">
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{lt("token.name")}</span>
            <input
              value={name}
              onChange={(e) => setName(e.target.value)}
              className="field-input text-[12.5px]"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{lt("token.ttl")}</span>
            <input
              type="number"
              min={60}
              value={ttlSec}
              onChange={(e) => setTtlSec(e.target.value)}
              className="field-input font-mono text-[12.5px]"
            />
          </label>
        </div>
        <div className="grid grid-cols-2 gap-2 pt-1 text-[12.5px]">
          <label className="flex items-center gap-2">
            <input type="checkbox" checked={canPublish} onChange={(e) => setCanPublish(e.target.checked)} />
            <span>{lt("token.canPublish")}</span>
          </label>
          <label className="flex items-center gap-2">
            <input type="checkbox" checked={canSubscribe} onChange={(e) => setCanSubscribe(e.target.checked)} />
            <span>{lt("token.canSubscribe")}</span>
          </label>
          <label className="flex items-center gap-2">
            <input type="checkbox" checked={canPublishData} onChange={(e) => setCanPublishData(e.target.checked)} />
            <span>{lt("token.canPublishData")}</span>
          </label>
          <label className="flex items-center gap-2">
            <input type="checkbox" checked={roomAdmin} onChange={(e) => setRoomAdmin(e.target.checked)} />
            <span>{lt("token.roomAdmin")}</span>
          </label>
        </div>

        {result && (
          <div className="rounded-[8px] border border-line bg-subtle p-3 flex flex-col gap-2">
            <div className="flex items-center justify-between gap-2">
              <span className="text-[11.5px] font-mono text-muted">
                {lt("token.expires", { at: result.expires_at })}
              </span>
              <Button size="xs" variant="subtle" onClick={() => onCopy(result.token)}>
                <Copy className="w-3 h-3" />
                <span>{t("common.copy")}</span>
              </Button>
            </div>
            <pre className="text-[11.5px] font-mono text-ink whitespace-pre-wrap break-all bg-code border border-line rounded-[6px] p-2.5 max-h-[160px] overflow-y-auto">
              {result.token}
            </pre>
          </div>
        )}
      </form>
    </SlideDrawer>
  );
}

interface DangerConfirmModalProps {
  open: boolean;
  title: string;
  desc: string;
  confirmLabel: string;
  onConfirm: () => Promise<void>;
  onClose: () => void;
}

export function DangerConfirmModal({
  open,
  title,
  desc,
  confirmLabel,
  onConfirm,
  onClose,
}: DangerConfirmModalProps) {
  const { t } = useI18n();
  const [busy, setBusy] = useState(false);

  const run = async () => {
    setBusy(true);
    try {
      await onConfirm();
      onClose();
    } finally {
      setBusy(false);
    }
  };

  return (
    <Modal open={open} title={title} onClose={onClose}>
      <p className="text-[13px] text-muted leading-relaxed">{desc}</p>
      <div className="flex items-center justify-end gap-2 mt-4">
        <Button onClick={onClose} disabled={busy}>
          {t("common.cancel")}
        </Button>
        <Button variant="danger" disabled={busy} onClick={() => void run()}>
          <Trash2 className="w-3.5 h-3.5" />
          <span>{confirmLabel}</span>
        </Button>
      </div>
    </Modal>
  );
}
