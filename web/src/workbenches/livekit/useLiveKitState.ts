import { useCallback, useEffect, useRef, useState } from "react";
import { api } from "@/api/client";
import { useScopedT } from "@/i18n";
import { livekitMessages } from "@/i18n/workbenches/livekit";
import type {
  LiveKitOverview,
  LiveKitParticipant,
  LiveKitRoom,
  LiveKitRuntimeStatus,
  LiveKitTab,
  MintedTokenResult,
} from "./types";

interface UseLiveKitStateArgs {
  project: string;
  running: boolean;
  activeTab: LiveKitTab;
  onToast: (msg: string, isError?: boolean) => void;
  onRefresh: () => Promise<void>;
}

export function useLiveKitState({
  project,
  running,
  activeTab,
  onToast,
  onRefresh,
}: UseLiveKitStateArgs) {
  const lt = useScopedT(livekitMessages);
  const [overview, setOverview] = useState<LiveKitOverview | null>(null);
  const [runtimeStatus, setRuntimeStatus] = useState<LiveKitRuntimeStatus | null>(null);
  const [rooms, setRooms] = useState<LiveKitRoom[]>([]);
  const [selectedRoom, setSelectedRoom] = useState<string | null>(null);
  const [participants, setParticipants] = useState<LiveKitParticipant[]>([]);
  const [search, setSearch] = useState("");
  const [loading, setLoading] = useState(false);
  const [detailLoading, setDetailLoading] = useState(false);
  const reqIdRef = useRef(0);

  const inspect = useCallback(
    <T,>(action: string, params?: Record<string, unknown>) =>
      api.inspectService<T>(project, "livekit", action, params),
    [project],
  );

  useEffect(() => {
    reqIdRef.current += 1;
    setOverview(null);
    setRuntimeStatus(null);
    setRooms([]);
    setSelectedRoom(null);
    setParticipants([]);
  }, [project]);

  const loadList = useCallback(
    async (silent = false) => {
      const rid = ++reqIdRef.current;
      if (!silent) setLoading(true);
      try {
        if (!running) {
          const [ov, rt] = await Promise.all([
            inspect<LiveKitOverview>("overview"),
            inspect<LiveKitRuntimeStatus>("runtime.status"),
          ]);
          if (rid !== reqIdRef.current) return;
          setOverview(ov);
          setRuntimeStatus(rt);
          setRooms([]);
          setSelectedRoom(null);
          setParticipants([]);
          return;
        }
        const [ov, rt, list] = await Promise.all([
          inspect<LiveKitOverview>("overview"),
          inspect<LiveKitRuntimeStatus>("runtime.status"),
          inspect<{ rooms: LiveKitRoom[]; count: number }>("rooms"),
        ]);
        if (rid !== reqIdRef.current) return;
        setOverview(ov);
        setRuntimeStatus(rt);
        const items = list.rooms || [];
        setRooms(items);
        setSelectedRoom((prev) => {
          if (prev && items.some((r) => r.name === prev)) return prev;
          return items[0]?.name ?? null;
        });
      } catch (err) {
        if (!silent) {
          onToast(err instanceof Error ? err.message : String(err), true);
        }
      } finally {
        if (!silent && rid === reqIdRef.current) setLoading(false);
      }
    },
    [running, inspect, onToast],
  );

  useEffect(() => {
    void loadList(false);
  }, [running, activeTab, loadList]);

  useEffect(() => {
    if (!running || !selectedRoom) {
      setParticipants([]);
      return;
    }
    let cancelled = false;
    setDetailLoading(true);
    void inspect<{ participants: LiveKitParticipant[] }>("participants", { room: selectedRoom })
      .then((res) => {
        if (!cancelled) setParticipants(res.participants || []);
      })
      .catch(() => {
        if (!cancelled) setParticipants([]);
      })
      .finally(() => {
        if (!cancelled) setDetailLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [running, selectedRoom, inspect]);

  const handleCreateRoom = async (payload: {
    name: string;
    empty_timeout: number;
    max_participants: number;
    metadata: string;
  }) => {
    await inspect("room.create", payload);
    onToast(lt("create.created", { name: payload.name }));
    await loadList(true);
    setSelectedRoom(payload.name);
    await onRefresh();
  };

  const handleDeleteRoom = async (name: string) => {
    await inspect("room.delete", { room: name });
    onToast(lt("delete.deleted", { name }));
    await loadList(true);
    await onRefresh();
  };

  const handleRemoveParticipant = async (room: string, identity: string) => {
    await inspect("participant.remove", { room, identity });
    onToast(lt("participant.removed", { identity, room }));
    const res = await inspect<{ participants: LiveKitParticipant[] }>("participants", { room });
    setParticipants(res.participants || []);
    await loadList(true);
  };

  const handleMintToken = async (payload: {
    room: string;
    identity: string;
    name: string;
    ttl_sec: number;
    can_publish: boolean;
    can_subscribe: boolean;
    can_publish_data: boolean;
    room_admin: boolean;
  }): Promise<MintedTokenResult> => {
    const res = await inspect<MintedTokenResult>("token.mint", payload);
    onToast(lt("token.minted", { identity: res.identity }));
    return res;
  };

  const handleSeedDemo = async () => {
    try {
      const res = await inspect<{ seeded: number }>("seed_demo");
      onToast(lt("seed.done", { count: res.seeded ?? 2 }));
      await loadList(true);
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  return {
    overview,
    runtimeStatus,
    rooms,
    selectedRoom,
    setSelectedRoom,
    participants,
    search,
    setSearch,
    loading,
    detailLoading,
    loadList,
    handleCreateRoom,
    handleDeleteRoom,
    handleRemoveParticipant,
    handleMintToken,
    handleSeedDemo,
  };
}
