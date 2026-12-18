import { useCallback, useEffect, useRef, useState } from "react";
import { Plus, Trash2 } from "lucide-react";
import { api } from "@/api/client";
import { Button, IconButton, Modal, SlideDrawer } from "@/components/ui";
import { StructuredTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mongoMessages } from "@/i18n/workbenches/mongo";
import type {
  MongoIndexEntry,
  MongoIndexesResult,
  MongoInspectFn,
} from "./types";

export interface MongoNewCollectionDrawerProps {
  open: boolean;
  onClose: () => void;
  project: string;
  serviceHost: string;
  servicePort: number;
  activeDb: string;
  onToast: (message: string, isError?: boolean) => void;
  onCreated: (dbTarget: string, collTarget: string) => Promise<void>;
}

export function MongoNewCollectionDrawer({
  open,
  onClose,
  project,
  serviceHost,
  servicePort,
  activeDb,
  onToast,
  onCreated,
}: MongoNewCollectionDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(mongoMessages);
  const [newDbName, setNewDbName] = useState(activeDb);
  const [newCollName, setNewCollName] = useState("");
  const [creatingColl, setCreatingColl] = useState(false);
  const prevOpenRef = useRef(false);

  useEffect(() => {
    if (open && !prevOpenRef.current) {
      setNewDbName(activeDb);
      setNewCollName("");
    }
    prevOpenRef.current = open;
  }, [open, activeDb]);

  const handleCreateCollection = async (e: React.FormEvent) => {
    e.preventDefault();
    const dbTarget = newDbName.trim() || activeDb;
    const collTarget = newCollName.trim();
    if (!collTarget) return;
    setCreatingColl(true);
    try {
      await api.inspectService(project, "mongo", "create_collection", {
        db: dbTarget,
        collection: collTarget,
      });
      onClose();
      setNewCollName("");
      onToast(wt("toast.collCreated", { target: `${dbTarget}.${collTarget}` }));
      await onCreated(dbTarget, collTarget);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setCreatingColl(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={wt("drawer.newCollTitle")}
      subtitle={`${serviceHost}:${servicePort}`}
      size="sm"
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button
            type="submit"
            form="mongo-new-coll-form"
            variant="primary"
            disabled={creatingColl}
          >
            {creatingColl ? wt("btn.creating") : wt("btn.create")}
          </Button>
        </>
      }
    >
      <form
        id="mongo-new-coll-form"
        onSubmit={(e) => void handleCreateCollection(e)}
        className="flex flex-col gap-3.5"
      >
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("drawer.dbName")}</span>
          <input
            type="text"
            required
            placeholder="test"
            value={newDbName}
            onChange={(e) => setNewDbName(e.target.value)}
            className="field-input font-mono"
          />
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("drawer.collName")}</span>
          <input
            autoFocus
            type="text"
            required
            placeholder="users"
            value={newCollName}
            onChange={(e) => setNewCollName(e.target.value)}
            className="field-input font-mono"
          />
        </label>
      </form>
    </SlideDrawer>
  );
}

export interface MongoIndexesDrawerProps {
  open: boolean;
  onClose: () => void;
  activeDb: string;
  selectedColl: string | null;
  running: boolean;
  inspect: MongoInspectFn;
  onToast: (message: string, isError?: boolean) => void;
  onAfterIndexChange: () => Promise<void>;
}

export function MongoIndexesDrawer({
  open,
  onClose,
  activeDb,
  selectedColl,
  running,
  inspect,
  onToast,
  onAfterIndexChange,
}: MongoIndexesDrawerProps) {
  const wt = useScopedT(mongoMessages);
  const [indexes, setIndexes] = useState<MongoIndexEntry[]>([]);
  const [newIdxKey, setNewIdxKey] = useState('{"email": 1}');
  const [newIdxName, setNewIdxName] = useState("");
  const [newIdxUnique, setNewIdxUnique] = useState(false);
  const [creatingIdx, setCreatingIdx] = useState(false);
  const indexesReqRef = useRef(0);

  const loadIndexes = useCallback(
    async (coll?: string | null) => {
      const targetColl = coll ?? selectedColl;
      const reqId = ++indexesReqRef.current;
      if (!running || !targetColl) {
        setIndexes([]);
        return;
      }
      try {
        const res = await inspect<MongoIndexesResult>("indexes", { collection: targetColl });
        if (reqId !== indexesReqRef.current) return;
        setIndexes(res.indexes || []);
      } catch (err) {
        if (reqId !== indexesReqRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [inspect, onToast, running, selectedColl],
  );

  useEffect(() => {
    if (open && selectedColl) {
      void loadIndexes(selectedColl);
    }
  }, [open, selectedColl, loadIndexes]);

  const handleCreateIndex = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!selectedColl) return;
    setCreatingIdx(true);
    try {
      JSON.parse(newIdxKey);
      await inspect("create_index", {
        collection: selectedColl,
        key: newIdxKey,
        name: newIdxName.trim(),
        unique: newIdxUnique,
      });
      setNewIdxName("");
      setNewIdxUnique(false);
      onToast(wt("toast.indexCreated"));
      await loadIndexes(selectedColl);
      await onAfterIndexChange();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setCreatingIdx(false);
    }
  };

  const handleDropIndex = async (name: string) => {
    if (!selectedColl) return;
    try {
      await inspect("drop_index", { collection: selectedColl, name });
      onToast(wt("toast.indexDropped", { name }));
      await loadIndexes(selectedColl);
      await onAfterIndexChange();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={wt("drawer.indexesTitle")}
      subtitle={selectedColl ? `${activeDb}.${selectedColl}` : activeDb}
      size="md"
      onClose={onClose}
    >
      <div className="flex flex-col gap-4">
        <StructuredTable
          columns={[
            {
              key: "name",
              header: wt("col.name"),
              render: (row) => (
                <div className="flex items-center gap-1.5">
                  <span className="text-ink font-medium">{row.name}</span>
                  {row.unique && (
                    <span className="text-[10px] uppercase px-1.5 py-0.5 rounded-[4px] bg-ok-soft text-ok font-semibold">
                      {wt("badge.unique")}
                    </span>
                  )}
                </div>
              ),
            },
            {
              key: "key",
              header: wt("col.keySpec"),
              render: (row) => <span className="text-muted">{JSON.stringify(row.key)}</span>,
            },
            {
              key: "actions",
              header: "",
              width: "48px",
              align: "right",
              render: (row) =>
                row.name !== "_id_" ? (
                  <IconButton
                    subtle
                    title={wt("idx.dropAria", { name: row.name })}
                    aria-label={wt("idx.dropAria", { name: row.name })}
                    onClick={() => void handleDropIndex(row.name)}
                  >
                    <Trash2 className="w-3.5 h-3.5 text-err" />
                  </IconButton>
                ) : null,
            },
          ]}
          rows={indexes}
          rowKey={(r) => r.name}
          emptyText={wt("idx.empty")}
        />

        <form
          onSubmit={(e) => void handleCreateIndex(e)}
          className="border border-line rounded-[10px] p-3.5 bg-subtle flex flex-col gap-3"
        >
          <div className="text-[12.5px] font-semibold text-ink">{wt("idx.createTitle")}</div>
          <label className="flex flex-col gap-1">
            <span className="text-[11.5px] text-muted">{wt("idx.keySpecLabel")}</span>
            <input
              type="text"
              required
              value={newIdxKey}
              onChange={(e) => setNewIdxKey(e.target.value)}
              placeholder={wt("idx.keySpecPlaceholder")}
              className="field-input font-mono text-[12px]"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[11.5px] text-muted">{wt("idx.nameLabel")}</span>
            <input
              type="text"
              value={newIdxName}
              onChange={(e) => setNewIdxName(e.target.value)}
              placeholder={wt("idx.namePlaceholder")}
              className="field-input font-mono text-[12px]"
            />
          </label>
          <label className="inline-flex items-center gap-2 text-[12px] text-ink cursor-pointer">
            <input
              type="checkbox"
              checked={newIdxUnique}
              onChange={(e) => setNewIdxUnique(e.target.checked)}
            />
            <span>{wt("idx.uniqueLabel")}</span>
          </label>
          <div className="flex justify-end">
            <Button type="submit" size="sm" variant="primary" disabled={creatingIdx}>
              <Plus className="w-3.5 h-3.5" />
              <span>{creatingIdx ? wt("btn.creating") : wt("idx.createBtn")}</span>
            </Button>
          </div>
        </form>
      </div>
    </SlideDrawer>
  );
}

export interface MongoDropCollectionModalProps {
  open: boolean;
  activeDb: string;
  selectedColl: string | null;
  dropping: boolean;
  onClose: () => void;
  onConfirm: () => Promise<void>;
}

export function MongoDropCollectionModal({
  open,
  activeDb,
  selectedColl,
  dropping,
  onClose,
  onConfirm,
}: MongoDropCollectionModalProps) {
  const { t } = useI18n();
  const wt = useScopedT(mongoMessages);

  return (
    <Modal
      open={open}
      title={wt("modal.dropCollTitle")}
      onClose={() => !dropping && onClose()}
    >
      <div className="px-[18px] py-4 flex flex-col gap-4">
        <p className="m-0 text-[13px] text-muted leading-relaxed">
          {wt("modal.dropCollPrefix")}
          <strong className="font-mono text-ink">
            {activeDb}.{selectedColl}
          </strong>
          {wt("modal.dropCollSuffix")}
        </p>
        <div className="flex items-center justify-end gap-2">
          <Button disabled={dropping} onClick={onClose}>
            {t("common.cancel")}
          </Button>
          <Button
            variant="danger"
            disabled={dropping}
            onClick={() => void onConfirm()}
          >
            <Trash2 className="w-3.5 h-3.5" />
            <span>{dropping ? wt("btn.dropping") : wt("modal.dropCollTitle")}</span>
          </Button>
        </div>
      </div>
    </Modal>
  );
}
