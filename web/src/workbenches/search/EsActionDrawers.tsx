import type { FormEvent } from "react";
import { Button, Modal, SlideDrawer } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { esMessages } from "@/i18n/workbenches/es";
import type { EsIndexSummary } from "./types";

interface EsCreateIndexDrawerProps {
  open: boolean;
  endpoint: string;
  indexName: string;
  onIndexNameChange: (value: string) => void;
  mapping: string;
  onMappingChange: (value: string) => void;
  creating: boolean;
  onClose: () => void;
  onSubmit: (e: FormEvent) => void;
}

export function EsCreateIndexDrawer({
  open,
  endpoint,
  indexName,
  onIndexNameChange,
  mapping,
  onMappingChange,
  creating,
  onClose,
  onSubmit,
}: EsCreateIndexDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(esMessages);

  return (
    <SlideDrawer
      open={open}
      title={wt("drawer.createIndexTitle")}
      subtitle={endpoint}
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button
            type="submit"
            form="es-new-index-form"
            variant="primary"
            disabled={creating}
          >
            {creating ? wt("btn.creating") : wt("drawer.createIndexTitle")}
          </Button>
        </>
      }
    >
      <form
        id="es-new-index-form"
        onSubmit={onSubmit}
        className="flex flex-col gap-3.5"
      >
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("drawer.indexNameLabel")}</span>
          <input
            autoFocus
            type="text"
            required
            placeholder="orders-2026"
            value={indexName}
            onChange={(e) => onIndexNameChange(e.target.value)}
            className="field-input font-mono"
          />
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">
            {wt("drawer.mappingLabel")}
          </span>
          <textarea
            rows={9}
            placeholder={'{\n  "properties": {\n    "title": { "type": "text" },\n    "category": { "type": "keyword" },\n    "price": { "type": "double" }\n  }\n}'}
            value={mapping}
            onChange={(e) => onMappingChange(e.target.value)}
            className="field-input font-mono text-[12px] leading-relaxed"
          />
        </label>
      </form>
    </SlideDrawer>
  );
}

interface EsIndexDocDrawerProps {
  open: boolean;
  endpoint: string;
  indices: EsIndexSummary[];
  targetIndex: string;
  onTargetIndexChange: (value: string) => void;
  docId: string;
  onDocIdChange: (value: string) => void;
  docBody: string;
  onDocBodyChange: (value: string) => void;
  indexing: boolean;
  onClose: () => void;
  onSubmit: (e: FormEvent) => void;
}

export function EsIndexDocDrawer({
  open,
  endpoint,
  indices,
  targetIndex,
  onTargetIndexChange,
  docId,
  onDocIdChange,
  docBody,
  onDocBodyChange,
  indexing,
  onClose,
  onSubmit,
}: EsIndexDocDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(esMessages);

  return (
    <SlideDrawer
      open={open}
      title={wt("drawer.indexDocTitle")}
      subtitle={endpoint}
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button
            type="submit"
            form="es-index-doc-form"
            variant="primary"
            disabled={indexing}
          >
            {indexing ? wt("btn.indexing") : wt("drawer.indexDocTitle")}
          </Button>
        </>
      }
    >
      <form
        id="es-index-doc-form"
        onSubmit={onSubmit}
        className="flex flex-col gap-3.5"
      >
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("drawer.targetIndexLabel")}</span>
          <input
            autoFocus
            type="text"
            required
            list="es-known-indices"
            placeholder="products"
            value={targetIndex}
            onChange={(e) => onTargetIndexChange(e.target.value)}
            className="field-input font-mono"
          />
          <datalist id="es-known-indices">
            {indices.map((idx) => (
              <option key={idx.name} value={idx.name} />
            ))}
          </datalist>
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">
            {wt("drawer.docIdLabel")}
          </span>
          <input
            type="text"
            placeholder="doc-1001"
            value={docId}
            onChange={(e) => onDocIdChange(e.target.value)}
            className="field-input font-mono"
          />
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-[12px] font-medium text-muted">{wt("drawer.docBodyLabel")}</span>
          <textarea
            rows={10}
            required
            value={docBody}
            onChange={(e) => onDocBodyChange(e.target.value)}
            className="field-input font-mono text-[12px] leading-relaxed"
          />
        </label>
      </form>
    </SlideDrawer>
  );
}

interface EsDeleteIndexModalProps {
  indexName: string | null;
  deleting: boolean;
  onCancel: () => void;
  onConfirm: () => void;
}

export function EsDeleteIndexModal({
  indexName,
  deleting,
  onCancel,
  onConfirm,
}: EsDeleteIndexModalProps) {
  const { t } = useI18n();
  const wt = useScopedT(esMessages);

  return (
    <Modal
      open={indexName !== null}
      title={wt("btn.deleteIndex")}
      onClose={() => {
        if (!deleting) onCancel();
      }}
    >
      <div className="p-5 flex flex-col gap-4">
        <p className="m-0 text-[13px] text-muted leading-relaxed">
          {wt("modal.deleteIndexPrefix")}
          <strong className="font-mono text-ink">{indexName}</strong>
          {wt("modal.deleteIndexSuffix")}
        </p>
        <div className="flex items-center justify-end gap-2">
          <Button disabled={deleting} onClick={onCancel}>
            {t("common.cancel")}
          </Button>
          <Button variant="danger" disabled={deleting} onClick={onConfirm}>
            {deleting ? t("common.deleting") : wt("btn.deleteIndex")}
          </Button>
        </div>
      </div>
    </Modal>
  );
}
