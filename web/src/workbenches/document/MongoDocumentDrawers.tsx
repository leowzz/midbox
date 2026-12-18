import { useState } from "react";
import { Copy, Trash2 } from "lucide-react";
import { Button, IconButton, SlideDrawer } from "@/components/ui";
import { JsonCodeBlock } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { mongoMessages } from "@/i18n/workbenches/mongo";
import { DEFAULT_INSERT_DOC, type MongoInspectFn } from "./types";
import { formatDocId } from "./utils";

export interface MongoDocInspectorDrawerProps {
  open: boolean;
  onClose: () => void;
  activeDb: string;
  editingColl: string | null;
  editingDocId: unknown;
  readOnly: boolean;
  docEditorText: string;
  onDocEditorTextChange: (value: string) => void;
  saving: boolean;
  onSave: (e: React.FormEvent) => Promise<void>;
  onDelete: () => Promise<void>;
  onCopy: (text: string) => void;
}

export function MongoDocInspectorDrawer({
  open,
  onClose,
  activeDb,
  editingColl,
  editingDocId,
  readOnly,
  docEditorText,
  onDocEditorTextChange,
  saving,
  onSave,
  onDelete,
  onCopy,
}: MongoDocInspectorDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(mongoMessages);
  const noIdLabel = wt("doc.noId");

  return (
    <SlideDrawer
      open={open}
      title={readOnly ? wt("drawer.inspectResultTitle") : wt("drawer.editDocTitle")}
      subtitle={
        editingColl
          ? `${activeDb}.${editingColl} · ${formatDocId(editingDocId, noIdLabel)}`
          : formatDocId(editingDocId, noIdLabel)
      }
      size="lg"
      onClose={onClose}
      headerActions={
        <IconButton
          subtle
          title={wt("doc.copyJson")}
          aria-label={wt("doc.copyJson")}
          onClick={() => onCopy(docEditorText)}
        >
          <Copy className="w-3.5 h-3.5" />
        </IconButton>
      }
      footer={
        readOnly ? (
          <Button onClick={onClose}>{t("common.close")}</Button>
        ) : (
          <>
            <Button variant="danger" onClick={() => void onDelete()}>
              <Trash2 className="w-3.5 h-3.5" />
              <span>{t("common.delete")}</span>
            </Button>
            <div className="flex-1" />
            <Button onClick={onClose}>{t("common.cancel")}</Button>
            <Button type="submit" form="mongo-edit-doc-form" variant="primary" disabled={saving}>
              {saving ? t("common.saving") : wt("drawer.saveDoc")}
            </Button>
          </>
        )
      }
    >
      {readOnly ? (
        <JsonCodeBlock value={docEditorText} label={wt("label.docJson")} onCopy={onCopy} />
      ) : (
        <form
          id="mongo-edit-doc-form"
          onSubmit={(e) => void onSave(e)}
          className="flex flex-col gap-2.5 h-full"
        >
          <span className="text-[12px] text-muted">
            {wt("drawer.editDocHint1")}
            <code>_id</code>
            {wt("drawer.editDocHint2")}
            <code>$oid</code>
            {wt("drawer.editDocHint3")}
            <code>$date</code>
            {wt("drawer.editDocHint4")}
          </span>
          <textarea
            rows={20}
            spellCheck={false}
            value={docEditorText}
            onChange={(e) => onDocEditorTextChange(e.target.value)}
            className="field-input font-mono text-[12.5px] leading-[1.6] flex-1 min-h-[340px]"
          />
        </form>
      )}
    </SlideDrawer>
  );
}

export interface MongoInsertDocDrawerProps {
  open: boolean;
  onClose: () => void;
  activeDb: string;
  selectedColl: string | null;
  inspect: MongoInspectFn;
  onToast: (message: string, isError?: boolean) => void;
  onInserted: (collection: string) => Promise<void>;
}

export function MongoInsertDocDrawer({
  open,
  onClose,
  activeDb,
  selectedColl,
  inspect,
  onToast,
  onInserted,
}: MongoInsertDocDrawerProps) {
  const { t } = useI18n();
  const wt = useScopedT(mongoMessages);
  const [insertText, setInsertText] = useState(DEFAULT_INSERT_DOC);
  const [insertingDoc, setInsertingDoc] = useState(false);

  const handleInsertDoc = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!selectedColl) return;
    setInsertingDoc(true);
    try {
      JSON.parse(insertText);
      await inspect("insert_doc", { collection: selectedColl, document: insertText });
      onClose();
      onToast(wt("toast.docInserted", { collection: selectedColl }));
      await onInserted(selectedColl);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setInsertingDoc(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={wt("btn.insertDocument")}
      subtitle={selectedColl ? `${activeDb}.${selectedColl}` : activeDb}
      size="md"
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>{t("common.cancel")}</Button>
          <Button
            type="submit"
            form="mongo-insert-doc-form"
            variant="primary"
            disabled={insertingDoc}
          >
            {insertingDoc ? wt("btn.inserting") : wt("btn.insert")}
          </Button>
        </>
      }
    >
      <form
        id="mongo-insert-doc-form"
        onSubmit={(e) => void handleInsertDoc(e)}
        className="flex flex-col gap-2.5"
      >
        <span className="text-[12px] text-muted">
          {wt("drawer.insertHintPrefix")}
          <code>_id</code>
          {wt("drawer.insertHintSuffix")}
        </span>
        <textarea
          autoFocus
          rows={16}
          spellCheck={false}
          value={insertText}
          onChange={(e) => setInsertText(e.target.value)}
          className="field-input font-mono text-[12.5px] leading-[1.6]"
        />
      </form>
    </SlideDrawer>
  );
}
