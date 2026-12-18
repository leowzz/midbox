import { useEffect, useState } from "react";
import { Copy, KeyRound, Link2, ListTree } from "lucide-react";
import { Button, Modal, SlideDrawer } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";
import type { SqlResultColumn, SqlTableSchemaResult } from "../types";
import { formatSqlCell, isValidDatabaseName, rowToObject } from "../utils";

export function SqlSchemaView({
  schema,
  loading,
}: {
  schema: SqlTableSchemaResult | null;
  loading: boolean;
}) {
  const wt = useScopedT(sqlMessages);

  if (loading && !schema) {
    return (
      <div className="py-10 text-center text-[12.5px] text-faint">...</div>
    );
  }

  if (!schema) return null;

  const columns = schema.columns || [];
  const indexes = schema.indexes || [];
  const foreignKeys = schema.foreign_keys || [];

  return (
    <div className="flex flex-col gap-5">
      {/* Columns */}
      <section className="flex flex-col gap-2">
        <div className="flex items-center gap-1.5 text-[12px] font-semibold text-ink">
          <ListTree className="w-3.5 h-3.5 text-muted" />
          <span>{wt("schema.columns", { count: columns.length })}</span>
        </div>
        <div className="border border-line rounded-[8px] overflow-x-auto bg-surface">
          <table className="w-full border-collapse font-mono text-[12px]">
            <thead>
              <tr>
                <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                  {wt("schema.colName")}
                </th>
                <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                  {wt("schema.colType")}
                </th>
                <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                  {wt("schema.colNull")}
                </th>
                <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                  {wt("schema.colDefault")}
                </th>
              </tr>
            </thead>
            <tbody>
              {columns.map((col) => (
                <tr key={col.name} className="hover:bg-hover/60 transition-colors">
                  <td className="px-3 py-2 border-b border-line/70 text-ink font-medium whitespace-nowrap">
                    <span className="inline-flex items-center gap-1.5">
                      <span>{col.name}</span>
                      {col.primary_key && (
                        <span className="text-[9.5px] font-semibold uppercase px-1.5 py-[1px] rounded-[4px] bg-warn-soft text-warn">
                          {wt("schema.pk")}
                        </span>
                      )}
                    </span>
                  </td>
                  <td className="px-3 py-2 border-b border-line/70 text-muted whitespace-nowrap">
                    {col.data_type}
                  </td>
                  <td className="px-3 py-2 border-b border-line/70 whitespace-nowrap">
                    <span
                      className={`text-[10.5px] px-1.5 py-[1px] rounded-[4px] ${
                        col.nullable
                          ? "bg-subtle text-faint"
                          : "bg-code border border-line text-ink font-medium"
                      }`}
                    >
                      {col.nullable ? wt("schema.nullable") : wt("schema.notNull")}
                    </span>
                  </td>
                  <td className="px-3 py-2 border-b border-line/70 text-muted break-all">
                    {col.default_value ? (
                      <code className="text-[11.5px] text-ink/90">{col.default_value}</code>
                    ) : (
                      <span className="text-faint">-</span>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      {/* Indexes */}
      <section className="flex flex-col gap-2">
        <div className="flex items-center gap-1.5 text-[12px] font-semibold text-ink">
          <KeyRound className="w-3.5 h-3.5 text-muted" />
          <span>{wt("schema.indexes", { count: indexes.length })}</span>
        </div>
        {indexes.length === 0 ? (
          <div className="border border-line rounded-[8px] px-3.5 py-3 text-[12px] text-faint bg-surface">
            {wt("schema.noIndexes")}
          </div>
        ) : (
          <div className="border border-line rounded-[8px] overflow-x-auto bg-surface">
            <table className="w-full border-collapse font-mono text-[12px]">
              <thead>
                <tr>
                  <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                    {wt("schema.idxName")}
                  </th>
                  <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                    {wt("schema.idxFlags")}
                  </th>
                  <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                    {wt("schema.idxDef")}
                  </th>
                </tr>
              </thead>
              <tbody>
                {indexes.map((idx) => (
                  <tr key={idx.name} className="hover:bg-hover/60 transition-colors">
                    <td className="px-3 py-2 border-b border-line/70 text-ink font-medium whitespace-nowrap">
                      {idx.name}
                    </td>
                    <td className="px-3 py-2 border-b border-line/70 whitespace-nowrap">
                      <div className="flex items-center gap-1">
                        {idx.primary && (
                          <span className="text-[9.5px] uppercase font-semibold px-1.5 py-[1px] rounded-[4px] bg-warn-soft text-warn">
                            {wt("schema.primary")}
                          </span>
                        )}
                        {idx.unique && !idx.primary && (
                          <span className="text-[9.5px] uppercase font-semibold px-1.5 py-[1px] rounded-[4px] bg-ok-soft text-ok">
                            {wt("schema.unique")}
                          </span>
                        )}
                        {!idx.primary && !idx.unique && (
                          <span className="text-faint">-</span>
                        )}
                      </div>
                    </td>
                    <td className="px-3 py-2 border-b border-line/70 text-muted text-[11.5px] break-all">
                      {idx.definition}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      {/* Foreign Keys */}
      <section className="flex flex-col gap-2">
        <div className="flex items-center gap-1.5 text-[12px] font-semibold text-ink">
          <Link2 className="w-3.5 h-3.5 text-muted" />
          <span>{wt("schema.foreignKeys", { count: foreignKeys.length })}</span>
        </div>
        {foreignKeys.length === 0 ? (
          <div className="border border-line rounded-[8px] px-3.5 py-3 text-[12px] text-faint bg-surface">
            {wt("schema.noForeignKeys")}
          </div>
        ) : (
          <div className="border border-line rounded-[8px] overflow-x-auto bg-surface">
            <table className="w-full border-collapse font-mono text-[12px]">
              <thead>
                <tr>
                  <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                    {wt("schema.fkName")}
                  </th>
                  <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                    {wt("schema.fkColumn")}
                  </th>
                  <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                    {wt("schema.fkRef")}
                  </th>
                </tr>
              </thead>
              <tbody>
                {foreignKeys.map((fk) => (
                  <tr
                    key={`${fk.name}-${fk.column}-${fk.ref_column}`}
                    className="hover:bg-hover/60 transition-colors"
                  >
                    <td className="px-3 py-2 border-b border-line/70 text-ink font-medium whitespace-nowrap">
                      {fk.name}
                    </td>
                    <td className="px-3 py-2 border-b border-line/70 text-ink whitespace-nowrap">
                      {fk.column}
                    </td>
                    <td className="px-3 py-2 border-b border-line/70 text-muted whitespace-nowrap">
                      {fk.ref_table}.{fk.ref_column}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </div>
  );
}

export function SqlRowDetailDrawer({
  open,
  subtitle,
  columns,
  row,
  onClose,
  onCopy,
}: {
  open: boolean;
  subtitle?: string;
  columns: SqlResultColumn[];
  row: unknown[] | null;
  onClose: () => void;
  onCopy: (text: string) => void;
}) {
  const wt = useScopedT(sqlMessages);

  if (!row) return null;

  const rowObj = rowToObject(columns, row);
  const kvRows = columns.map((col, idx) => {
    const val = row[idx];
    const cell = formatSqlCell(val);
    return {
      key: col.type_name ? `${col.name} (${col.type_name})` : col.name,
      value: cell.isNull ? (
        <span className="italic text-faint">NULL</span>
      ) : cell.isJson || cell.isLong ? (
        <pre className="m-0 whitespace-pre-wrap break-words text-[12px] leading-relaxed bg-code border border-line rounded-[6px] px-2.5 py-2">
          {cell.raw}
        </pre>
      ) : (
        <span>{cell.raw}</span>
      ),
    };
  });

  return (
    <SlideDrawer
      open={open}
      onClose={onClose}
      title={wt("drawer.rowTitle")}
      subtitle={subtitle}
      size="md"
      headerActions={
        <Button size="xs" onClick={() => onCopy(JSON.stringify(rowObj, null, 2))}>
          <Copy className="w-3 h-3" />
          <span>{wt("drawer.copyRowJson")}</span>
        </Button>
      }
    >
      <div className="flex flex-col gap-4">
        <KeyValueTable rows={kvRows} />
        <JsonCodeBlock
          value={rowObj}
          label={wt("drawer.jsonPreview")}
          onCopy={onCopy}
          maxHeight="max-h-[260px]"
        />
      </div>
    </SlideDrawer>
  );
}

export function SqlCreateDbModal({
  open,
  subtitle,
  onClose,
  onCreate,
}: {
  open: boolean;
  subtitle?: string;
  onClose: () => void;
  onCreate: (name: string) => Promise<void>;
}) {
  const { t } = useI18n();
  const wt = useScopedT(sqlMessages);
  const [name, setName] = useState("");
  const [submitting, setSubmitting] = useState(false);

  useEffect(() => {
    if (open) {
      setName("");
    }
  }, [open]);

  const trimmed = name.trim();
  const valid = isValidDatabaseName(trimmed);
  const formId = "sql-create-db-form";

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!valid || submitting) return;
    setSubmitting(true);
    try {
      await onCreate(trimmed);
      setName("");
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <SlideDrawer
      open={open}
      title={wt("modal.createDbTitle")}
      subtitle={subtitle}
      size="sm"
      onClose={() => {
        if (!submitting) onClose();
      }}
      footer={
        <>
          <Button onClick={onClose} disabled={submitting}>
            {t("common.cancel")}
          </Button>
          <Button type="submit" form={formId} variant="primary" disabled={!valid || submitting}>
            {submitting ? wt("modal.creating") : wt("modal.createDbBtn")}
          </Button>
        </>
      }
    >
      <form id={formId} onSubmit={(e) => void handleSubmit(e)} className="flex flex-col gap-4">
        <label className="flex flex-col gap-1.5">
          <span className="text-[12.5px] font-medium text-ink">
            {wt("modal.dbNameLabel")}
          </span>
          <input
            type="text"
            autoFocus
            value={name}
            onChange={(e) => setName(e.target.value)}
            placeholder={wt("modal.dbNamePlaceholder")}
            className="field-input font-mono w-full"
          />
          <span
            className={`text-[11.5px] ${
              trimmed && !valid ? "text-err" : "text-faint"
            }`}
          >
            {wt("modal.dbNameHint")}
          </span>
        </label>
      </form>
    </SlideDrawer>
  );
}

export function SqlDropDbModal({
  dbName,
  onClose,
  onConfirm,
}: {
  dbName: string | null;
  onClose: () => void;
  onConfirm: (name: string) => Promise<void>;
}) {
  const { t } = useI18n();
  const wt = useScopedT(sqlMessages);
  const [dropping, setDropping] = useState(false);

  const handleConfirm = async () => {
    if (!dbName || dropping) return;
    setDropping(true);
    try {
      await onConfirm(dbName);
    } finally {
      setDropping(false);
    }
  };

  return (
    <Modal open={Boolean(dbName)} title={wt("modal.dropDbTitle")} onClose={onClose}>
      <div className="p-[18px] flex flex-col gap-4">
        <p className="m-0 text-[13px] text-muted leading-relaxed">
          {dbName ? wt("modal.dropDbPrompt", { name: dbName }) : ""}
        </p>
        <div className="flex items-center justify-end gap-2">
          <Button onClick={onClose} disabled={dropping}>
            {t("common.cancel")}
          </Button>
          <Button variant="danger" onClick={() => void handleConfirm()} disabled={dropping}>
            {dropping ? wt("modal.dropping") : wt("modal.dropDbBtn")}
          </Button>
        </div>
      </div>
    </Modal>
  );
}
