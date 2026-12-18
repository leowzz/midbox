import { useMemo, type ReactNode } from "react";
import { Copy } from "lucide-react";
import { Button } from "@/components/ui";
import { useI18n } from "@/i18n";
import {
  detectCodeLanguage,
  highlightCode,
  type CodeLanguage,
} from "./syntaxHighlight";

export type { CodeLanguage };

export function JsonCodeBlock({
  value,
  label,
  language,
  onCopy,
  maxHeight,
}: {
  value: unknown;
  label?: string;
  language?: CodeLanguage;
  onCopy?: (text: string) => void;
  maxHeight?: string;
}) {
  const { t } = useI18n();
  const { formatted, isJson } = useMemo(() => {
    if (typeof value === "string") {
      try {
        const parsed = JSON.parse(value);
        if (parsed !== null && typeof parsed === "object") {
          return { formatted: JSON.stringify(parsed, null, 2), isJson: true };
        }
      } catch {
        // plain string or code snippet
      }
      return { formatted: value, isJson: false };
    }
    return { formatted: JSON.stringify(value, null, 2) ?? "", isJson: true };
  }, [value]);

  const resolvedLang = useMemo(
    () => language ?? detectCodeLanguage(label, formatted, isJson),
    [language, label, formatted, isJson],
  );

  const tokens = useMemo(
    () => highlightCode(formatted, resolvedLang),
    [formatted, resolvedLang],
  );

  return (
    <div className="bg-code border border-line rounded-[8px] overflow-hidden flex flex-col">
      {(label || onCopy) && (
        <div className="flex items-center justify-between gap-2 px-3 py-1.5 border-b border-line bg-subtle text-[11px] text-faint font-mono">
          <span>{label ?? (isJson ? "JSON" : "TEXT")}</span>
          {onCopy && (
            <Button size="xs" variant="subtle" onClick={() => onCopy(formatted)}>
              <Copy className="w-3 h-3" />
              <span>{t("common.copy")}</span>
            </Button>
          )}
        </div>
      )}
      <pre
        className={`m-0 px-3.5 py-3 font-mono text-[12.5px] leading-[1.58] whitespace-pre-wrap break-words overflow-auto text-ink ${
          maxHeight ?? ""
        }`}
      >
        {resolvedLang === "plain"
          ? formatted
          : tokens.map((tok, idx) =>
              tok.kind === "plain" ? (
                tok.text
              ) : (
                <span key={idx} className={`syn-${tok.kind}`}>
                  {tok.text}
                </span>
              ),
            )}
      </pre>
    </div>
  );
}

export function KeyValueTable({
  rows,
  keyHeader,
  valueHeader,
}: {
  rows: Array<{ key: string; value: ReactNode }>;
  keyHeader?: string;
  valueHeader?: string;
}) {
  const { t } = useI18n();
  const resolvedKeyHeader = keyHeader ?? t("common.field");
  const resolvedValueHeader = valueHeader ?? t("common.value");
  return (
    <div className="border border-line rounded-[8px] overflow-x-auto bg-surface">
      <table className="w-full border-collapse font-mono text-[12.5px]">
        <thead>
          <tr>
            <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em] w-[34%]">
              {resolvedKeyHeader}
            </th>
            <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
              {resolvedValueHeader}
            </th>
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => (
            <tr key={row.key} className="hover:bg-hover/60 transition-colors">
              <td className="px-3 py-2 border-b border-line/70 align-top text-muted break-all">
                {row.key}
              </td>
              <td className="px-3 py-2 border-b border-line/70 align-top text-ink break-all">
                {row.value}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export interface TableColumn<T> {
  key: string;
  header: string;
  width?: string;
  align?: "left" | "right";
  render: (row: T, index: number) => ReactNode;
}

export function StructuredTable<T>({
  columns,
  rows,
  rowKey,
  selectedKey,
  onRowClick,
  emptyText,
}: {
  columns: TableColumn<T>[];
  rows: T[];
  rowKey: (row: T, index: number) => string;
  selectedKey?: string | null;
  onRowClick?: (row: T) => void;
  emptyText?: string;
}) {
  const { t } = useI18n();
  if (rows.length === 0) {
    return (
      <div className="border border-line rounded-[8px] px-4 py-8 text-center text-[12.5px] text-faint bg-surface">
        {emptyText ?? t("common.noRecords")}
      </div>
    );
  }

  return (
    <div className="border border-line rounded-[8px] overflow-x-auto bg-surface">
      <table className="w-full border-collapse font-mono text-[12.5px] tnum">
        <thead>
          <tr>
            {columns.map((col) => (
              <th
                key={col.key}
                style={col.width ? { width: col.width } : undefined}
                className={`sticky top-0 z-[1] px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em] whitespace-nowrap ${
                  col.align === "right" ? "text-right" : "text-left"
                }`}
              >
                {col.header}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((row, idx) => {
            const k = rowKey(row, idx);
            const selected = selectedKey !== undefined && selectedKey === k;
            return (
              <tr
                key={k}
                onClick={onRowClick ? () => onRowClick(row) : undefined}
                className={`transition-colors ${
                  onRowClick ? "cursor-pointer" : ""
                } ${
                  selected
                    ? "bg-hover shadow-[inset_3px_0_0_var(--accent)]"
                    : "hover:bg-hover/65"
                }`}
              >
                {columns.map((col) => (
                  <td
                    key={col.key}
                    className={`px-3 py-2 border-b border-line/70 align-top ${
                      col.align === "right" ? "text-right" : "text-left"
                    }`}
                  >
                    {col.render(row, idx)}
                  </td>
                ))}
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
