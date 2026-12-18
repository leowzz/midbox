import { Database, Plus, RefreshCw, Trash2 } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, IconButton } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";
import type { SqlDatabaseEntry } from "../types";

interface DatabaseBarProps {
  activeDb: string;
  dbOptions: SqlDatabaseEntry[];
  schemas: string[];
  selectedSchema: string;
  canDropActiveDb: boolean;
  onSelectDb: (db: string) => void;
  onSelectSchema: (schema: string) => void;
  onOpenCreateDb: () => void;
  onOpenDropDb: () => void;
  onRefresh: () => void;
}

export function DatabaseBar({
  activeDb,
  dbOptions,
  schemas,
  selectedSchema,
  canDropActiveDb,
  onSelectDb,
  onSelectSchema,
  onOpenCreateDb,
  onOpenDropDb,
  onRefresh,
}: DatabaseBarProps) {
  const { t } = useI18n();
  const wt = useScopedT(sqlMessages);

  return (
    <div className="flex items-center justify-between gap-2 flex-wrap px-3 py-2 bg-surface border border-line rounded-[10px] shadow-xs shrink-0">
      <div className="flex items-center gap-2 flex-wrap min-w-0">
        <div className="flex items-center gap-1.5">
          <Database className="w-3.5 h-3.5 text-muted shrink-0" />
          <select
            aria-label={wt("browser.dbSelectAria")}
            value={activeDb}
            onChange={(e) => onSelectDb(e.target.value)}
            className="field-input font-mono h-7 !py-0 !px-2 text-[12px] min-w-[150px]"
          >
            {dbOptions.map((d) => (
              <option key={d.name} value={d.name}>
                {d.name} ({d.tables_count} · {formatBytes(d.size_bytes)})
              </option>
            ))}
          </select>
          <Button size="sm" onClick={onOpenCreateDb}>
            <Plus className="w-3.5 h-3.5" />
            <span>{wt("browser.newDb")}</span>
          </Button>
          {canDropActiveDb && (
            <IconButton
              subtle
              onClick={onOpenDropDb}
              title={wt("browser.dropDb", { name: activeDb })}
              aria-label={wt("browser.dropDb", { name: activeDb })}
            >
              <Trash2 className="w-3.5 h-3.5 text-err" />
            </IconButton>
          )}
        </div>

        {schemas.length > 1 && (
          <select
            aria-label={wt("browser.schemaSelectAria")}
            value={selectedSchema}
            onChange={(e) => onSelectSchema(e.target.value)}
            className="field-input font-mono h-7 !py-0 !px-2 text-[12px]"
          >
            <option value="">schema: {t("common.all")}</option>
            {schemas.map((s) => (
              <option key={s} value={s}>
                schema: {s}
              </option>
            ))}
          </select>
        )}
      </div>

      <IconButton
        subtle
        onClick={onRefresh}
        title={wt("browser.refreshTables")}
        aria-label={wt("browser.refreshTables")}
      >
        <RefreshCw className="w-3.5 h-3.5" />
      </IconButton>
    </div>
  );
}
