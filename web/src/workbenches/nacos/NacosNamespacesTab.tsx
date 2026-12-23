import { useMemo, useState } from "react";
import { Pencil, Trash2 } from "lucide-react";
import { Button } from "@/components/ui";
import { ResourceTable, type TableColumn } from "@/components/workbench";
import { useScopedT } from "@/i18n";
import { nacosMessages } from "@/i18n/workbenches/nacos";
import type { NacosNamespace } from "./types";

interface NacosNamespacesTabProps {
  namespaces: NacosNamespace[];
  selectedNs: string;
  onSelectNs: (ns: string) => void;
  onEditNs: (ns: NacosNamespace) => void;
  onDeleteNs: (ns: NacosNamespace) => void;
}

export function NacosNamespacesTab({
  namespaces,
  selectedNs,
  onSelectNs,
  onEditNs,
  onDeleteNs,
}: NacosNamespacesTabProps) {
  const nt = useScopedT(nacosMessages);
  const [filter, setFilter] = useState("");

  const filtered = useMemo(() => {
    const q = filter.trim().toLowerCase();
    if (!q) return namespaces;
    return namespaces.filter(
      (n) =>
        n.namespace.toLowerCase().includes(q) ||
        n.namespaceShowName.toLowerCase().includes(q) ||
        (n.namespaceDesc || "").toLowerCase().includes(q),
    );
  }, [namespaces, filter]);

  const columns: TableColumn<NacosNamespace>[] = useMemo(
    () => [
      {
        key: "namespace",
        header: nt("ns.id"),
        render: (r) => (
          <div className="flex items-center gap-2">
            <span className="font-mono font-semibold text-ink">
              {r.namespace || "public"}
            </span>
            <span className="px-1.5 py-0.5 rounded bg-subtle border border-line text-[10.5px] text-muted">
              {r.namespace === "" ? nt("ns.builtin") : nt("ns.custom")}
            </span>
          </div>
        ),
      },
      {
        key: "name",
        header: nt("ns.name"),
        render: (r) => <span className="text-ink">{r.namespaceShowName}</span>,
      },
      {
        key: "desc",
        header: nt("ns.desc"),
        render: (r) => <span className="text-muted text-[12.5px]">{r.namespaceDesc || "—"}</span>,
      },
      {
        key: "configs",
        header: nt("ns.configs"),
        align: "right",
        render: (r) => <span className="font-mono tnum">{r.config_count}</span>,
      },
      {
        key: "services",
        header: nt("ns.services"),
        align: "right",
        render: (r) => <span className="font-mono tnum">{r.service_count}</span>,
      },
      {
        key: "actions",
        header: "",
        align: "right",
        render: (r) => (
          <div
            className="flex items-center justify-end gap-1"
            onClick={(e) => e.stopPropagation()}
          >
            <Button size="xs" onClick={() => onEditNs(r)}>
              <Pencil className="w-3 h-3" />
            </Button>
            {r.namespace !== "" && (
              <Button size="xs" variant="danger" onClick={() => onDeleteNs(r)}>
                <Trash2 className="w-3 h-3" />
              </Button>
            )}
          </div>
        ),
      },
    ],
    [nt, onEditNs, onDeleteNs],
  );

  return (
    <ResourceTable
      title={nt("tab.namespaces")}
      filter={filter}
      filterPlaceholder={nt("search.namespaces")}
      onFilterChange={setFilter}
      summary={`${filtered.length}`}
      columns={columns}
      rows={filtered}
      rowKey={(r) => r.namespace || "__public__"}
      selectedKey={selectedNs || "__public__"}
      onRowClick={(r) => onSelectNs(r.namespace)}
    />
  );
}
