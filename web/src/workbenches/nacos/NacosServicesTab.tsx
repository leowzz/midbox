import { useMemo } from "react";
import { HeartPulse, Plus, Power, Trash2 } from "lucide-react";
import { Button, SlideDrawer } from "@/components/ui";
import { ResourceTable, type TableColumn } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { nacosMessages } from "@/i18n/workbenches/nacos";
import type { NacosServiceDetail, NacosServiceSummary } from "./types";

interface NacosServicesTabProps {
  services: NacosServiceSummary[];
  total: number;
  query: string;
  onQueryChange: (q: string) => void;
  selectedService: NacosServiceDetail | null;
  onSelectService: (svc: NacosServiceSummary) => void;
  onCloseDrawer: () => void;
  onOpenRegister: (defaultService?: string, defaultGroup?: string) => void;
  onUpdateInstance: (payload: {
    namespace: string;
    group: string;
    service_name: string;
    ip: string;
    port: number;
    cluster: string;
    healthy?: boolean;
    enabled?: boolean;
  }) => Promise<void>;
  onDeregisterInstance: (payload: {
    namespace: string;
    group: string;
    service_name: string;
    ip: string;
    port: number;
    cluster: string;
  }) => Promise<void>;
  onDeleteService: (ns: string, group: string, serviceName: string) => Promise<void>;
}

export function NacosServicesTab({
  services,
  total,
  query,
  onQueryChange,
  selectedService,
  onSelectService,
  onCloseDrawer,
  onOpenRegister,
  onUpdateInstance,
  onDeregisterInstance,
  onDeleteService,
}: NacosServicesTabProps) {
  const { t } = useI18n();
  const nt = useScopedT(nacosMessages);

  const columns: TableColumn<NacosServiceSummary>[] = useMemo(
    () => [
      {
        key: "service_name",
        header: nt("svc.name"),
        render: (r) => <span className="font-mono font-semibold text-ink">{r.service_name}</span>,
      },
      {
        key: "group_name",
        header: nt("svc.group"),
        render: (r) => (
          <span className="px-1.5 py-0.5 rounded bg-subtle border border-line font-mono text-[11px] text-muted">
            {r.group_name}
          </span>
        ),
      },
      {
        key: "cluster_count",
        header: nt("svc.clusters"),
        align: "right",
        render: (r) => <span className="font-mono tnum">{r.cluster_count}</span>,
      },
      {
        key: "instance_count",
        header: nt("svc.instances"),
        align: "right",
        render: (r) => <span className="font-mono tnum">{r.instance_count}</span>,
      },
      {
        key: "healthy",
        header: nt("svc.healthy"),
        align: "right",
        render: (r) => (
          <span
            className={`font-mono tnum font-medium ${
              r.healthy_instance_count > 0 ? "text-ok" : "text-muted"
            }`}
          >
            {r.healthy_instance_count} / {r.instance_count}
          </span>
        ),
      },
      {
        key: "mode",
        header: nt("svc.mode"),
        render: (r) => (
          <div className="flex items-center gap-1 text-[11px] font-mono">
            {r.persistent_count > 0 && (
              <span className="px-1.5 py-0.5 rounded bg-subtle border border-line text-ink">
                {nt("svc.persistent")}:{r.persistent_count}
              </span>
            )}
            {r.ephemeral_count > 0 && (
              <span className="px-1.5 py-0.5 rounded bg-amber-soft text-amber">
                {nt("svc.ephemeral")}:{r.ephemeral_count}
              </span>
            )}
          </div>
        ),
      },
    ],
    [nt],
  );

  const svc = selectedService?.service;
  const instances = selectedService?.instances ?? [];

  return (
    <>
      <ResourceTable
        title={nt("tab.services")}
        filter={query}
        filterPlaceholder={nt("search.services")}
        onFilterChange={onQueryChange}
        summary={`${total}`}
        columns={columns}
        rows={services}
        rowKey={(r) => `${r.namespace_id}:${r.group_name}:${r.service_name}`}
        selectedKey={
          svc ? `${svc.namespace_id}:${svc.group_name}:${svc.service_name}` : null
        }
        onRowClick={onSelectService}
        emptyText={nt("empty.services")}
      />

      <SlideDrawer
        open={Boolean(selectedService)}
        title={svc ? svc.service_name : nt("svc.detailTitle")}
        subtitle={svc ? `${svc.namespace_id} / ${svc.group_name}` : ""}
        size="lg"
        onClose={onCloseDrawer}
        footer={
          svc && (
            <>
              <Button
                variant="danger"
                onClick={() =>
                  void onDeleteService(svc.namespace_id, svc.group_name, svc.service_name)
                }
              >
                <Trash2 className="w-3.5 h-3.5" />
                <span>{nt("svc.deleteService")}</span>
              </Button>
              <Button
                variant="primary"
                onClick={() => onOpenRegister(svc.service_name, svc.group_name)}
              >
                <Plus className="w-3.5 h-3.5" />
                <span>{nt("btn.registerInstance")}</span>
              </Button>
              <Button onClick={onCloseDrawer}>{t("common.close")}</Button>
            </>
          )
        }
      >
        {instances.length === 0 ? (
          <div className="text-[13px] text-muted py-6 text-center">{nt("empty.instances")}</div>
        ) : (
          <div className="flex flex-col gap-2.5">
            {instances.map((inst) => (
              <div
                key={inst.instanceId}
                className="border border-line rounded-[9px] bg-subtle p-3 flex flex-col gap-2"
              >
                <div className="flex items-center justify-between gap-2 flex-wrap">
                  <div className="flex items-center gap-2 font-mono text-[13px]">
                    <span
                      className={`w-2 h-2 rounded-full ${
                        inst.healthy && inst.enabled ? "bg-ok" : "bg-err"
                      }`}
                    />
                    <strong className="text-ink">
                      {inst.ip}:{inst.port}
                    </strong>
                    <span className="px-1.5 py-0.5 rounded bg-surface border border-line text-[11px] text-muted">
                      {inst.clusterName}
                    </span>
                    <span className="text-[11px] text-muted">w={inst.weight}</span>
                    <span className="px-1.5 py-0.5 rounded bg-surface border border-line text-[10.5px] text-muted">
                      {inst.ephemeral ? nt("svc.ephemeral") : nt("svc.persistent")}
                    </span>
                  </div>
                  {svc && (
                    <div className="flex items-center gap-1">
                      <Button
                        size="xs"
                        onClick={() =>
                          void onUpdateInstance({
                            namespace: svc.namespace_id,
                            group: svc.group_name,
                            service_name: svc.service_name,
                            ip: inst.ip,
                            port: inst.port,
                            cluster: inst.clusterName,
                            healthy: !inst.healthy,
                          })
                        }
                      >
                        <HeartPulse className="w-3 h-3" />
                        <span>
                          {inst.healthy ? nt("btn.markUnhealthy") : nt("btn.markHealthy")}
                        </span>
                      </Button>
                      <Button
                        size="xs"
                        onClick={() =>
                          void onUpdateInstance({
                            namespace: svc.namespace_id,
                            group: svc.group_name,
                            service_name: svc.service_name,
                            ip: inst.ip,
                            port: inst.port,
                            cluster: inst.clusterName,
                            enabled: !inst.enabled,
                          })
                        }
                      >
                        <Power className="w-3 h-3" />
                        <span>{inst.enabled ? nt("btn.disable") : nt("btn.enable")}</span>
                      </Button>
                      <Button
                        size="xs"
                        variant="danger"
                        onClick={() =>
                          void onDeregisterInstance({
                            namespace: svc.namespace_id,
                            group: svc.group_name,
                            service_name: svc.service_name,
                            ip: inst.ip,
                            port: inst.port,
                            cluster: inst.clusterName,
                          })
                        }
                      >
                        <Trash2 className="w-3 h-3" />
                      </Button>
                    </div>
                  )}
                </div>
                {inst.metadata && Object.keys(inst.metadata).length > 0 && (
                  <div className="flex flex-wrap gap-1.5">
                    {Object.entries(inst.metadata).map(([k, v]) => (
                      <span
                        key={k}
                        className="px-1.5 py-0.5 rounded bg-surface border border-line font-mono text-[11px] text-muted"
                      >
                        {k}={v}
                      </span>
                    ))}
                  </div>
                )}
              </div>
            ))}
          </div>
        )}
      </SlideDrawer>
    </>
  );
}
