import { useCallback, useEffect, useRef, useState } from "react";
import { api } from "@/api/client";
import { useScopedT } from "@/i18n";
import { nacosMessages } from "@/i18n/workbenches/nacos";
import {
  configItemId,
  parseConfigItemId,
  type NacosConfigDetail,
  type NacosConfigSummary,
  type NacosNamespace,
  type NacosOverview,
  type NacosServiceDetail,
  type NacosServiceSummary,
  type NacosTab,
} from "./types";

interface UseNacosStateProps {
  project: string;
  running: boolean;
  activeTab: NacosTab;
  onToast: (msg: string, isError?: boolean) => void;
  onRefresh: () => Promise<void>;
}

export function useNacosState({
  project,
  running,
  activeTab,
  onToast,
  onRefresh,
}: UseNacosStateProps) {
  const nt = useScopedT(nacosMessages);
  const reqIdRef = useRef(0);
  const detailReqIdRef = useRef(0);

  const [overview, setOverview] = useState<NacosOverview | null>(null);
  const [namespaces, setNamespaces] = useState<NacosNamespace[]>([]);
  const [selectedNs, setSelectedNs] = useState<string>("");
  const [selectedGroup, setSelectedGroup] = useState<string>("");
  const [groups, setGroups] = useState<string[]>([]);

  const [configs, setConfigs] = useState<NacosConfigSummary[]>([]);
  const [configsTotal, setConfigsTotal] = useState(0);
  const [configQuery, setConfigQuery] = useState("");
  const [selectedConfigId, setSelectedConfigId] = useState<string | null>(null);
  const [configDetail, setConfigDetail] = useState<NacosConfigDetail | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);

  const [services, setServices] = useState<NacosServiceSummary[]>([]);
  const [servicesTotal, setServicesTotal] = useState(0);
  const [serviceQuery, setServiceQuery] = useState("");
  const [selectedService, setSelectedService] = useState<NacosServiceDetail | null>(null);

  const [loading, setLoading] = useState(false);

  // Reset state on workspace change or stop
  useEffect(() => {
    reqIdRef.current += 1;
    detailReqIdRef.current += 1;
    setOverview(null);
    setNamespaces([]);
    setSelectedNs("");
    setSelectedGroup("");
    setGroups([]);
    setConfigs([]);
    setConfigsTotal(0);
    setSelectedConfigId(null);
    setConfigDetail(null);
    setServices([]);
    setServicesTotal(0);
    setSelectedService(null);
  }, [project, running]);

  const loadConfigDetail = useCallback(
    async (ns: string, id: string | null) => {
      if (!running || !id) {
        setConfigDetail(null);
        return;
      }
      const rid = ++detailReqIdRef.current;
      const { group, dataId } = parseConfigItemId(id);
      setDetailLoading(true);
      try {
        const res = await api.inspectService<NacosConfigDetail>(project, "nacos", "config.get", {
          namespace: ns,
          group,
          data_id: dataId,
        });
        if (rid === detailReqIdRef.current) {
          setConfigDetail(res);
        }
      } catch {
        if (rid === detailReqIdRef.current) {
          setConfigDetail(null);
        }
      } finally {
        if (rid === detailReqIdRef.current) {
          setDetailLoading(false);
        }
      }
    },
    [project, running],
  );

  const loadAll = useCallback(
    async (silent = false) => {
      if (!running) return;
      const rid = ++reqIdRef.current;
      if (!silent) setLoading(true);
      try {
        const [ov, nsRes, cfgRes, svcRes] = await Promise.all([
          api.inspectService<NacosOverview>(project, "nacos", "overview"),
          api.inspectService<{ namespaces: NacosNamespace[] }>(project, "nacos", "namespaces"),
          api.inspectService<{
            total: number;
            groups: string[];
            configs: NacosConfigSummary[];
          }>(project, "nacos", "configs", {
            namespace: selectedNs,
            group: selectedGroup,
            q: configQuery,
            limit: 300,
          }),
          api.inspectService<{
            total: number;
            services: NacosServiceSummary[];
          }>(project, "nacos", "services", {
            namespace: selectedNs || "public",
            q: serviceQuery,
            limit: 300,
          }),
        ]);
        if (rid !== reqIdRef.current) return;
        setOverview(ov);
        const nsList = nsRes.namespaces ?? [];
        setNamespaces(nsList);
        setGroups(cfgRes.groups ?? []);
        const cfgList = cfgRes.configs ?? [];
        setConfigs(cfgList);
        setConfigsTotal(cfgRes.total ?? cfgList.length);
        setServices(svcRes.services ?? []);
        setServicesTotal(svcRes.total ?? 0);

        setSelectedConfigId((prev) => {
          if (prev && cfgList.some((c) => configItemId(c.group, c.data_id) === prev)) {
            return prev;
          }
          return cfgList.length > 0 ? configItemId(cfgList[0].group, cfgList[0].data_id) : null;
        });
      } catch (err) {
        if (!silent && rid === reqIdRef.current) {
          onToast(err instanceof Error ? err.message : String(err), true);
        }
      } finally {
        if (!silent && rid === reqIdRef.current) {
          setLoading(false);
        }
      }
    },
    [project, running, selectedNs, selectedGroup, configQuery, serviceQuery, onToast],
  );

  useEffect(() => {
    if (running) {
      void loadAll(false);
    }
  }, [running, activeTab, selectedNs, selectedGroup, configQuery, serviceQuery, loadAll]);

  useEffect(() => {
    void loadConfigDetail(selectedNs, selectedConfigId);
  }, [selectedNs, selectedConfigId, loadConfigDetail]);

  const handlePublishConfig = useCallback(
    async (payload: {
      namespace?: string;
      group: string;
      data_id: string;
      content: string;
      type: string;
      desc?: string;
      app_name?: string;
      tags?: string;
    }) => {
      const targetNs = payload.namespace !== undefined ? payload.namespace : selectedNs;
      await api.inspectService(project, "nacos", "config.publish", {
        ...payload,
        namespace: targetNs,
      });
      onToast(nt("toast.configSaved", { dataId: payload.data_id }));
      const nextId = configItemId(payload.group || "DEFAULT_GROUP", payload.data_id);
      if (targetNs !== selectedNs) {
        setSelectedNs(targetNs);
      }
      setSelectedConfigId(nextId);
      await loadAll(true);
      await loadConfigDetail(targetNs, nextId);
      await onRefresh();
    },
    [project, selectedNs, onToast, nt, loadAll, loadConfigDetail, onRefresh],
  );

  const handleDeleteConfig = useCallback(
    async (group: string, dataId: string) => {
      await api.inspectService(project, "nacos", "config.delete", {
        namespace: selectedNs,
        group,
        data_id: dataId,
      });
      onToast(nt("toast.configDeleted", { dataId }));
      setSelectedConfigId(null);
      setConfigDetail(null);
      await loadAll(true);
      await onRefresh();
    },
    [project, selectedNs, onToast, nt, loadAll, onRefresh],
  );

  const handleRollback = useCallback(
    async (nid: number) => {
      await api.inspectService(project, "nacos", "config.rollback", { nid });
      onToast(nt("toast.rolledBack", { nid }));
      await loadAll(true);
      await loadConfigDetail(selectedNs, selectedConfigId);
      await onRefresh();
    },
    [project, selectedNs, selectedConfigId, onToast, nt, loadAll, loadConfigDetail, onRefresh],
  );

  const loadServiceDetail = useCallback(
    async (ns: string, group: string, serviceName: string) => {
      try {
        const res = await api.inspectService<NacosServiceDetail>(project, "nacos", "service.get", {
          namespace: ns || "public",
          group,
          service_name: serviceName,
        });
        setSelectedService(res);
      } catch (err) {
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [project, onToast],
  );

  const handleRegisterInstance = useCallback(
    async (payload: {
      service_name: string;
      group: string;
      ip: string;
      port: number;
      cluster: string;
      weight: number;
      ephemeral: boolean;
      metadata?: Record<string, string>;
    }) => {
      const ns = selectedNs || "public";
      await api.inspectService(project, "nacos", "instance.register", {
        namespace: ns,
        ...payload,
      });
      onToast(nt("toast.instanceRegistered", { ip: payload.ip, port: payload.port }));
      await loadAll(true);
      if (
        selectedService &&
        selectedService.service.service_name === payload.service_name &&
        selectedService.service.group_name === (payload.group || "DEFAULT_GROUP")
      ) {
        await loadServiceDetail(ns, payload.group || "DEFAULT_GROUP", payload.service_name);
      }
      await onRefresh();
    },
    [project, selectedNs, selectedService, onToast, nt, loadAll, loadServiceDetail, onRefresh],
  );

  const handleUpdateInstance = useCallback(
    async (payload: {
      namespace: string;
      group: string;
      service_name: string;
      ip: string;
      port: number;
      cluster: string;
      healthy?: boolean;
      enabled?: boolean;
    }) => {
      await api.inspectService(project, "nacos", "instance.update", payload);
      onToast(nt("toast.instanceUpdated"));
      await loadAll(true);
      await loadServiceDetail(payload.namespace, payload.group, payload.service_name);
    },
    [project, onToast, nt, loadAll, loadServiceDetail],
  );

  const handleDeregisterInstance = useCallback(
    async (payload: {
      namespace: string;
      group: string;
      service_name: string;
      ip: string;
      port: number;
      cluster: string;
    }) => {
      await api.inspectService(project, "nacos", "instance.deregister", payload);
      onToast(nt("toast.instanceRemoved", { ip: payload.ip, port: payload.port }));
      await loadAll(true);
      await loadServiceDetail(payload.namespace, payload.group, payload.service_name);
      await onRefresh();
    },
    [project, onToast, nt, loadAll, loadServiceDetail, onRefresh],
  );

  const handleDeleteService = useCallback(
    async (ns: string, group: string, serviceName: string) => {
      await api.inspectService(project, "nacos", "service.delete", {
        namespace: ns || "public",
        group,
        service_name: serviceName,
        force: true,
      });
      onToast(nt("toast.serviceDeleted", { name: serviceName }));
      setSelectedService(null);
      await loadAll(true);
      await onRefresh();
    },
    [project, onToast, nt, loadAll, onRefresh],
  );

  const handleCreateNamespace = useCallback(
    async (payload: { namespace: string; name: string; desc: string }) => {
      await api.inspectService(project, "nacos", "namespace.create", payload);
      onToast(nt("toast.nsCreated", { name: payload.name || payload.namespace }));
      await loadAll(true);
      await onRefresh();
    },
    [project, onToast, nt, loadAll, onRefresh],
  );

  const handleUpdateNamespace = useCallback(
    async (payload: { namespace: string; name: string; desc: string }) => {
      await api.inspectService(project, "nacos", "namespace.update", payload);
      onToast(nt("toast.nsUpdated"));
      await loadAll(true);
    },
    [project, onToast, nt, loadAll],
  );

  const handleDeleteNamespace = useCallback(
    async (ns: NacosNamespace) => {
      await api.inspectService(project, "nacos", "namespace.delete", { namespace: ns.namespace });
      onToast(nt("toast.nsDeleted", { name: ns.namespaceShowName }));
      if (selectedNs === ns.namespace) {
        setSelectedNs("");
      }
      await loadAll(true);
      await onRefresh();
    },
    [project, selectedNs, onToast, nt, loadAll, onRefresh],
  );

  const handleSeedDemo = useCallback(async () => {
    try {
      await api.inspectService(project, "nacos", "seed_demo");
      onToast(nt("toast.seeded"));
      await loadAll(false);
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [project, onToast, nt, loadAll, onRefresh]);

  const handleClearAll = useCallback(async () => {
    await api.inspectService(project, "nacos", "clear");
    onToast(nt("toast.cleared"));
    setSelectedNs("");
    setSelectedGroup("");
    setSelectedConfigId(null);
    setConfigDetail(null);
    setSelectedService(null);
    await loadAll(false);
    await onRefresh();
  }, [project, onToast, nt, loadAll, onRefresh]);

  return {
    overview,
    namespaces,
    selectedNs,
    setSelectedNs,
    selectedGroup,
    setSelectedGroup,
    groups,
    configs,
    configsTotal,
    configQuery,
    setConfigQuery,
    selectedConfigId,
    setSelectedConfigId,
    configDetail,
    detailLoading,
    services,
    servicesTotal,
    serviceQuery,
    setServiceQuery,
    selectedService,
    setSelectedService,
    loading,
    loadAll,
    loadServiceDetail,
    handlePublishConfig,
    handleDeleteConfig,
    handleRollback,
    handleRegisterInstance,
    handleUpdateInstance,
    handleDeregisterInstance,
    handleDeleteService,
    handleCreateNamespace,
    handleUpdateNamespace,
    handleDeleteNamespace,
    handleSeedDemo,
    handleClearAll,
  };
}
