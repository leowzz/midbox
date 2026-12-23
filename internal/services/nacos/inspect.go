package nacos

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
)

// Inspect implements core.Inspector for the MidBox Web Console and CLI.
func (s *Service) Inspect(_ context.Context, action string, params map[string]any) (any, error) {
	s.mu.Lock()
	store := s.store
	handler := s.handler
	grpcH := s.grpcHandler
	opts := s.opts
	grpcPort := s.grpcPort
	grpcAddr := s.grpcAddr
	persist := s.persist
	s.mu.Unlock()

	if store == nil {
		return nil, fmt.Errorf("nacos service is not running")
	}

	switch action {
	case "overview":
		nsCount, cfgCount, svcCount, instCount, healthyCount, storageBytes := store.Stats()
		var longPolls int64
		if handler != nil {
			longPolls = handler.activeLongPolls.Load()
		}
		grpcConns := 0
		if grpcH != nil {
			grpcConns = grpcH.ActiveConnections()
		}
		return map[string]any{
			"host":              opts.Host,
			"port":              opts.Port,
			"grpc_port":         grpcPort,
			"grpc_addr":         grpcAddr,
			"data_dir":          opts.DataDir,
			"configs_dir":       store.ConfigsDir(),
			"persist":           persist,
			"namespaces_count":  nsCount,
			"configs_count":     cfgCount,
			"services_count":    svcCount,
			"instances_count":   instCount,
			"healthy_instances": healthyCount,
			"active_long_polls": longPolls,
			"grpc_connections":  grpcConns,
			"storage_bytes":     storageBytes,
		}, nil

	case "namespaces":
		list, cfgCounts, svcCounts := store.ListNamespaces()
		items := make([]map[string]any, 0, len(list))
		for _, ns := range list {
			items = append(items, map[string]any{
				"namespace":         ns.ID,
				"namespaceShowName": ns.ShowName,
				"namespaceDesc":     ns.Desc,
				"quota":             ns.Quota,
				"type":              ns.Type,
				"config_count":      cfgCounts[ns.ID],
				"service_count":     svcCounts[ns.ID],
				"created_at":        ns.CreatedAt,
				"updated_at":        ns.UpdatedAt,
			})
		}
		return map[string]any{
			"count":      len(items),
			"namespaces": items,
		}, nil

	case "namespace.create":
		ns, err := store.CreateNamespace(
			paramStr(params, "namespace", "id"),
			paramStr(params, "name", "show_name"),
			paramStr(params, "desc", "description"),
		)
		if err != nil {
			return nil, err
		}
		return map[string]any{"namespace": ns}, nil

	case "namespace.update":
		ns, err := store.UpdateNamespace(
			paramStr(params, "namespace", "id"),
			paramStr(params, "name", "show_name"),
			paramStr(params, "desc", "description"),
		)
		if err != nil {
			return nil, err
		}
		return map[string]any{"namespace": ns}, nil

	case "namespace.delete":
		if err := store.DeleteNamespace(paramStr(params, "namespace", "id")); err != nil {
			return nil, err
		}
		return map[string]any{"deleted": true}, nil

	case "configs":
		tenant := paramStr(params, "namespace", "tenant")
		group := paramStr(params, "group")
		q := paramStr(params, "q")
		limit := paramIntVal(params, "limit", 200)
		offset := paramIntVal(params, "offset", 0)
		items, total, groups := store.ListConfigSummaries(tenant, group, q, limit, offset)
		return map[string]any{
			"namespace": normalizeConfigTenant(tenant),
			"total":     total,
			"groups":    groups,
			"configs":   items,
		}, nil

	case "config.get":
		tenant := paramStr(params, "namespace", "tenant")
		group := paramStr(params, "group")
		dataID := paramStr(params, "data_id", "dataId")
		item, ok := store.GetConfig(tenant, group, dataID)
		if !ok {
			return nil, fmt.Errorf("config %s/%s not found", normalizeGroup(group), dataID)
		}
		hist, histTotal := store.ListConfigHistory(tenant, group, dataID, 1, 20)
		absPath := ""
		if item.RelFile != "" && opts.DataDir != "" {
			absPath = filepath.Join(opts.DataDir, filepath.FromSlash(item.RelFile))
		}
		return map[string]any{
			"config":        item,
			"file_path":     absPath,
			"history_count": histTotal,
			"history":       hist,
		}, nil

	case "config.publish":
		item, err := store.PublishConfig(PublishConfigInput{
			Tenant:      paramStr(params, "namespace", "tenant"),
			Group:       paramStr(params, "group"),
			DataID:      paramStr(params, "data_id", "dataId"),
			Content:     paramStr(params, "content"),
			Type:        paramStr(params, "type"),
			Desc:        paramStr(params, "desc", "description"),
			AppName:     paramStr(params, "app_name", "appName"),
			Tags:        paramStr(params, "tags", "config_tags"),
			ExpectedMD5: paramStr(params, "md5"),
			SrcUser:     "console",
			SrcIP:       "127.0.0.1",
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"config": item}, nil

	case "config.delete":
		deleted, err := store.DeleteConfig(
			paramStr(params, "namespace", "tenant"),
			paramStr(params, "group"),
			paramStr(params, "data_id", "dataId"),
			"console",
			"127.0.0.1",
		)
		if err != nil {
			return nil, err
		}
		return map[string]any{"deleted": deleted}, nil

	case "config.history":
		tenant := paramStr(params, "namespace", "tenant")
		group := paramStr(params, "group")
		dataID := paramStr(params, "data_id", "dataId")
		limit := paramIntVal(params, "limit", 50)
		list, total := store.ListConfigHistory(tenant, group, dataID, 1, limit)
		return map[string]any{
			"total":   total,
			"history": list,
		}, nil

	case "config.rollback":
		nid := int64(paramIntVal(params, "nid", 0))
		if nid <= 0 {
			nid = int64(paramIntVal(params, "id", 0))
		}
		if nid <= 0 {
			return nil, fmt.Errorf("valid history nid is required")
		}
		item, err := store.RollbackConfig(nid, "console", "127.0.0.1")
		if err != nil {
			return nil, err
		}
		return map[string]any{"config": item}, nil

	case "config.import":
		rawItems, ok := params["items"].([]any)
		if !ok || len(rawItems) == 0 {
			return nil, fmt.Errorf("items array is required")
		}
		imported := 0
		for _, raw := range rawItems {
			m, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			_, err := store.PublishConfig(PublishConfigInput{
				Tenant:  paramStr(m, "namespace", "tenant"),
				Group:   paramStr(m, "group"),
				DataID:  paramStr(m, "data_id", "dataId"),
				Content: paramStr(m, "content"),
				Type:    paramStr(m, "type"),
				Desc:    paramStr(m, "desc", "description"),
				AppName: paramStr(m, "app_name", "appName"),
				Tags:    paramStr(m, "tags"),
				SrcUser: "import",
				SrcIP:   "127.0.0.1",
			})
			if err != nil {
				return nil, err
			}
			imported++
		}
		return map[string]any{"imported": imported}, nil

	case "services":
		ns := paramStr(params, "namespace", "namespaceId")
		group := paramStr(params, "group", "groupName")
		q := paramStr(params, "q")
		limit := paramIntVal(params, "limit", 200)
		list, total := store.ListServices(ns, group, q, 1, limit)
		return map[string]any{
			"namespace": normalizeNamingNamespace(ns),
			"total":     total,
			"services":  list,
		}, nil

	case "service.get":
		ns := paramStr(params, "namespace", "namespaceId")
		group := paramStr(params, "group", "groupName")
		svcName := paramStr(params, "service_name", "serviceName")
		svc, hosts, ok := store.GetServiceDetail(ns, group, svcName)
		if !ok {
			return nil, fmt.Errorf("service %s not found", svcName)
		}
		return map[string]any{
			"service":   svc,
			"instances": hosts,
		}, nil

	case "service.delete":
		ns := paramStr(params, "namespace", "namespaceId")
		group := paramStr(params, "group", "groupName")
		svcName := paramStr(params, "service_name", "serviceName")
		force := paramBoolVal(params, "force", true)
		if err := store.DeleteService(ns, group, svcName, force); err != nil {
			return nil, err
		}
		return map[string]any{"deleted": true}, nil

	case "instance.register":
		ephemeral := paramBoolVal(params, "ephemeral", false)
		inst, err := store.RegisterInstance(RegisterInstanceInput{
			NamespaceID: paramStr(params, "namespace", "namespaceId"),
			GroupName:   paramStr(params, "group", "groupName"),
			ServiceName: paramStr(params, "service_name", "serviceName"),
			IP:          paramStr(params, "ip"),
			Port:        paramIntVal(params, "port", 0),
			Weight:      paramFloatVal(params, "weight", 1.0),
			HasWeight:   true,
			Healthy:     paramBoolVal(params, "healthy", true),
			HasHealthy:  true,
			Enabled:     paramBoolVal(params, "enabled", true),
			HasEnabled:  true,
			Ephemeral:   ephemeral,
			HasEphem:    true,
			ClusterName: paramStr(params, "cluster", "clusterName"),
			Metadata:    jsonStringMap(params["metadata"]),
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"instance": inst}, nil

	case "instance.update":
		_, hasWeight := params["weight"]
		_, hasHealthy := params["healthy"]
		_, hasEnabled := params["enabled"]
		_, hasEphem := params["ephemeral"]
		inst, err := store.UpdateInstance(RegisterInstanceInput{
			NamespaceID: paramStr(params, "namespace", "namespaceId"),
			GroupName:   paramStr(params, "group", "groupName"),
			ServiceName: paramStr(params, "service_name", "serviceName"),
			IP:          paramStr(params, "ip"),
			Port:        paramIntVal(params, "port", 0),
			Weight:      paramFloatVal(params, "weight", 1.0),
			HasWeight:   hasWeight,
			Healthy:     paramBoolVal(params, "healthy", true),
			HasHealthy:  hasHealthy,
			Enabled:     paramBoolVal(params, "enabled", true),
			HasEnabled:  hasEnabled,
			Ephemeral:   paramBoolVal(params, "ephemeral", false),
			HasEphem:    hasEphem,
			ClusterName: paramStr(params, "cluster", "clusterName"),
			Metadata:    jsonStringMap(params["metadata"]),
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"instance": inst}, nil

	case "instance.deregister":
		removed, err := store.DeregisterInstance(
			paramStr(params, "namespace", "namespaceId"),
			paramStr(params, "group", "groupName"),
			paramStr(params, "service_name", "serviceName"),
			paramStr(params, "ip"),
			paramIntVal(params, "port", 0),
			paramStr(params, "cluster", "clusterName"),
		)
		if err != nil {
			return nil, err
		}
		return map[string]any{"removed": removed}, nil

	case "seed_demo":
		return s.seedDemo(store)

	case "clear":
		if err := store.ClearAll(); err != nil {
			return nil, err
		}
		return map[string]any{"cleared": true}, nil

	default:
		return nil, fmt.Errorf("unknown nacos inspect action %q", action)
	}
}

func (s *Service) seedDemo(store *Store) (map[string]any, error) {
	_, _ = store.CreateNamespace("dev", "dev", "Local development environment")
	_, _ = store.CreateNamespace("staging", "staging", "Pre-production staging environment")

	// Publish v1 then v2 of application.yaml so revision history & rollback are immediately demonstrable.
	_, err := store.PublishConfig(PublishConfigInput{
		Tenant:  "",
		Group:   DefaultGroup,
		DataID:  "application.yaml",
		Type:    "yaml",
		AppName: "midbox-demo",
		Desc:    "Shared Spring Boot / Go application configuration",
		Tags:    "core,runtime",
		Content: "server:\n  port: 8080\n  shutdown: graceful\n\nlogging:\n  level:\n    root: INFO\n\nfeature:\n  checkout_v2: false\n  rate_limit_qps: 200\n",
		SrcUser: "seed",
		SrcIP:   "127.0.0.1",
	})
	if err != nil {
		return nil, err
	}
	_, err = store.PublishConfig(PublishConfigInput{
		Tenant:  "",
		Group:   DefaultGroup,
		DataID:  "application.yaml",
		Type:    "yaml",
		AppName: "midbox-demo",
		Desc:    "Shared Spring Boot / Go application configuration",
		Tags:    "core,runtime",
		Content: "server:\n  port: 8080\n  shutdown: graceful\n\nlogging:\n  level:\n    root: INFO\n    com.midbox: DEBUG\n\nfeature:\n  checkout_v2: true\n  rate_limit_qps: 500\n",
		SrcUser: "seed",
		SrcIP:   "127.0.0.1",
	})
	if err != nil {
		return nil, err
	}

	demoConfigs := []PublishConfigInput{
		{
			Tenant:  "",
			Group:   DefaultGroup,
			DataID:  "feature-flags.json",
			Type:    "json",
			AppName: "api-gateway",
			Desc:    "Dynamic feature flags and canary traffic weights",
			Tags:    "flags,canary",
			Content: "{\n  \"enable_dark_launch\": true,\n  \"canary_ratio\": 0.15,\n  \"allowed_regions\": [\"us-east-1\", \"ap-southeast-1\"],\n  \"max_retries\": 3\n}\n",
		},
		{
			Tenant:  "",
			Group:   "DATABASE_GROUP",
			DataID:  "datasource.properties",
			Type:    "properties",
			AppName: "order-service",
			Desc:    "Primary relational datasource pool configuration",
			Tags:    "db,postgres",
			Content: "db.host=127.0.0.1\ndb.port=5432\ndb.name=midbox\ndb.pool.max_open=32\ndb.pool.max_idle=8\ndb.pool.conn_max_lifetime=15m\n",
		},
		{
			Tenant:  "dev",
			Group:   DefaultGroup,
			DataID:  "gateway-routes.yaml",
			Type:    "yaml",
			AppName: "api-gateway",
			Desc:    "Dev API gateway upstream routing rules",
			Tags:    "gateway,routes",
			Content: "routes:\n  - id: orders\n    uri: lb://order-service\n    predicates:\n      - Path=/api/orders/**\n  - id: payments\n    uri: lb://payment-service\n    predicates:\n      - Path=/api/payments/**\n",
		},
	}
	for _, cfg := range demoConfigs {
		cfg.SrcUser = "seed"
		cfg.SrcIP = "127.0.0.1"
		if _, err := store.PublishConfig(cfg); err != nil {
			return nil, err
		}
	}

	demoInstances := []RegisterInstanceInput{
		{
			NamespaceID: "public", GroupName: DefaultGroup, ServiceName: "api-gateway",
			IP: "10.0.0.10", Port: 8080, Weight: 1.0, HasWeight: true,
			Healthy: true, HasHealthy: true, Enabled: true, HasEnabled: true,
			Ephemeral: false, HasEphem: true, ClusterName: "DEFAULT",
			Metadata: map[string]string{"version": "2.1.0", "env": "local"},
		},
		{
			NamespaceID: "public", GroupName: DefaultGroup, ServiceName: "order-service",
			IP: "10.0.0.21", Port: 9001, Weight: 1.0, HasWeight: true,
			Healthy: true, HasHealthy: true, Enabled: true, HasEnabled: true,
			Ephemeral: false, HasEphem: true, ClusterName: "DEFAULT",
			Metadata: map[string]string{"version": "1.4.2", "zone": "az-a"},
		},
		{
			NamespaceID: "public", GroupName: DefaultGroup, ServiceName: "order-service",
			IP: "10.0.0.22", Port: 9001, Weight: 0.5, HasWeight: true,
			Healthy: true, HasHealthy: true, Enabled: true, HasEnabled: true,
			Ephemeral: false, HasEphem: true, ClusterName: "CANARY",
			Metadata: map[string]string{"version": "1.5.0-rc1", "zone": "az-b"},
		},
		{
			NamespaceID: "dev", GroupName: DefaultGroup, ServiceName: "payment-service",
			IP: "10.0.1.30", Port: 9002, Weight: 1.0, HasWeight: true,
			Healthy: true, HasHealthy: true, Enabled: true, HasEnabled: true,
			Ephemeral: false, HasEphem: true, ClusterName: "DEFAULT",
			Metadata: map[string]string{"provider": "sandbox"},
		},
	}
	for _, inst := range demoInstances {
		if _, err := store.RegisterInstance(inst); err != nil {
			return nil, err
		}
	}

	nsCount, cfgCount, svcCount, instCount, _, _ := store.Stats()
	return map[string]any{
		"seeded":           true,
		"namespaces_count": nsCount,
		"configs_count":    cfgCount,
		"services_count":   svcCount,
		"instances_count":  instCount,
	}, nil
}

func paramStr(m map[string]any, keys ...string) string {
	if m == nil {
		return ""
	}
	for _, k := range keys {
		if v, ok := m[k]; ok && v != nil {
			if s, ok := v.(string); ok {
				return s
			}
			return fmt.Sprint(v)
		}
	}
	return ""
}

func paramIntVal(m map[string]any, key string, def int) int {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	switch x := v.(type) {
	case int:
		return x
	case int64:
		return int(x)
	case float64:
		return int(x)
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil {
			return n
		}
	}
	return def
}

func paramFloatVal(m map[string]any, key string, def float64) float64 {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	switch x := v.(type) {
	case float64:
		return x
	case int:
		return float64(x)
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil {
			return f
		}
	}
	return def
}

func paramBoolVal(m map[string]any, key string, def bool) bool {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	switch x := v.(type) {
	case bool:
		return x
	case string:
		if b, err := strconv.ParseBool(strings.TrimSpace(x)); err == nil {
			return b
		}
	}
	return def
}
