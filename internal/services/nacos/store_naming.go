package nacos

import (
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// RegisterInstanceInput holds parameters for registering or updating a Nacos naming instance.
type RegisterInstanceInput struct {
	NamespaceID string
	GroupName   string
	ServiceName string
	IP          string
	Port        int
	Weight      float64
	HasWeight   bool
	Healthy     bool
	HasHealthy  bool
	Enabled     bool
	HasEnabled  bool
	Ephemeral   bool
	HasEphem    bool
	ClusterName string
	Metadata    map[string]string
	ConnID      string
}

func instanceMapKey(ip string, port int, cluster string) string {
	return fmt.Sprintf("%s#%d#%s", strings.TrimSpace(ip), port, normalizeCluster(cluster))
}

func makeInstanceID(ip string, port int, cluster, group, service string) string {
	return fmt.Sprintf("%s#%d#%s#%s@@%s", ip, port, cluster, group, service)
}

func (s *Store) ensureServiceLocked(key ServiceKey) *ServiceRecord {
	if svc, ok := s.services[key]; ok {
		return svc
	}
	s.ensureNamespaceLocked(normalizeConfigTenant(key.NamespaceID))
	now := time.Now().UTC()
	svc := &ServiceRecord{
		NamespaceID: key.NamespaceID,
		GroupName:   key.GroupName,
		ServiceName: key.ServiceName,
		Metadata:    make(map[string]string),
		Instances:   make(map[string]*Instance),
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	s.services[key] = svc
	return svc
}

// RegisterInstance creates or updates an instance under a naming service and broadcasts a change event.
func (s *Store) RegisterInstance(in RegisterInstanceInput) (*Instance, error) {
	group, svcName := splitServiceGroup(in.GroupName, in.ServiceName)
	ip := strings.TrimSpace(in.IP)
	if svcName == "" || ip == "" || in.Port <= 0 || in.Port > 65535 {
		return nil, fmt.Errorf("%w: serviceName, ip, and valid port are required", ErrInvalidArg)
	}
	ns := normalizeNamingNamespace(in.NamespaceID)
	cluster := normalizeCluster(in.ClusterName)
	key := ServiceKey{NamespaceID: ns, GroupName: group, ServiceName: svcName}
	instKey := instanceMapKey(ip, in.Port, cluster)

	s.mu.Lock()
	svc := s.ensureServiceLocked(key)
	now := time.Now().UTC()
	nowMs := now.UnixMilli()

	weight := 1.0
	if in.HasWeight {
		weight = in.Weight
	}
	healthy := true
	if in.HasHealthy {
		healthy = in.Healthy
	}
	enabled := true
	if in.HasEnabled {
		enabled = in.Enabled
	}
	ephemeral := true
	if in.HasEphem {
		ephemeral = in.Ephemeral
	}

	meta := make(map[string]string, len(in.Metadata))
	for k, v := range in.Metadata {
		meta[k] = v
	}

	inst := &Instance{
		InstanceID:                makeInstanceID(ip, in.Port, cluster, group, svcName),
		IP:                        ip,
		Port:                      in.Port,
		Weight:                    weight,
		Healthy:                   healthy,
		Enabled:                   enabled,
		Ephemeral:                 ephemeral,
		ClusterName:               cluster,
		ServiceName:               key.QualifiedName(),
		GroupName:                 group,
		NamespaceID:               ns,
		Metadata:                  meta,
		InstanceHeartBeatInterval: DefaultClientBeatMillis,
		InstanceHeartBeatTimeOut:  s.heartbeatTimeoutMs,
		IPDeleteTimeout:           s.ipDeleteTimeoutMs,
		LastBeat:                  nowMs,
		ConnID:                    in.ConnID,
	}
	svc.Instances[instKey] = inst
	svc.UpdatedAt = now
	if !ephemeral {
		_ = s.saveServicesLocked()
	}
	info := s.buildServiceInfoLocked(svc, "", false)
	cp := cloneInstance(inst)
	s.mu.Unlock()

	s.broadcastNamingEvent(ServiceChangeEvent{Key: key, ServiceInfo: info})
	return cp, nil
}

// UpdateInstance modifies mutable fields of an existing instance (or registers if absent).
func (s *Store) UpdateInstance(in RegisterInstanceInput) (*Instance, error) {
	group, svcName := splitServiceGroup(in.GroupName, in.ServiceName)
	ip := strings.TrimSpace(in.IP)
	if svcName == "" || ip == "" || in.Port <= 0 || in.Port > 65535 {
		return nil, fmt.Errorf("%w: serviceName, ip, and valid port are required", ErrInvalidArg)
	}
	ns := normalizeNamingNamespace(in.NamespaceID)
	cluster := normalizeCluster(in.ClusterName)
	key := ServiceKey{NamespaceID: ns, GroupName: group, ServiceName: svcName}
	instKey := instanceMapKey(ip, in.Port, cluster)

	s.mu.Lock()
	svc, ok := s.services[key]
	if !ok {
		s.mu.Unlock()
		return s.RegisterInstance(in)
	}
	inst, ok := svc.Instances[instKey]
	if !ok {
		s.mu.Unlock()
		return s.RegisterInstance(in)
	}
	if in.HasWeight {
		inst.Weight = in.Weight
	}
	if in.HasHealthy {
		inst.Healthy = in.Healthy
	}
	if in.HasEnabled {
		inst.Enabled = in.Enabled
	}
	if in.HasEphem {
		inst.Ephemeral = in.Ephemeral
	}
	if in.Metadata != nil {
		meta := make(map[string]string, len(in.Metadata))
		for k, v := range in.Metadata {
			meta[k] = v
		}
		inst.Metadata = meta
	}
	inst.LastBeat = time.Now().UnixMilli()
	svc.UpdatedAt = time.Now().UTC()
	_ = s.saveServicesLocked()
	info := s.buildServiceInfoLocked(svc, "", false)
	cp := cloneInstance(inst)
	s.mu.Unlock()

	s.broadcastNamingEvent(ServiceChangeEvent{Key: key, ServiceInfo: info})
	return cp, nil
}

// DeregisterInstance removes an instance from a naming service.
func (s *Store) DeregisterInstance(ns, group, svcName, ip string, port int, cluster string) (bool, error) {
	group, svcName = splitServiceGroup(group, svcName)
	ip = strings.TrimSpace(ip)
	if svcName == "" || ip == "" || port <= 0 {
		return false, fmt.Errorf("%w: serviceName, ip, and port are required", ErrInvalidArg)
	}
	ns = normalizeNamingNamespace(ns)
	cluster = normalizeCluster(cluster)
	key := ServiceKey{NamespaceID: ns, GroupName: group, ServiceName: svcName}
	instKey := instanceMapKey(ip, port, cluster)

	s.mu.Lock()
	svc, ok := s.services[key]
	if !ok {
		s.mu.Unlock()
		return false, nil
	}
	inst, exists := svc.Instances[instKey]
	if !exists {
		s.mu.Unlock()
		return false, nil
	}
	wasPersistent := !inst.Ephemeral
	delete(svc.Instances, instKey)
	svc.UpdatedAt = time.Now().UTC()
	if wasPersistent {
		_ = s.saveServicesLocked()
	}
	info := s.buildServiceInfoLocked(svc, "", false)
	s.mu.Unlock()

	s.broadcastNamingEvent(ServiceChangeEvent{Key: key, ServiceInfo: info})
	return true, nil
}

// DeregisterConnectionInstances removes all ephemeral instances registered by a closed gRPC connection.
func (s *Store) DeregisterConnectionInstances(connID string) {
	if connID == "" {
		return
	}
	var events []ServiceChangeEvent
	s.mu.Lock()
	for key, svc := range s.services {
		changed := false
		for instKey, inst := range svc.Instances {
			if inst.Ephemeral && inst.ConnID == connID {
				delete(svc.Instances, instKey)
				changed = true
			}
		}
		if changed {
			svc.UpdatedAt = time.Now().UTC()
			events = append(events, ServiceChangeEvent{
				Key:         key,
				ServiceInfo: s.buildServiceInfoLocked(svc, "", false),
			})
		}
	}
	s.mu.Unlock()

	for _, ev := range events {
		s.broadcastNamingEvent(ev)
	}
}

// TouchConnectionInstances refreshes heartbeat timestamps for all ephemeral instances owned by connID.
func (s *Store) TouchConnectionInstances(connID string) {
	if connID == "" {
		return
	}
	nowMs := time.Now().UnixMilli()
	s.mu.Lock()
	for _, svc := range s.services {
		for _, inst := range svc.Instances {
			if inst.Ephemeral && inst.ConnID == connID {
				inst.LastBeat = nowMs
				inst.Healthy = true
			}
		}
	}
	s.mu.Unlock()
}

// HandleBeat processes an HTTP v1 /v1/ns/instance/beat heartbeat.
// Returns (code, found) where code is 10200 (OK) or 20404 (instance not found, client should re-register).
func (s *Store) HandleBeat(ns, group, svcName, ip string, port int, cluster string, weight float64, metadata map[string]string, hasFullBeat bool) (int, error) {
	group, svcName = splitServiceGroup(group, svcName)
	ip = strings.TrimSpace(ip)
	if svcName == "" {
		return 0, fmt.Errorf("%w: serviceName is required", ErrInvalidArg)
	}
	ns = normalizeNamingNamespace(ns)
	cluster = normalizeCluster(cluster)
	key := ServiceKey{NamespaceID: ns, GroupName: group, ServiceName: svcName}
	instKey := instanceMapKey(ip, port, cluster)

	s.mu.Lock()
	svc, ok := s.services[key]
	if ok {
		if inst, exists := svc.Instances[instKey]; exists {
			wasUnhealthy := !inst.Healthy
			inst.LastBeat = time.Now().UnixMilli()
			inst.Healthy = true
			var ev *ServiceChangeEvent
			if wasUnhealthy {
				ev = &ServiceChangeEvent{Key: key, ServiceInfo: s.buildServiceInfoLocked(svc, "", false)}
			}
			s.mu.Unlock()
			if ev != nil {
				s.broadcastNamingEvent(*ev)
			}
			return 10200, nil
		}
	}
	s.mu.Unlock()

	if hasFullBeat && ip != "" && port > 0 {
		if weight <= 0 {
			weight = 1.0
		}
		_, err := s.RegisterInstance(RegisterInstanceInput{
			NamespaceID: ns,
			GroupName:   group,
			ServiceName: svcName,
			IP:          ip,
			Port:        port,
			Weight:      weight,
			HasWeight:   true,
			Healthy:     true,
			HasHealthy:  true,
			Enabled:     true,
			HasEnabled:  true,
			Ephemeral:   true,
			HasEphem:    true,
			ClusterName: cluster,
			Metadata:    metadata,
		})
		return 10200, err
	}
	return 20404, nil
}

// GetInstance returns a single instance by IP/port/cluster.
func (s *Store) GetInstance(ns, group, svcName, ip string, port int, cluster string) (*Instance, bool) {
	group, svcName = splitServiceGroup(group, svcName)
	ns = normalizeNamingNamespace(ns)
	cluster = normalizeCluster(cluster)
	key := ServiceKey{NamespaceID: ns, GroupName: group, ServiceName: svcName}
	instKey := instanceMapKey(ip, port, cluster)

	s.mu.RLock()
	defer s.mu.RUnlock()
	svc, ok := s.services[key]
	if !ok {
		return nil, false
	}
	inst, ok := svc.Instances[instKey]
	if !ok {
		return nil, false
	}
	return cloneInstance(inst), true
}

// QueryServiceInfo returns the Nacos ServiceInfo payload for a service.
func (s *Store) QueryServiceInfo(ns, group, svcName, clusters string, healthyOnly bool) *ServiceInfo {
	group, svcName = splitServiceGroup(group, svcName)
	ns = normalizeNamingNamespace(ns)
	key := ServiceKey{NamespaceID: ns, GroupName: group, ServiceName: svcName}

	s.mu.RLock()
	defer s.mu.RUnlock()
	svc, ok := s.services[key]
	if !ok {
		return &ServiceInfo{
			Name:        key.QualifiedName(),
			GroupName:   group,
			Clusters:    clusters,
			CacheMillis: 10000,
			Hosts:       []*Instance{},
			LastRefTime: time.Now().UnixMilli(),
			Valid:       true,
		}
	}
	return s.buildServiceInfoLocked(svc, clusters, healthyOnly)
}

func (s *Store) buildServiceInfoLocked(svc *ServiceRecord, clusters string, healthyOnly bool) *ServiceInfo {
	clusterSet := make(map[string]bool)
	if strings.TrimSpace(clusters) != "" {
		for _, c := range strings.Split(clusters, ",") {
			c = strings.TrimSpace(c)
			if c != "" {
				clusterSet[c] = true
			}
		}
	}

	hosts := make([]*Instance, 0, len(svc.Instances))
	for _, inst := range svc.Instances {
		if len(clusterSet) > 0 && !clusterSet[inst.ClusterName] {
			continue
		}
		if healthyOnly && (!inst.Healthy || !inst.Enabled) {
			continue
		}
		hosts = append(hosts, cloneInstance(inst))
	}
	sort.Slice(hosts, func(i, j int) bool {
		if hosts[i].ClusterName != hosts[j].ClusterName {
			return hosts[i].ClusterName < hosts[j].ClusterName
		}
		if hosts[i].IP != hosts[j].IP {
			return hosts[i].IP < hosts[j].IP
		}
		return hosts[i].Port < hosts[j].Port
	})

	h := md5.New()
	for _, inst := range hosts {
		_, _ = h.Write([]byte(inst.InstanceID + ":" + strconv.FormatBool(inst.Healthy) + ":" + strconv.FormatBool(inst.Enabled) + ";"))
	}

	key := ServiceKey{NamespaceID: svc.NamespaceID, GroupName: svc.GroupName, ServiceName: svc.ServiceName}
	return &ServiceInfo{
		Name:        key.QualifiedName(),
		GroupName:   svc.GroupName,
		Clusters:    clusters,
		CacheMillis: 10000,
		Hosts:       hosts,
		LastRefTime: time.Now().UnixMilli(),
		Checksum:    hex.EncodeToString(h.Sum(nil)),
		Valid:       true,
	}
}

// CreateOrUpdateService registers or updates a naming service definition.
func (s *Store) CreateOrUpdateService(ns, group, svcName string, protectThreshold float64, metadata map[string]string) (*ServiceRecord, error) {
	group, svcName = splitServiceGroup(group, svcName)
	if svcName == "" {
		return nil, fmt.Errorf("%w: serviceName is required", ErrInvalidArg)
	}
	ns = normalizeNamingNamespace(ns)
	key := ServiceKey{NamespaceID: ns, GroupName: group, ServiceName: svcName}

	s.mu.Lock()
	defer s.mu.Unlock()
	svc := s.ensureServiceLocked(key)
	svc.ProtectThreshold = protectThreshold
	if metadata != nil {
		svc.Metadata = make(map[string]string, len(metadata))
		for k, v := range metadata {
			svc.Metadata[k] = v
		}
	}
	svc.UpdatedAt = time.Now().UTC()
	_ = s.saveServicesLocked()
	cp := *svc
	return &cp, nil
}

// DeleteService removes a naming service (unless it still has instances and force is false).
func (s *Store) DeleteService(ns, group, svcName string, force bool) error {
	group, svcName = splitServiceGroup(group, svcName)
	ns = normalizeNamingNamespace(ns)
	key := ServiceKey{NamespaceID: ns, GroupName: group, ServiceName: svcName}

	s.mu.Lock()
	svc, ok := s.services[key]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("%w: service %s", ErrNotFound, key.String())
	}
	if !force && len(svc.Instances) > 0 {
		s.mu.Unlock()
		return fmt.Errorf("service %s still has %d active instance(s)", key.QualifiedName(), len(svc.Instances))
	}
	delete(s.services, key)
	_ = s.saveServicesLocked()
	s.mu.Unlock()

	s.broadcastNamingEvent(ServiceChangeEvent{
		Key:     key,
		Deleted: true,
		ServiceInfo: &ServiceInfo{
			Name:        key.QualifiedName(),
			GroupName:   group,
			CacheMillis: 10000,
			Hosts:       []*Instance{},
			LastRefTime: time.Now().UnixMilli(),
			Valid:       true,
		},
	})
	return nil
}

// GetServiceDetail returns service metadata and sorted instances.
func (s *Store) GetServiceDetail(ns, group, svcName string) (*ServiceRecord, []*Instance, bool) {
	group, svcName = splitServiceGroup(group, svcName)
	ns = normalizeNamingNamespace(ns)
	key := ServiceKey{NamespaceID: ns, GroupName: group, ServiceName: svcName}

	s.mu.RLock()
	defer s.mu.RUnlock()
	svc, ok := s.services[key]
	if !ok {
		return nil, nil, false
	}
	cp := *svc
	info := s.buildServiceInfoLocked(svc, "", false)
	return &cp, info.Hosts, true
}

// ListServices returns paginated naming service names (for wire APIs) and summaries (for console).
func (s *Store) ListServices(ns, group, query string, pageNo, pageSize int) ([]ServiceSummary, int) {
	ns = normalizeNamingNamespace(ns)
	group = strings.TrimSpace(group)
	query = strings.ToLower(strings.TrimSpace(query))
	if pageNo < 1 {
		pageNo = 1
	}
	if pageSize < 1 {
		pageSize = 100
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	var matched []ServiceSummary
	for _, svc := range s.services {
		if svc.NamespaceID != ns {
			continue
		}
		if group != "" && svc.GroupName != group {
			continue
		}
		if query != "" {
			hay := strings.ToLower(svc.ServiceName + " " + svc.GroupName)
			if !strings.Contains(hay, query) {
				continue
			}
		}
		clusters := make(map[string]struct{})
		healthy := 0
		ephemeral := 0
		persistent := 0
		for _, inst := range svc.Instances {
			clusters[inst.ClusterName] = struct{}{}
			if inst.Healthy && inst.Enabled {
				healthy++
			}
			if inst.Ephemeral {
				ephemeral++
			} else {
				persistent++
			}
		}
		metaCopy := make(map[string]string, len(svc.Metadata))
		for k, v := range svc.Metadata {
			metaCopy[k] = v
		}
		matched = append(matched, ServiceSummary{
			NamespaceID:          svc.NamespaceID,
			GroupName:            svc.GroupName,
			ServiceName:          svc.ServiceName,
			ProtectThreshold:     svc.ProtectThreshold,
			ClusterCount:         len(clusters),
			InstanceCount:        len(svc.Instances),
			HealthyInstanceCount: healthy,
			EphemeralCount:       ephemeral,
			PersistentCount:      persistent,
			Metadata:             metaCopy,
			UpdatedAt:            svc.UpdatedAt,
		})
	}
	sort.Slice(matched, func(i, j int) bool {
		if matched[i].GroupName != matched[j].GroupName {
			return matched[i].GroupName < matched[j].GroupName
		}
		return matched[i].ServiceName < matched[j].ServiceName
	})

	total := len(matched)
	start := (pageNo - 1) * pageSize
	if start >= total {
		return []ServiceSummary{}, total
	}
	end := start + pageSize
	if end > total {
		end = total
	}
	return matched[start:end], total
}

// ExpireEphemeralInstances marks stale HTTP ephemeral instances unhealthy and deletes expired ones.
func (s *Store) ExpireEphemeralInstances(nowMs int64) {
	var events []ServiceChangeEvent

	s.mu.Lock()
	for key, svc := range s.services {
		changed := false
		for instKey, inst := range svc.Instances {
			if !inst.Ephemeral || inst.ConnID != "" {
				continue
			}
			age := nowMs - inst.LastBeat
			if age >= s.ipDeleteTimeoutMs {
				delete(svc.Instances, instKey)
				changed = true
			} else if age >= s.heartbeatTimeoutMs && inst.Healthy {
				inst.Healthy = false
				changed = true
			}
		}
		if changed {
			svc.UpdatedAt = time.Now().UTC()
			events = append(events, ServiceChangeEvent{
				Key:         key,
				ServiceInfo: s.buildServiceInfoLocked(svc, "", false),
			})
		}
	}
	s.mu.Unlock()

	for _, ev := range events {
		s.broadcastNamingEvent(ev)
	}
}

func (s *Store) ListAllServiceKeys() []ServiceKey {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]ServiceKey, 0, len(s.services))
	for k := range s.services {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}

func cloneInstance(src *Instance) *Instance {
	cp := *src
	cp.Metadata = make(map[string]string, len(src.Metadata))
	for k, v := range src.Metadata {
		cp.Metadata[k] = v
	}
	return &cp
}
