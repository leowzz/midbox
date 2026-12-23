package nacos

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/fsutil"
)

var (
	ErrNotFound    = errors.New("not found")
	ErrCASConflict = errors.New("config md5 conflict")
	ErrInvalidArg  = errors.New("invalid argument")
)

const (
	configsDirName   = "configs"
	metaDirName      = "meta"
	namespacesFile   = "namespaces.json"
	configsIndexFile = "configs.json"
	historyLogFile   = "history.jsonl"
	servicesFile     = "services.json"
)

// Store manages Nacos namespaces, hosted configuration files, revision history,
// naming services/instances, and real-time change notifications.
type Store struct {
	mu                  sync.RWMutex
	dataDir             string
	persist             bool
	maxHistoryPerConfig int
	heartbeatTimeoutMs  int64
	ipDeleteTimeoutMs   int64
	logger              *core.ServiceLogger

	nextConfigID  int64
	nextHistoryID int64

	namespaces  map[string]*Namespace
	configs     map[ConfigKey]*ConfigItem
	history     map[ConfigKey][]*ConfigHistory
	historyByID map[int64]*ConfigHistory
	services    map[ServiceKey]*ServiceRecord

	subMu      sync.Mutex
	nextSubID  uint64
	cfgSubs    map[uint64]chan ConfigChangeEvent
	namingSubs map[uint64]chan ServiceChangeEvent
	closed     bool
}

type persistedConfigMeta struct {
	ID               int64     `json:"id"`
	Tenant           string    `json:"tenant"`
	Group            string    `json:"group"`
	DataID           string    `json:"data_id"`
	MD5              string    `json:"md5"`
	Type             string    `json:"type"`
	Desc             string    `json:"desc,omitempty"`
	AppName          string    `json:"app_name,omitempty"`
	Tags             string    `json:"tags,omitempty"`
	EncryptedDataKey string    `json:"encrypted_data_key,omitempty"`
	RelFile          string    `json:"rel_file"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
}

type persistedConfigsFile struct {
	NextConfigID int64                 `json:"next_config_id"`
	Items        []persistedConfigMeta `json:"items"`
}

type persistedNamespacesFile struct {
	Namespaces []*Namespace `json:"namespaces"`
}

type persistedServicesFile struct {
	Services []*ServiceRecord `json:"services"`
}

// OpenStore initializes or loads a Nacos store backed by real hosted config files under dataDir.
func OpenStore(dataDir string, persist bool, maxHistory int, heartbeatTimeoutMs, ipDeleteTimeoutMs int64, logger *core.ServiceLogger) (*Store, error) {
	if maxHistory < 5 {
		maxHistory = DefaultMaxHistoryPerCfg
	}
	if heartbeatTimeoutMs <= 0 {
		heartbeatTimeoutMs = DefaultHeartbeatTimeout
	}
	if ipDeleteTimeoutMs <= 0 {
		ipDeleteTimeoutMs = DefaultIPDeleteTimeout
	}
	now := time.Now().UTC()
	st := &Store{
		dataDir:             dataDir,
		persist:             persist,
		maxHistoryPerConfig: maxHistory,
		heartbeatTimeoutMs:  heartbeatTimeoutMs,
		ipDeleteTimeoutMs:   ipDeleteTimeoutMs,
		logger:              logger,
		nextConfigID:        1,
		nextHistoryID:       1,
		namespaces:          make(map[string]*Namespace),
		configs:             make(map[ConfigKey]*ConfigItem),
		history:             make(map[ConfigKey][]*ConfigHistory),
		historyByID:         make(map[int64]*ConfigHistory),
		services:            make(map[ServiceKey]*ServiceRecord),
		cfgSubs:             make(map[uint64]chan ConfigChangeEvent),
		namingSubs:          make(map[uint64]chan ServiceChangeEvent),
	}
	st.namespaces[PublicNamespaceID] = &Namespace{
		ID:        PublicNamespaceID,
		ShowName:  PublicNamespaceDisplay,
		Desc:      "Default public namespace",
		Quota:     DefaultNamespaceQuota,
		Type:      0,
		CreatedAt: now,
		UpdatedAt: now,
	}

	if persist && dataDir != "" {
		if err := os.MkdirAll(filepath.Join(dataDir, configsDirName), 0o755); err != nil {
			return nil, fmt.Errorf("create nacos configs dir: %w", err)
		}
		if err := os.MkdirAll(filepath.Join(dataDir, metaDirName), 0o755); err != nil {
			return nil, fmt.Errorf("create nacos meta dir: %w", err)
		}
		fsutil.RemoveStaleTempFiles(filepath.Join(dataDir, metaDirName), []string{"."}, []string{".tmp"})
		if err := st.loadFromDisk(); err != nil {
			return nil, err
		}
	}
	return st, nil
}

// Close flushes metadata and closes all active change-notification channels.
func (s *Store) Close() error {
	s.subMu.Lock()
	if !s.closed {
		s.closed = true
		for id, ch := range s.cfgSubs {
			close(ch)
			delete(s.cfgSubs, id)
		}
		for id, ch := range s.namingSubs {
			close(ch)
			delete(s.namingSubs, id)
		}
	}
	s.subMu.Unlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.persist && s.dataDir != "" {
		_ = s.saveNamespacesLocked()
		_ = s.saveConfigsIndexLocked()
		_ = s.saveServicesLocked()
	}
	return nil
}

// ConfigsDir returns the on-disk directory hosting real configuration files.
func (s *Store) ConfigsDir() string {
	if s.dataDir == "" {
		return ""
	}
	return filepath.Join(s.dataDir, configsDirName)
}

// SubscribeConfigEvents registers a listener for config changes.
func (s *Store) SubscribeConfigEvents() (uint64, <-chan ConfigChangeEvent) {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	if s.closed {
		ch := make(chan ConfigChangeEvent)
		close(ch)
		return 0, ch
	}
	s.nextSubID++
	id := s.nextSubID
	ch := make(chan ConfigChangeEvent, 64)
	s.cfgSubs[id] = ch
	return id, ch
}

// UnsubscribeConfigEvents removes a previously registered config listener.
func (s *Store) UnsubscribeConfigEvents(id uint64) {
	if id == 0 {
		return
	}
	s.subMu.Lock()
	if ch, ok := s.cfgSubs[id]; ok {
		delete(s.cfgSubs, id)
		close(ch)
	}
	s.subMu.Unlock()
}

// SubscribeNamingEvents registers a listener for naming service updates.
func (s *Store) SubscribeNamingEvents() (uint64, <-chan ServiceChangeEvent) {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	if s.closed {
		ch := make(chan ServiceChangeEvent)
		close(ch)
		return 0, ch
	}
	s.nextSubID++
	id := s.nextSubID
	ch := make(chan ServiceChangeEvent, 64)
	s.namingSubs[id] = ch
	return id, ch
}

// UnsubscribeNamingEvents removes a previously registered naming listener.
func (s *Store) UnsubscribeNamingEvents(id uint64) {
	if id == 0 {
		return
	}
	s.subMu.Lock()
	if ch, ok := s.namingSubs[id]; ok {
		delete(s.namingSubs, id)
		close(ch)
	}
	s.subMu.Unlock()
}

func (s *Store) broadcastConfigEvent(ev ConfigChangeEvent) {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	if s.closed {
		return
	}
	for _, ch := range s.cfgSubs {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (s *Store) broadcastNamingEvent(ev ServiceChangeEvent) {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	if s.closed {
		return
	}
	for _, ch := range s.namingSubs {
		select {
		case ch <- ev:
		default:
		}
	}
}

// --- Namespaces ---

func (s *Store) ListNamespaces() ([]Namespace, map[string]int, map[string]int) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	cfgCounts := make(map[string]int)
	for k := range s.configs {
		cfgCounts[k.Tenant]++
	}
	svcCounts := make(map[string]int)
	for k := range s.services {
		t := normalizeConfigTenant(k.NamespaceID)
		svcCounts[t]++
	}

	out := make([]Namespace, 0, len(s.namespaces))
	for _, ns := range s.namespaces {
		out = append(out, *ns)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ID == PublicNamespaceID {
			return true
		}
		if out[j].ID == PublicNamespaceID {
			return false
		}
		return out[i].ID < out[j].ID
	})
	return out, cfgCounts, svcCounts
}

func (s *Store) CreateNamespace(id, showName, desc string) (*Namespace, error) {
	id = strings.TrimSpace(id)
	showName = strings.TrimSpace(showName)
	desc = strings.TrimSpace(desc)
	if id == "" {
		if showName == "" {
			return nil, fmt.Errorf("%w: namespace id or name is required", ErrInvalidArg)
		}
		id = slugifyNamespaceID(showName)
	}
	if id == PublicNamespaceDisplay {
		return nil, fmt.Errorf("%w: cannot recreate built-in public namespace", ErrInvalidArg)
	}
	if showName == "" {
		showName = id
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.namespaces[id]; exists {
		return nil, fmt.Errorf("namespace %q already exists", id)
	}
	now := time.Now().UTC()
	ns := &Namespace{
		ID:        id,
		ShowName:  showName,
		Desc:      desc,
		Quota:     DefaultNamespaceQuota,
		Type:      2,
		CreatedAt: now,
		UpdatedAt: now,
	}
	s.namespaces[id] = ns
	if err := s.saveNamespacesLocked(); err != nil {
		return nil, err
	}
	cp := *ns
	return &cp, nil
}

func (s *Store) UpdateNamespace(id, showName, desc string) (*Namespace, error) {
	id = normalizeConfigTenant(id)
	showName = strings.TrimSpace(showName)
	desc = strings.TrimSpace(desc)

	s.mu.Lock()
	defer s.mu.Unlock()
	ns, ok := s.namespaces[id]
	if !ok {
		return nil, fmt.Errorf("%w: namespace %q", ErrNotFound, id)
	}
	if showName != "" && id != PublicNamespaceID {
		ns.ShowName = showName
	}
	ns.Desc = desc
	ns.UpdatedAt = time.Now().UTC()
	if err := s.saveNamespacesLocked(); err != nil {
		return nil, err
	}
	cp := *ns
	return &cp, nil
}

func (s *Store) DeleteNamespace(id string) error {
	id = normalizeConfigTenant(id)
	if id == PublicNamespaceID {
		return fmt.Errorf("%w: cannot delete built-in public namespace", ErrInvalidArg)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.namespaces[id]; !ok {
		return fmt.Errorf("%w: namespace %q", ErrNotFound, id)
	}
	for k, item := range s.configs {
		if k.Tenant == id {
			if s.persist && item.RelFile != "" {
				_ = os.Remove(filepath.Join(s.dataDir, filepath.FromSlash(item.RelFile)))
			}
			delete(s.configs, k)
		}
	}
	for k := range s.services {
		if normalizeConfigTenant(k.NamespaceID) == id {
			delete(s.services, k)
		}
	}
	delete(s.namespaces, id)
	_ = s.saveConfigsIndexLocked()
	_ = s.saveServicesLocked()
	return s.saveNamespacesLocked()
}

func (s *Store) NamespaceExists(id string) bool {
	id = normalizeConfigTenant(id)
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.namespaces[id]
	return ok
}

func (s *Store) ClearAll() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.persist && s.dataDir != "" {
		_ = os.RemoveAll(filepath.Join(s.dataDir, configsDirName))
		_ = os.MkdirAll(filepath.Join(s.dataDir, configsDirName), 0o755)
		_ = os.Remove(filepath.Join(s.dataDir, metaDirName, historyLogFile))
	}
	pub := s.namespaces[PublicNamespaceID]
	s.namespaces = map[string]*Namespace{PublicNamespaceID: pub}
	s.configs = make(map[ConfigKey]*ConfigItem)
	s.history = make(map[ConfigKey][]*ConfigHistory)
	s.historyByID = make(map[int64]*ConfigHistory)
	s.services = make(map[ServiceKey]*ServiceRecord)

	if s.persist && s.dataDir != "" {
		_ = s.saveNamespacesLocked()
		_ = s.saveConfigsIndexLocked()
		_ = s.saveServicesLocked()
	}
	return nil
}

// Stats returns aggregate store counts and on-disk storage usage.
func (s *Store) Stats() (nsCount, cfgCount, svcCount, instCount, healthyCount int, storageBytes int64) {
	s.mu.RLock()
	nsCount = len(s.namespaces)
	cfgCount = len(s.configs)
	svcCount = len(s.services)
	for _, svc := range s.services {
		instCount += len(svc.Instances)
		for _, inst := range svc.Instances {
			if inst.Healthy && inst.Enabled {
				healthyCount++
			}
		}
	}
	if !s.persist || s.dataDir == "" {
		for _, item := range s.configs {
			storageBytes += int64(len(item.Content))
		}
	}
	dataDir := s.dataDir
	persist := s.persist
	s.mu.RUnlock()

	if persist && dataDir != "" {
		_ = filepath.WalkDir(dataDir, func(_ string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			if info, stErr := d.Info(); stErr == nil && info.Mode().IsRegular() {
				storageBytes += info.Size()
			}
			return nil
		})
	}
	return
}
