package nacos

import (
	"crypto/md5"
	"encoding/hex"
	"path"
	"strings"
	"time"
)

const (
	DefaultPort             = 8848
	DefaultGRPCOffset       = 1000
	DefaultGroup            = "DEFAULT_GROUP"
	DefaultCluster          = "DEFAULT"
	PublicNamespaceID       = ""
	PublicNamespaceDisplay  = "public"
	DefaultNamespaceQuota   = 200
	DefaultMaxHistoryPerCfg = 50
	DefaultHeartbeatTimeout = 15000 // ms
	DefaultIPDeleteTimeout  = 30000 // ms
	DefaultClientBeatMillis = 5000  // ms
	MaxConfigBodyBytes      = 4 * 1024 * 1024
)

// Namespace represents a Nacos tenant / namespace.
type Namespace struct {
	ID        string    `json:"namespace"`
	ShowName  string    `json:"namespaceShowName"`
	Desc      string    `json:"namespaceDesc"`
	Quota     int       `json:"quota"`
	Type      int       `json:"type"` // 0 = global(public), 2 = custom
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// ConfigKey uniquely identifies a configuration item.
type ConfigKey struct {
	Tenant string `json:"tenant"`
	Group  string `json:"group"`
	DataID string `json:"data_id"`
}

// String returns a canonical human-readable key string.
func (k ConfigKey) String() string {
	ns := k.Tenant
	if ns == "" {
		ns = PublicNamespaceDisplay
	}
	return ns + "/" + k.Group + "/" + k.DataID
}

// ConfigItem represents a hosted configuration file in Nacos.
type ConfigItem struct {
	ID               int64     `json:"id"`
	Tenant           string    `json:"tenant"`
	Group            string    `json:"group"`
	DataID           string    `json:"data_id"`
	Content          string    `json:"content"`
	MD5              string    `json:"md5"`
	Type             string    `json:"type"`
	Desc             string    `json:"desc,omitempty"`
	AppName          string    `json:"app_name,omitempty"`
	Tags             string    `json:"tags,omitempty"`
	EncryptedDataKey string    `json:"encrypted_data_key,omitempty"`
	RelFile          string    `json:"rel_file,omitempty"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
}

// ConfigSummary is a compact listing projection without the full file body.
type ConfigSummary struct {
	ID        int64     `json:"id"`
	Tenant    string    `json:"tenant"`
	Group     string    `json:"group"`
	DataID    string    `json:"data_id"`
	MD5       string    `json:"md5"`
	Type      string    `json:"type"`
	Desc      string    `json:"desc,omitempty"`
	AppName   string    `json:"app_name,omitempty"`
	Tags      string    `json:"tags,omitempty"`
	SizeBytes int       `json:"size_bytes"`
	RelFile   string    `json:"rel_file,omitempty"`
	Revisions int       `json:"revisions"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// ConfigHistory records one revision (insert, update, or delete) of a config item.
type ConfigHistory struct {
	ID        int64     `json:"id"`
	Tenant    string    `json:"tenant"`
	Group     string    `json:"group"`
	DataID    string    `json:"data_id"`
	Content   string    `json:"content"`
	MD5       string    `json:"md5"`
	Type      string    `json:"type"`
	Desc      string    `json:"desc,omitempty"`
	AppName   string    `json:"app_name,omitempty"`
	Tags      string    `json:"tags,omitempty"`
	OpType    string    `json:"op_type"` // I, U, D
	SrcUser   string    `json:"src_user,omitempty"`
	SrcIP     string    `json:"src_ip,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// PublishConfigInput carries parameters for creating or updating a config item.
type PublishConfigInput struct {
	Tenant           string
	Group            string
	DataID           string
	Content          string
	Type             string
	Desc             string
	AppName          string
	Tags             string
	EncryptedDataKey string
	ExpectedMD5      string // optional CAS check
	SrcUser          string
	SrcIP            string
}

// ConfigChangeEvent notifies HTTP long-poll waiters and gRPC subscribers.
type ConfigChangeEvent struct {
	Tenant  string
	Group   string
	DataID  string
	MD5     string
	Created bool
	Deleted bool
}

// ServiceKey uniquely identifies a naming service.
type ServiceKey struct {
	NamespaceID string `json:"namespace_id"`
	GroupName   string `json:"group_name"`
	ServiceName string `json:"service_name"`
}

// String returns a canonical naming service key.
func (k ServiceKey) String() string {
	return k.NamespaceID + "/" + k.GroupName + "/" + k.ServiceName
}

// QualifiedName returns the Nacos wire format "<groupName>@@<serviceName>".
func (k ServiceKey) QualifiedName() string {
	return k.GroupName + "@@" + k.ServiceName
}

// Instance represents a registered service endpoint in Nacos Naming.
type Instance struct {
	InstanceID                string            `json:"instanceId"`
	IP                        string            `json:"ip"`
	Port                      int               `json:"port"`
	Weight                    float64           `json:"weight"`
	Healthy                   bool              `json:"healthy"`
	Enabled                   bool              `json:"enabled"`
	Ephemeral                 bool              `json:"ephemeral"`
	ClusterName               string            `json:"clusterName"`
	ServiceName               string            `json:"serviceName"`
	GroupName                 string            `json:"groupName,omitempty"`
	NamespaceID               string            `json:"namespaceId,omitempty"`
	Metadata                  map[string]string `json:"metadata"`
	InstanceHeartBeatInterval int64             `json:"instanceHeartBeatInterval,omitempty"`
	InstanceHeartBeatTimeOut  int64             `json:"instanceHeartBeatTimeOut,omitempty"`
	IPDeleteTimeout           int64             `json:"ipDeleteTimeout,omitempty"`
	LastBeat                  int64             `json:"lastBeat"`
	ConnID                    string            `json:"-"`
	Marked                    bool              `json:"marked,omitempty"`
}

// ServiceRecord stores metadata and active instances for a Nacos naming service.
type ServiceRecord struct {
	NamespaceID      string               `json:"namespace_id"`
	GroupName        string               `json:"group_name"`
	ServiceName      string               `json:"service_name"`
	ProtectThreshold float64              `json:"protect_threshold"`
	Metadata         map[string]string    `json:"metadata,omitempty"`
	Instances        map[string]*Instance `json:"instances,omitempty"`
	CreatedAt        time.Time            `json:"created_at"`
	UpdatedAt        time.Time            `json:"updated_at"`
}

// ServiceInfo is the Nacos wire-protocol response structure for instance queries and pushes.
type ServiceInfo struct {
	Name                     string      `json:"name"`
	GroupName                string      `json:"groupName"`
	Clusters                 string      `json:"clusters"`
	CacheMillis              int64       `json:"cacheMillis"`
	Hosts                    []*Instance `json:"hosts"`
	LastRefTime              int64       `json:"lastRefTime"`
	Checksum                 string      `json:"checksum"`
	AllIPs                   bool        `json:"allIPs"`
	ReachProtectionThreshold bool        `json:"reachProtectionThreshold"`
	Valid                    bool        `json:"valid"`
}

// ServiceSummary is the console listing projection for a naming service.
type ServiceSummary struct {
	NamespaceID          string            `json:"namespace_id"`
	GroupName            string            `json:"group_name"`
	ServiceName          string            `json:"service_name"`
	ProtectThreshold     float64           `json:"protect_threshold"`
	ClusterCount         int               `json:"cluster_count"`
	InstanceCount        int               `json:"instance_count"`
	HealthyInstanceCount int               `json:"healthy_instance_count"`
	EphemeralCount       int               `json:"ephemeral_count"`
	PersistentCount      int               `json:"persistent_count"`
	Metadata             map[string]string `json:"metadata,omitempty"`
	UpdatedAt            time.Time         `json:"updated_at"`
}

// ServiceChangeEvent notifies gRPC naming subscribers when a service's instance list changes.
type ServiceChangeEvent struct {
	Key         ServiceKey
	ServiceInfo *ServiceInfo
	Deleted     bool
}

func normalizeConfigTenant(s string) string {
	s = strings.TrimSpace(s)
	if s == "" || s == PublicNamespaceDisplay {
		return PublicNamespaceID
	}
	return s
}

func normalizeNamingNamespace(s string) string {
	s = strings.TrimSpace(s)
	if s == "" || s == PublicNamespaceDisplay {
		return PublicNamespaceDisplay
	}
	return s
}

func normalizeGroup(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return DefaultGroup
	}
	return s
}

func normalizeCluster(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return DefaultCluster
	}
	return s
}

// splitServiceGroup splits "GROUP@@serviceName" when group is embedded in serviceName.
func splitServiceGroup(groupName, serviceName string) (string, string) {
	serviceName = strings.TrimSpace(serviceName)
	groupName = strings.TrimSpace(groupName)
	if idx := strings.Index(serviceName, "@@"); idx >= 0 {
		embeddedGroup := strings.TrimSpace(serviceName[:idx])
		pureName := strings.TrimSpace(serviceName[idx+2:])
		if embeddedGroup != "" && groupName == "" {
			groupName = embeddedGroup
		}
		if pureName != "" {
			serviceName = pureName
		}
	}
	return normalizeGroup(groupName), serviceName
}

func md5Hex(s string) string {
	sum := md5.Sum([]byte(s))
	return hex.EncodeToString(sum[:])
}

func inferConfigType(dataID, explicit string) string {
	t := strings.ToLower(strings.TrimSpace(explicit))
	switch t {
	case "yaml", "yml":
		return "yaml"
	case "json":
		return "json"
	case "properties", "prop", "env":
		return "properties"
	case "xml":
		return "xml"
	case "toml":
		return "toml"
	case "html", "htm":
		return "html"
	case "text", "txt":
		return "text"
	}
	if t != "" {
		return t
	}
	switch strings.ToLower(path.Ext(strings.TrimSpace(dataID))) {
	case ".yaml", ".yml":
		return "yaml"
	case ".json":
		return "json"
	case ".properties", ".prop", ".env":
		return "properties"
	case ".xml":
		return "xml"
	case ".toml":
		return "toml"
	case ".html", ".htm":
		return "html"
	default:
		return "text"
	}
}

func contentTypeForConfig(cfgType string) string {
	switch strings.ToLower(cfgType) {
	case "json":
		return "application/json; charset=utf-8"
	case "yaml", "yml":
		return "application/yaml; charset=utf-8"
	case "xml":
		return "application/xml; charset=utf-8"
	case "html":
		return "text/html; charset=utf-8"
	default:
		return "text/plain; charset=utf-8"
	}
}
