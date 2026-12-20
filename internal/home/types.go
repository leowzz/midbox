// Package home runs a small, authenticated telemetry receiver independently
// of the development console. Only fixed, numeric gauges are retained.
package home

const maxCheckpointBytes = 1 << 20

type Config struct {
	Version           int      `json:"version"`
	Target            string   `json:"target"`
	Owner             string   `json:"owner"`
	Source            string   `json:"source"`
	IngestAddr        string   `json:"ingestAddr"`
	ReadAddr          string   `json:"readAddr"`
	WriteTokenFile    string   `json:"writeTokenFile"`
	ReadTokenFile     string   `json:"readTokenFile"`
	StateDir          string   `json:"stateDir"`
	RetentionMinutes  int      `json:"retentionMinutes"`
	MaxBodyBytes      int      `json:"maxBodyBytes"`
	MaxBatchPoints    int      `json:"maxBatchPoints"`
	RequestsPerSecond int      `json:"requestsPerSecond"`
	MaxInflight       int      `json:"maxInflight"`
	CheckpointSeconds int      `json:"checkpointSeconds"`
	Metrics           []Metric `json:"metrics"`
}

type Metric struct {
	Name string `json:"name"`
	Unit string `json:"unit"`
}

// ObserverConfig omits all ingest settings. Its credential authorizes only reads.
type ObserverConfig struct {
	Version       int    `json:"version"`
	Target        string `json:"target"`
	ReadAddr      string `json:"readAddr"`
	ReadTokenFile string `json:"readTokenFile"`
}

// Plan deliberately omits credentials, local paths and filesystem contents.
// Valid settings alone cannot certify the host's operational safeguards.
type Plan struct {
	Version           int      `json:"version"`
	Target            string   `json:"target"`
	Owner             string   `json:"owner"`
	Source            string   `json:"source"`
	IngestAddr        string   `json:"ingestAddr"`
	ReadAddr          string   `json:"readAddr"`
	Metrics           []Metric `json:"metrics"`
	RetentionMinutes  int      `json:"retentionMinutes"`
	MaxBodyBytes      int      `json:"maxBodyBytes"`
	MaxBatchPoints    int      `json:"maxBatchPoints"`
	RequestsPerSecond int      `json:"requestsPerSecond"`
	MaxInflight       int      `json:"maxInflight"`
	CheckpointSeconds int      `json:"checkpointSeconds"`
	MaxStateBytes     int      `json:"maxStateBytes"`
	MaxBuckets        int      `json:"maxBuckets"`
	DataLoss          string   `json:"dataLoss"`
	Recovery          string   `json:"recovery"`
	ExternalChecks    []string `json:"externalChecks"`
}

type Point struct {
	Name  string
	Value float64
}

type Bucket struct {
	Minute int64   `json:"minute"`
	Count  uint64  `json:"count"`
	Min    float64 `json:"min"`
	Max    float64 `json:"max"`
	Mean   float64 `json:"mean"`
	Last   float64 `json:"last"`
}

type Series struct {
	Name           string   `json:"name"`
	Unit           string   `json:"unit"`
	LastAcceptedAt int64    `json:"lastAcceptedAt"`
	Buckets        []Bucket `json:"buckets"`
}

// Status contains only configured identities, aggregate samples and bounded
// counters. All timestamps are Unix seconds. Counters reset on process restart.
type Status struct {
	Version            int               `json:"version"`
	Target             string            `json:"target"`
	Owner              string            `json:"owner"`
	Source             string            `json:"source"`
	StartedAt          int64             `json:"startedAt"`
	SampledAt          int64             `json:"sampledAt"`
	LastAcceptedAt     int64             `json:"lastAcceptedAt"`
	RetentionMinutes   int               `json:"retentionMinutes"`
	MaxBodyBytes       int               `json:"maxBodyBytes"`
	MaxBatchPoints     int               `json:"maxBatchPoints"`
	RequestsPerSecond  int               `json:"requestsPerSecond"`
	MaxInflight        int               `json:"maxInflight"`
	CheckpointSeconds  int               `json:"checkpointSeconds"`
	CheckpointMaxBytes int               `json:"checkpointMaxBytes"`
	CheckpointAt       int64             `json:"checkpointAt"`
	CheckpointBytes    int64             `json:"checkpointBytes"`
	CheckpointFailures uint64            `json:"checkpointFailures"`
	StorageHealthy     bool              `json:"storageHealthy"`
	Restored           bool              `json:"restored"`
	AcceptedRequests   uint64            `json:"acceptedRequests"`
	AcceptedPoints     uint64            `json:"acceptedPoints"`
	ExpiredPoints      uint64            `json:"expiredPoints"`
	RejectedRequests   map[string]uint64 `json:"rejectedRequests"`
	Series             []Series          `json:"series"`
}
