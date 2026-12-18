package nats

import (
	"fmt"
	"time"
)

// JetStream API response types matching NATS Server wire protocol.
const (
	jsTypeAccountInfo     = "io.nats.jetstream.api.v1.account_info_response"
	jsTypeStreamCreate    = "io.nats.jetstream.api.v1.stream_create_response"
	jsTypeStreamUpdate    = "io.nats.jetstream.api.v1.stream_update_response"
	jsTypeStreamInfo      = "io.nats.jetstream.api.v1.stream_info_response"
	jsTypeStreamDelete    = "io.nats.jetstream.api.v1.stream_delete_response"
	jsTypeStreamNames     = "io.nats.jetstream.api.v1.stream_names_response"
	jsTypeStreamList      = "io.nats.jetstream.api.v1.stream_list_response"
	jsTypeStreamPurge     = "io.nats.jetstream.api.v1.stream_purge_response"
	jsTypeStreamMsgGet    = "io.nats.jetstream.api.v1.stream_msg_get_response"
	jsTypeStreamMsgDelete = "io.nats.jetstream.api.v1.stream_msg_delete_response"
	jsTypeConsumerCreate  = "io.nats.jetstream.api.v1.consumer_create_response"
	jsTypeConsumerInfo    = "io.nats.jetstream.api.v1.consumer_info_response"
	jsTypeConsumerDelete  = "io.nats.jetstream.api.v1.consumer_delete_response"
	jsTypeConsumerNames   = "io.nats.jetstream.api.v1.consumer_names_response"
	jsTypeConsumerList    = "io.nats.jetstream.api.v1.consumer_list_response"
	jsTypePubAck          = "io.nats.jetstream.api.v1.pub_ack_response"
)

// Standard NATS JetStream API error codes (err_code).
const (
	jsErrCodeBadRequest            uint16 = 10003
	jsErrCodeNotEnabled            uint16 = 10008
	jsErrCodeConsumerCreate        uint16 = 10012
	jsErrCodeConsumerNotFound      uint16 = 10014
	jsErrCodeNoMessageFound        uint16 = 10037
	jsErrCodeStreamInvalidConfig   uint16 = 10052
	jsErrCodeMaxMsgSize            uint16 = 10054
	jsErrCodeOperationNotAllowed   uint16 = 10055
	jsErrCodeStreamConfigConflict  uint16 = 10058
	jsErrCodeStreamNotFound        uint16 = 10059
	jsErrCodeStreamNotMatch        uint16 = 10060
	jsErrCodeSubjectOverlap        uint16 = 10065
	jsErrCodeWrongLastMsgID        uint16 = 10070
	jsErrCodeWrongLastSeq          uint16 = 10071
	jsErrCodeDiscardNew            uint16 = 10077
	jsErrCodeRollupNotAllowed      uint16 = 10085
	jsErrCodeConsumerAlreadyExists uint16 = 10148
	jsErrCodeConsumerDoesNotExist  uint16 = 10149
)

// Standard JetStream header names.
const (
	hdrMsgID             = "Nats-Msg-Id"
	hdrExpectedStream    = "Nats-Expected-Stream"
	hdrExpectedLastMsgID = "Nats-Expected-Last-Msg-Id"
	hdrExpectedLastSeq   = "Nats-Expected-Last-Sequence"
	hdrExpectedSubjSeq   = "Nats-Expected-Last-Subject-Sequence"
	hdrRollup            = "Nats-Rollup"
	hdrMsgTTL            = "Nats-TTL"
	hdrStream            = "Nats-Stream"
	hdrSequence          = "Nats-Sequence"
	hdrTimeStamp         = "Nats-Time-Stamp"
	hdrSubject           = "Nats-Subject"
	hdrMsgSize           = "Nats-Msg-Size"
	hdrPendingMessages   = "Nats-Pending-Messages"
	hdrKVOperation       = "KV-Operation"
)

const (
	jsDefaultDuplicateWindow = 2 * time.Minute
	jsDefaultAckWait         = 30 * time.Second
	jsDefaultMaxAckPending   = 1000
	jsDefaultMaxWaiting      = 512
	jsListPageLimit          = 256
)

// JSApiError is the standard JetStream API error payload.
type JSApiError struct {
	Code        int    `json:"code"`
	ErrCode     uint16 `json:"err_code,omitempty"`
	Description string `json:"description,omitempty"`
}

// JSApiResponse is embedded in all JetStream API responses.
type JSApiResponse struct {
	Type  string      `json:"type"`
	Error *JSApiError `json:"error,omitempty"`
}

func jsErrResp(respType string, code int, errCode uint16, desc string) JSApiResponse {
	return JSApiResponse{
		Type: respType,
		Error: &JSApiError{
			Code:        code,
			ErrCode:     errCode,
			Description: desc,
		},
	}
}

// JSApiAccountInfoResponse is returned by $JS.API.INFO.
type JSApiAccountInfoResponse struct {
	JSApiResponse
	Memory          uint64          `json:"memory"`
	Storage         uint64          `json:"storage"`
	ReservedMemory  uint64          `json:"reserved_memory"`
	ReservedStorage uint64          `json:"reserved_storage"`
	Accounts        int             `json:"accounts"`
	HAAssets        int             `json:"ha_assets"`
	API             JSAPIStats      `json:"api"`
	Streams         int             `json:"streams"`
	Consumers       int             `json:"consumers"`
	Limits          JSAccountLimits `json:"limits"`
	Domain          string          `json:"domain,omitempty"`
}

type JSAPIStats struct {
	Total  uint64 `json:"total"`
	Errors uint64 `json:"errors"`
	Level  int    `json:"level"`
}

type JSAccountLimits struct {
	MaxMemory            int64 `json:"max_memory"`
	MaxStore             int64 `json:"max_storage"`
	MaxStreams           int   `json:"max_streams"`
	MaxConsumers         int   `json:"max_consumers"`
	MaxAckPending        int   `json:"max_ack_pending"`
	MemoryMaxStreamBytes int64 `json:"memory_max_stream_bytes"`
	StoreMaxStreamBytes  int64 `json:"storage_max_stream_bytes"`
	MaxBytesRequired     bool  `json:"max_bytes_required"`
}

// StreamConfig mirrors the NATS JetStream StreamConfig JSON schema.
type StreamConfig struct {
	Name                 string            `json:"name"`
	Description          string            `json:"description,omitempty"`
	Subjects             []string          `json:"subjects,omitempty"`
	Retention            string            `json:"retention"`
	MaxConsumers         int               `json:"max_consumers"`
	MaxMsgs              int64             `json:"max_msgs"`
	MaxBytes             int64             `json:"max_bytes"`
	Discard              string            `json:"discard"`
	DiscardNewPerSubject bool              `json:"discard_new_per_subject,omitempty"`
	MaxAge               time.Duration     `json:"max_age"`
	MaxMsgsPerSubject    int64             `json:"max_msgs_per_subject"`
	MaxMsgSize           int32             `json:"max_msg_size,omitempty"`
	Storage              string            `json:"storage"`
	Replicas             int               `json:"num_replicas"`
	NoAck                bool              `json:"no_ack,omitempty"`
	Duplicates           time.Duration     `json:"duplicate_window,omitempty"`
	Sealed               bool              `json:"sealed,omitempty"`
	DenyDelete           bool              `json:"deny_delete,omitempty"`
	DenyPurge            bool              `json:"deny_purge,omitempty"`
	AllowRollup          bool              `json:"allow_rollup_hdrs,omitempty"`
	AllowDirect          bool              `json:"allow_direct,omitempty"`
	AllowMsgTTL          bool              `json:"allow_msg_ttl,omitempty"`
	Metadata             map[string]string `json:"metadata,omitempty"`
}

// StreamState mirrors NATS JetStream StreamState.
type StreamState struct {
	Msgs        uint64            `json:"messages"`
	Bytes       uint64            `json:"bytes"`
	FirstSeq    uint64            `json:"first_seq"`
	FirstTime   time.Time         `json:"first_ts"`
	LastSeq     uint64            `json:"last_seq"`
	LastTime    time.Time         `json:"last_ts"`
	NumSubjects int               `json:"num_subjects,omitempty"`
	Subjects    map[string]uint64 `json:"subjects,omitempty"`
	NumDeleted  int               `json:"num_deleted,omitempty"`
	Deleted     []uint64          `json:"deleted,omitempty"`
	Consumers   int               `json:"consumer_count"`
}

// StreamInfo is returned by STREAM.CREATE / UPDATE / INFO.
type StreamInfo struct {
	JSApiResponse
	Config    StreamConfig `json:"config"`
	Created   time.Time    `json:"created"`
	State     StreamState  `json:"state"`
	DidCreate bool         `json:"did_create,omitempty"`
}

type StreamInfoRequest struct {
	DeletedDetails bool   `json:"deleted_details,omitempty"`
	SubjectsFilter string `json:"subjects_filter,omitempty"`
	Offset         int    `json:"offset,omitempty"`
}

type StreamDeleteResponse struct {
	JSApiResponse
	Success bool `json:"success,omitempty"`
}

type StreamListRequest struct {
	Offset  int    `json:"offset,omitempty"`
	Subject string `json:"subject,omitempty"`
}

type StreamNamesResponse struct {
	JSApiResponse
	Total   int      `json:"total"`
	Offset  int      `json:"offset"`
	Limit   int      `json:"limit"`
	Streams []string `json:"streams"`
}

type StreamListResponse struct {
	JSApiResponse
	Total   int           `json:"total"`
	Offset  int           `json:"offset"`
	Limit   int           `json:"limit"`
	Streams []*StreamInfo `json:"streams"`
}

type StreamPurgeRequest struct {
	Filter  string `json:"filter,omitempty"`
	Subject string `json:"subject,omitempty"`
	Seq     uint64 `json:"seq,omitempty"`
	Keep    uint64 `json:"keep,omitempty"`
}

type StreamPurgeResponse struct {
	JSApiResponse
	Success bool   `json:"success,omitempty"`
	Purged  uint64 `json:"purged"`
}

type StreamMsgGetRequest struct {
	Seq        uint64   `json:"seq,omitempty"`
	LastBySubj string   `json:"last_by_subj,omitempty"`
	NextBySubj string   `json:"next_by_subj,omitempty"`
	Batch      int      `json:"batch,omitempty"`
	MultiLast  []string `json:"multi_last,omitempty"`
}

type StoredMsg struct {
	Subject string    `json:"subject"`
	Seq     uint64    `json:"seq"`
	Header  []byte    `json:"hdrs,omitempty"`
	Data    []byte    `json:"data,omitempty"`
	Time    time.Time `json:"time"`
}

type StreamMsgGetResponse struct {
	JSApiResponse
	Message *StoredMsg `json:"message,omitempty"`
}

type StreamMsgDeleteRequest struct {
	Seq     uint64 `json:"seq"`
	NoErase bool   `json:"no_erase,omitempty"`
}

type StreamMsgDeleteResponse struct {
	JSApiResponse
	Success bool `json:"success,omitempty"`
}

// PubAck is returned to a JetStream publisher's reply-to inbox.
type PubAck struct {
	Type      string      `json:"type,omitempty"`
	Error     *JSApiError `json:"error,omitempty"`
	Stream    string      `json:"stream,omitempty"`
	Seq       uint64      `json:"seq,omitempty"`
	Domain    string      `json:"domain,omitempty"`
	Duplicate bool        `json:"duplicate,omitempty"`
}

// ConsumerConfig mirrors the NATS JetStream ConsumerConfig JSON schema.
type ConsumerConfig struct {
	Durable           string            `json:"durable_name,omitempty"`
	Name              string            `json:"name,omitempty"`
	Description       string            `json:"description,omitempty"`
	DeliverPolicy     string            `json:"deliver_policy"`
	OptStartSeq       uint64            `json:"opt_start_seq,omitempty"`
	OptStartTime      *time.Time        `json:"opt_start_time,omitempty"`
	AckPolicy         string            `json:"ack_policy"`
	AckWait           time.Duration     `json:"ack_wait,omitempty"`
	MaxDeliver        int               `json:"max_deliver,omitempty"`
	FilterSubject     string            `json:"filter_subject,omitempty"`
	FilterSubjects    []string          `json:"filter_subjects,omitempty"`
	ReplayPolicy      string            `json:"replay_policy,omitempty"`
	DeliverSubject    string            `json:"deliver_subject,omitempty"`
	DeliverGroup      string            `json:"deliver_group,omitempty"`
	FlowControl       bool              `json:"flow_control,omitempty"`
	Heartbeat         time.Duration     `json:"idle_heartbeat,omitempty"`
	HeadersOnly       bool              `json:"headers_only,omitempty"`
	MaxWaiting        int               `json:"max_waiting,omitempty"`
	MaxAckPending     int               `json:"max_ack_pending,omitempty"`
	MaxBatch          int               `json:"max_batch,omitempty"`
	MaxExpires        time.Duration     `json:"max_expires,omitempty"`
	InactiveThreshold time.Duration     `json:"inactive_threshold,omitempty"`
	MemStorage        bool              `json:"mem_storage,omitempty"`
	Metadata          map[string]string `json:"metadata,omitempty"`
}

type CreateConsumerRequest struct {
	Stream string         `json:"stream_name"`
	Config ConsumerConfig `json:"config"`
	Action string         `json:"action,omitempty"`
}

type SequenceInfo struct {
	Consumer uint64     `json:"consumer_seq"`
	Stream   uint64     `json:"stream_seq"`
	Last     *time.Time `json:"last_active,omitempty"`
}

type ConsumerInfo struct {
	JSApiResponse
	Stream         string         `json:"stream_name"`
	Name           string         `json:"name"`
	Created        time.Time      `json:"created"`
	Config         ConsumerConfig `json:"config"`
	Delivered      SequenceInfo   `json:"delivered"`
	AckFloor       SequenceInfo   `json:"ack_floor"`
	NumAckPending  int            `json:"num_ack_pending"`
	NumRedelivered int            `json:"num_redelivered"`
	NumWaiting     int            `json:"num_waiting"`
	NumPending     uint64         `json:"num_pending"`
	PushBound      bool           `json:"push_bound,omitempty"`
}

type ConsumerDeleteResponse struct {
	JSApiResponse
	Success bool `json:"success,omitempty"`
}

type ConsumerNamesResponse struct {
	JSApiResponse
	Total     int      `json:"total"`
	Offset    int      `json:"offset"`
	Limit     int      `json:"limit"`
	Consumers []string `json:"consumers"`
}

type ConsumerListResponse struct {
	JSApiResponse
	Total     int             `json:"total"`
	Offset    int             `json:"offset"`
	Limit     int             `json:"limit"`
	Consumers []*ConsumerInfo `json:"consumers"`
}

type NextRequest struct {
	Expires       time.Duration `json:"expires,omitempty"`
	Batch         int           `json:"batch,omitempty"`
	MaxBytes      int           `json:"max_bytes,omitempty"`
	NoWait        bool          `json:"no_wait,omitempty"`
	IdleHeartbeat time.Duration `json:"idle_heartbeat,omitempty"`
}

type nakPayload struct {
	Delay time.Duration `json:"delay,omitempty"`
}

// jsMessage is an in-memory stored stream message.
type jsMessage struct {
	Seq        uint64
	Subject    string
	RawHeaders []byte
	Payload    []byte
	Timestamp  time.Time
	ExpiresAt  time.Time // non-zero when per-message Nats-TTL is set
}

func (m *jsMessage) sizeBytes() uint64 {
	return uint64(len(m.Subject) + len(m.RawHeaders) + len(m.Payload))
}

// outboundDelivery represents a deferred wire delivery executed outside js.mu.
type outboundDelivery struct {
	routeSubject string
	deliverGroup string
	wireSubject  string
	replyTo      string
	rawHeaders   []byte
	payload      []byte
}

func jsAckSubject(stream, consumer string, delivered int, sseq, cseq uint64, ts time.Time, pending uint64) string {
	return fmt.Sprintf("$JS.ACK.%s.%s.%d.%d.%d.%d.%d",
		stream, consumer, delivered, sseq, cseq, ts.UnixNano(), pending)
}
