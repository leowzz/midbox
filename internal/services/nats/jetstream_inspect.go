package nats

import (
	"encoding/base64"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// JSStreamSummary is a concise inspector view of a JetStream stream.
type JSStreamSummary struct {
	Name        string       `json:"name"`
	Description string       `json:"description,omitempty"`
	Subjects    []string     `json:"subjects"`
	Retention   string       `json:"retention"`
	Storage     string       `json:"storage"`
	Messages    uint64       `json:"messages"`
	Bytes       uint64       `json:"bytes"`
	FirstSeq    uint64       `json:"first_seq"`
	LastSeq     uint64       `json:"last_seq"`
	Consumers   int          `json:"consumers"`
	IsKV        bool         `json:"is_kv"`
	Created     string       `json:"created"`
	Config      StreamConfig `json:"config"`
}

// JSKVBucketSummary is an inspector summary of a NATS KV bucket (backed by KV_<bucket>).
type JSKVBucketSummary struct {
	Bucket  string `json:"bucket"`
	Stream  string `json:"stream"`
	Keys    int    `json:"keys"`
	Values  uint64 `json:"values"`
	Bytes   uint64 `json:"bytes"`
	History int64  `json:"history"`
	Storage string `json:"storage"`
	TTL     string `json:"ttl,omitempty"`
	Created string `json:"created"`
}

// JSKVEntryView is an inspector view of the latest revision of a KV key.
type JSKVEntryView struct {
	Key       string `json:"key"`
	Value     string `json:"value"`
	ValueB64  string `json:"value_b64"`
	Size      int    `json:"size"`
	IsBinary  bool   `json:"is_binary"`
	Revision  uint64 `json:"revision"`
	Operation string `json:"operation"` // PUT | DEL | PURGE
	Created   string `json:"created"`
}

// ApplyOverview injects JetStream summary counters into the NATS overview payload.
func (js *JetStream) ApplyOverview(ov map[string]any) {
	if !js.Enabled() {
		ov["jetstream"] = false
		return
	}
	streams, consumers, msgs, totalBytes, kvBuckets := js.Counts()
	ov["jetstream"] = true
	ov["js_streams"] = streams
	ov["js_consumers"] = consumers
	ov["js_messages"] = msgs
	ov["js_bytes"] = totalBytes
	ov["js_kv_buckets"] = kvBuckets
}

// Counts returns high-level JetStream metrics (streams, consumers, messages, bytes, kvBuckets).
func (js *JetStream) Counts() (streams, consumers int, msgs, totalBytes uint64, kvBuckets int) {
	if !js.Enabled() {
		return 0, 0, 0, 0, 0
	}
	js.mu.RLock()
	defer js.mu.RUnlock()
	streams = len(js.streams)
	for name, s := range js.streams {
		consumers += len(s.consumers)
		msgs += uint64(len(s.msgs))
		totalBytes += s.totalBytes
		if strings.HasPrefix(name, "KV_") {
			kvBuckets++
		}
	}
	return streams, consumers, msgs, totalBytes, kvBuckets
}

// InspectAction handles JetStream-specific MidBox Inspector actions.
// Returns (result, true, err) if action was handled, or (nil, false, nil) if unrecognized.
func (js *JetStream) InspectAction(action string, params map[string]any) (any, bool, error) {
	switch action {
	case "js_overview":
		return js.inspectOverview(), true, nil
	case "js_streams":
		return js.inspectStreams(), true, nil
	case "js_stream_info":
		res, err := js.inspectStreamInfo(optString(params, "stream", ""))
		return res, true, err
	case "js_consumers":
		res, err := js.inspectConsumers(optString(params, "stream", ""))
		return res, true, err
	case "js_kv_buckets":
		return js.inspectKVBuckets(), true, nil
	case "js_kv_entries":
		res, err := js.inspectKVEntries(optString(params, "bucket", ""), optBool(params, "include_deleted", false))
		return res, true, err
	default:
		return nil, false, nil
	}
}

func (js *JetStream) inspectOverview() map[string]any {
	if !js.Enabled() {
		return map[string]any{
			"enabled":    false,
			"streams":    []JSStreamSummary{},
			"kv_buckets": []JSKVBucketSummary{},
		}
	}
	streams, consumers, msgs, totalBytes, kvBuckets := js.Counts()
	return map[string]any{
		"enabled":     true,
		"streams":     streams,
		"consumers":   consumers,
		"messages":    msgs,
		"bytes":       totalBytes,
		"kv_buckets":  kvBuckets,
		"api_total":   js.apiTotal.Load(),
		"api_errors":  js.apiErrors.Load(),
		"stream_list": js.streamSummaries(),
		"bucket_list": js.kvBucketSummaries(),
	}
}

func (js *JetStream) streamSummaries() []JSStreamSummary {
	now := time.Now().UTC()
	js.mu.Lock()
	defer js.mu.Unlock()

	names := make([]string, 0, len(js.streams))
	for name := range js.streams {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]JSStreamSummary, 0, len(names))
	for _, name := range names {
		s := js.streams[name]
		s.expireOldLocked(now)
		out = append(out, JSStreamSummary{
			Name:        s.cfg.Name,
			Description: s.cfg.Description,
			Subjects:    append([]string(nil), s.cfg.Subjects...),
			Retention:   s.cfg.Retention,
			Storage:     s.cfg.Storage,
			Messages:    uint64(len(s.msgs)),
			Bytes:       s.totalBytes,
			FirstSeq:    s.firstSeq,
			LastSeq:     s.lastSeq,
			Consumers:   len(s.consumers),
			IsKV:        strings.HasPrefix(s.cfg.Name, "KV_"),
			Created:     s.created.UTC().Format(time.RFC3339Nano),
			Config:      s.cfg,
		})
	}
	return out
}

func (js *JetStream) inspectStreams() map[string]any {
	if !js.Enabled() {
		return map[string]any{"streams": []JSStreamSummary{}, "total": 0}
	}
	list := js.streamSummaries()
	return map[string]any{
		"streams": list,
		"total":   len(list),
	}
}

func (js *JetStream) inspectStreamInfo(streamName string) (any, error) {
	if !js.Enabled() {
		return nil, fmt.Errorf("jetstream is not enabled")
	}
	if streamName == "" {
		return nil, fmt.Errorf("missing stream parameter")
	}
	now := time.Now().UTC()
	js.mu.Lock()
	defer js.mu.Unlock()
	s, exists := js.streams[streamName]
	if !exists {
		return nil, fmt.Errorf("stream %q not found", streamName)
	}
	s.expireOldLocked(now)
	return StreamInfo{
		Config:  s.cfg,
		Created: s.created,
		State:   s.stateLocked(">", true),
	}, nil
}

func (js *JetStream) inspectConsumers(streamName string) (any, error) {
	if !js.Enabled() {
		return map[string]any{"consumers": []ConsumerInfo{}, "total": 0}, nil
	}
	now := time.Now().UTC()
	js.mu.Lock()
	defer js.mu.Unlock()

	var list []ConsumerInfo
	collect := func(s *jsStream) {
		s.expireOldLocked(now)
		names := make([]string, 0, len(s.consumers))
		for n := range s.consumers {
			names = append(names, n)
		}
		sort.Strings(names)
		for _, n := range names {
			list = append(list, s.consumers[n].infoLocked(s, "", js.broker.router))
		}
	}

	if streamName != "" {
		s, exists := js.streams[streamName]
		if !exists {
			return nil, fmt.Errorf("stream %q not found", streamName)
		}
		collect(s)
	} else {
		sNames := make([]string, 0, len(js.streams))
		for n := range js.streams {
			sNames = append(sNames, n)
		}
		sort.Strings(sNames)
		for _, n := range sNames {
			collect(js.streams[n])
		}
	}
	if list == nil {
		list = []ConsumerInfo{}
	}
	return map[string]any{
		"consumers": list,
		"total":     len(list),
	}, nil
}

func (js *JetStream) kvBucketSummaries() []JSKVBucketSummary {
	now := time.Now().UTC()
	js.mu.Lock()
	defer js.mu.Unlock()

	var names []string
	for name := range js.streams {
		if strings.HasPrefix(name, "KV_") {
			names = append(names, name)
		}
	}
	sort.Strings(names)

	out := make([]JSKVBucketSummary, 0, len(names))
	for _, streamName := range names {
		s := js.streams[streamName]
		s.expireOldLocked(now)
		bucket := strings.TrimPrefix(streamName, "KV_")
		prefix := "$KV." + bucket + "."
		liveKeys := 0
		for subj, seqs := range s.bySubject {
			if !strings.HasPrefix(subj, prefix) || len(seqs) == 0 {
				continue
			}
			lastMsg := s.bySeq[seqs[len(seqs)-1]]
			if lastMsg == nil {
				continue
			}
			_, hdrs, _ := ParseHeaderBlock(lastMsg.RawHeaders)
			op := strings.ToUpper(strings.TrimSpace(getHeaderCI(hdrs, hdrKVOperation)))
			if op != "DEL" && op != "PURGE" {
				liveKeys++
			}
		}
		var ttlStr string
		if s.cfg.MaxAge > 0 {
			ttlStr = s.cfg.MaxAge.String()
		}
		out = append(out, JSKVBucketSummary{
			Bucket:  bucket,
			Stream:  streamName,
			Keys:    liveKeys,
			Values:  uint64(len(s.msgs)),
			Bytes:   s.totalBytes,
			History: s.cfg.MaxMsgsPerSubject,
			Storage: s.cfg.Storage,
			TTL:     ttlStr,
			Created: s.created.UTC().Format(time.RFC3339Nano),
		})
	}
	return out
}

func (js *JetStream) inspectKVBuckets() map[string]any {
	if !js.Enabled() {
		return map[string]any{"buckets": []JSKVBucketSummary{}, "total": 0}
	}
	list := js.kvBucketSummaries()
	return map[string]any{
		"buckets": list,
		"total":   len(list),
	}
}

func (js *JetStream) inspectKVEntries(bucket string, includeDeleted bool) (any, error) {
	if !js.Enabled() {
		return nil, fmt.Errorf("jetstream is not enabled")
	}
	bucket = strings.TrimSpace(bucket)
	if bucket == "" {
		return nil, fmt.Errorf("missing bucket parameter")
	}
	streamName := "KV_" + bucket
	prefix := "$KV." + bucket + "."

	now := time.Now().UTC()
	js.mu.Lock()
	defer js.mu.Unlock()
	s, exists := js.streams[streamName]
	if !exists {
		return nil, fmt.Errorf("kv bucket %q not found", bucket)
	}
	s.expireOldLocked(now)

	entries := make([]JSKVEntryView, 0, len(s.bySubject))
	for subj, seqs := range s.bySubject {
		if !strings.HasPrefix(subj, prefix) || len(seqs) == 0 {
			continue
		}
		m := s.bySeq[seqs[len(seqs)-1]]
		if m == nil {
			continue
		}
		_, hdrs, _ := ParseHeaderBlock(m.RawHeaders)
		op := strings.ToUpper(strings.TrimSpace(getHeaderCI(hdrs, hdrKVOperation)))
		if op == "" {
			op = "PUT"
		}
		if !includeDeleted && (op == "DEL" || op == "PURGE") {
			continue
		}
		entries = append(entries, JSKVEntryView{
			Key:       strings.TrimPrefix(subj, prefix),
			Value:     string(m.Payload),
			ValueB64:  base64.StdEncoding.EncodeToString(m.Payload),
			Size:      len(m.Payload),
			IsBinary:  !utf8.Valid(m.Payload),
			Revision:  m.Seq,
			Operation: op,
			Created:   m.Timestamp.UTC().Format(time.RFC3339Nano),
		})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
	return map[string]any{
		"bucket":  bucket,
		"stream":  streamName,
		"entries": entries,
		"total":   len(entries),
	}, nil
}
