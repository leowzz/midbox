package kafka

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Inspect implements core.Inspector for the unified MidBox Stream Workbench.
func (s *Service) Inspect(ctx context.Context, action string, params map[string]any) (any, error) {
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()

	if !s.running.Load() || s.logs == nil || s.groups == nil {
		return nil, fmt.Errorf("kafka service is not running")
	}

	switch action {
	case "overview":
		return s.inspectOverview(), nil
	case "topics":
		return s.inspectTopics(), nil
	case "create_topic":
		return s.inspectCreateTopic(params)
	case "delete_topic":
		return s.inspectDeleteTopic(params)
	case "messages":
		return s.inspectMessages(params)
	case "produce":
		return s.inspectProduce(params)
	case "groups":
		return s.inspectGroups(), nil
	case "group_offsets":
		return s.inspectGroupOffsets(params)
	case "reset_offset":
		return s.inspectResetOffset(params)
	case "seed_demo":
		return s.inspectSeedDemo()
	default:
		return nil, fmt.Errorf("unsupported kafka inspect action %q", action)
	}
}

func (s *Service) inspectOverview() map[string]any {
	topicCount, partCount, msgCount, storageBytes := s.logs.Stats()
	m := s.metricsLocked()
	return map[string]any{
		"broker_id":       brokerNodeID,
		"cluster_id":      brokerClusterID,
		"host":            s.advertisedHost(),
		"port":            s.opts.Port,
		"topic_count":     topicCount,
		"partition_count": partCount,
		"total_messages":  msgCount,
		"storage_bytes":   storageBytes,
		"group_count":     s.groups.GroupCount(),
		"connections":     m.Connections,
		"total_ops":       m.TotalOps,
		"ops_per_sec":     m.OpsPerSec,
		"config": map[string]any{
			"num_partitions":     s.numPartitions,
			"auto_create_topics": s.autoCreateTopics,
			"retention_mb":       s.retentionMB,
			"retention_ms":       s.retentionMs,
			"fsync":              s.fsync,
		},
	}
}

func (s *Service) inspectTopics() map[string]any {
	topics := s.logs.ListTopics()
	items := make([]map[string]any, 0, len(topics))
	var totalMessages int64
	for _, t := range topics {
		parts := make([]map[string]any, 0, t.NumPartitions)
		var topicMsgs int64
		var topicBytes int64
		for p, pl := range t.Partitions {
			base, next, bytes, _ := pl.Watermarks()
			cnt := next - base
			topicMsgs += cnt
			topicBytes += bytes
			parts = append(parts, map[string]any{
				"id":            p,
				"base_offset":   base,
				"next_offset":   next,
				"message_count": cnt,
				"storage_bytes": bytes,
			})
		}
		totalMessages += topicMsgs
		items = append(items, map[string]any{
			"name":           t.Name,
			"num_partitions": t.NumPartitions,
			"message_count":  topicMsgs,
			"storage_bytes":  topicBytes,
			"created_at":     t.CreatedAt.Format(time.RFC3339),
			"partitions":     parts,
		})
	}
	return map[string]any{
		"topics":         items,
		"total_topics":   len(items),
		"total_messages": totalMessages,
	}
}

func (s *Service) inspectCreateTopic(params map[string]any) (any, error) {
	name := strings.TrimSpace(optString(params, "name", ""))
	if name == "" {
		return nil, fmt.Errorf("topic name is required")
	}
	partitions := int32(optInt(params, "partitions", s.numPartitions))
	t, code, err := s.logs.CreateTopic(name, partitions)
	if code != ErrNone {
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("failed to create topic (code %d)", code)
	}
	return map[string]any{
		"status":         "created",
		"name":           t.Name,
		"num_partitions": t.NumPartitions,
	}, nil
}

func (s *Service) inspectDeleteTopic(params map[string]any) (any, error) {
	name := strings.TrimSpace(optString(params, "name", ""))
	if name == "" {
		return nil, fmt.Errorf("topic name is required")
	}
	code := s.logs.DeleteTopic(name)
	if code != ErrNone {
		return nil, fmt.Errorf("topic %q not found", name)
	}
	return map[string]any{
		"status": "deleted",
		"name":   name,
	}, nil
}

type inspectedMessage struct {
	Topic     string            `json:"topic"`
	Partition int32             `json:"partition"`
	Offset    int64             `json:"offset"`
	Timestamp int64             `json:"timestamp"`
	Key       string            `json:"key"`
	Value     string            `json:"value"`
	Headers   map[string]string `json:"headers,omitempty"`
	SizeBytes int               `json:"size_bytes"`
}

func (s *Service) inspectMessages(params map[string]any) (any, error) {
	topicName := strings.TrimSpace(optString(params, "topic", ""))
	if topicName == "" {
		return nil, fmt.Errorf("topic is required")
	}
	t, ok := s.logs.GetTopic(topicName)
	if !ok {
		return nil, fmt.Errorf("topic %q not found", topicName)
	}

	partParam := optInt(params, "partition", -1)
	offsetParam := optInt64(params, "offset", -1)
	seek := strings.ToLower(strings.TrimSpace(optString(params, "seek", "")))
	limit := optInt(params, "limit", 50)
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}

	if seek == "" {
		if offsetParam < 0 {
			seek = "latest"
		} else {
			seek = "offset"
		}
	}

	var targetParts []int32
	if partParam < 0 {
		for p := int32(0); p < t.NumPartitions; p++ {
			targetParts = append(targetParts, p)
		}
	} else {
		if partParam >= int(t.NumPartitions) {
			return nil, fmt.Errorf("partition %d out of range for topic %q", partParam, topicName)
		}
		targetParts = []int32{int32(partParam)}
	}

	watermarks := make([]map[string]any, 0, t.NumPartitions)
	for p, pl := range t.Partitions {
		base, next, _, _ := pl.Watermarks()
		watermarks = append(watermarks, map[string]any{
			"partition":   p,
			"base_offset": base,
			"next_offset": next,
		})
	}

	msgs := make([]inspectedMessage, 0, limit)
	for _, p := range targetParts {
		pl := t.Partitions[p]
		base, next, _, _ := pl.Watermarks()
		var start int64
		switch seek {
		case "earliest":
			start = base
		case "latest":
			start = next - int64(limit)
			if start < base {
				start = base
			}
		default:
			start = offsetParam
			if start < base {
				start = base
			}
		}
		if start >= next {
			continue
		}
		recs, _, _, _ := pl.Read(start, 4*1024*1024, limit)
		for _, rec := range recs {
			var hdrs map[string]string
			if len(rec.Headers) > 0 {
				hdrs = make(map[string]string, len(rec.Headers))
				for _, h := range rec.Headers {
					hdrs[h.Key] = string(h.Value)
				}
			}
			msgs = append(msgs, inspectedMessage{
				Topic:     topicName,
				Partition: p,
				Offset:    rec.Offset,
				Timestamp: rec.Timestamp,
				Key:       string(rec.Key),
				Value:     string(rec.Value),
				Headers:   hdrs,
				SizeBytes: len(rec.Key) + len(rec.Value),
			})
		}
	}

	// Sort across partitions chronologically, keeping newest `limit` when tailing (`latest`).
	sort.Slice(msgs, func(i, j int) bool {
		if msgs[i].Timestamp != msgs[j].Timestamp {
			return msgs[i].Timestamp < msgs[j].Timestamp
		}
		if msgs[i].Partition != msgs[j].Partition {
			return msgs[i].Partition < msgs[j].Partition
		}
		return msgs[i].Offset < msgs[j].Offset
	})
	if len(msgs) > limit {
		if seek == "latest" {
			msgs = msgs[len(msgs)-limit:]
		} else {
			msgs = msgs[:limit]
		}
	}

	return map[string]any{
		"topic":                topicName,
		"partition":            partParam,
		"seek":                 seek,
		"messages":             msgs,
		"partition_watermarks": watermarks,
	}, nil
}

func (s *Service) inspectProduce(params map[string]any) (any, error) {
	topicName := strings.TrimSpace(optString(params, "topic", ""))
	if topicName == "" {
		return nil, fmt.Errorf("topic is required")
	}
	partParam := int32(optInt(params, "partition", -1))
	keyStr := optString(params, "key", "")
	valStr := optString(params, "value", "")

	var keyBytes []byte
	if keyStr != "" {
		keyBytes = []byte(keyStr)
	}
	var headers []Header
	if rawH, ok := params["headers"]; ok && rawH != nil {
		switch hm := rawH.(type) {
		case map[string]any:
			keys := make([]string, 0, len(hm))
			for k := range hm {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				if strings.TrimSpace(k) == "" {
					continue
				}
				headers = append(headers, Header{Key: k, Value: []byte(fmt.Sprint(hm[k]))})
			}
		case []any:
			for _, item := range hm {
				if m, ok := item.(map[string]any); ok {
					k := strings.TrimSpace(optString(m, "key", ""))
					if k != "" {
						headers = append(headers, Header{Key: k, Value: []byte(optString(m, "value", ""))})
					}
				}
			}
		}
	}

	nowMs := time.Now().UnixMilli()
	rec := Record{
		Timestamp: nowMs,
		Key:       keyBytes,
		Value:     []byte(valStr),
		Headers:   headers,
	}
	part, offset, code, err := s.logs.Append(topicName, partParam, []Record{rec})
	if code != ErrNone || err != nil {
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("produce failed (code %d)", code)
	}
	s.totalOps.Add(1)
	return map[string]any{
		"topic":     topicName,
		"partition": part,
		"offset":    offset,
		"timestamp": nowMs,
	}, nil
}

func (s *Service) buildGroupDetail(g GroupSnapshot) map[string]any {
	members := make([]map[string]any, 0, len(g.Members))
	for _, m := range g.Members {
		members = append(members, map[string]any{
			"member_id":      m.MemberID,
			"client_id":      m.ClientID,
			"client_host":    m.ClientHost,
			"last_heartbeat": m.LastHeartbeat.UTC().Format(time.RFC3339),
		})
	}

	topicSet := make(map[string]struct{})
	offsets := make([]map[string]any, 0)
	var totalLag int64

	topicNames := make([]string, 0, len(g.Offsets))
	for name := range g.Offsets {
		topicNames = append(topicNames, name)
	}
	sort.Strings(topicNames)

	for _, topicName := range topicNames {
		topicSet[topicName] = struct{}{}
		parts := g.Offsets[topicName]
		pids := make([]int32, 0, len(parts))
		for p := range parts {
			pids = append(pids, p)
		}
		sort.Slice(pids, func(i, j int) bool { return pids[i] < pids[j] })

		t, topicExists := s.logs.GetTopic(topicName)
		for _, p := range pids {
			co := parts[p]
			var leo int64
			var base int64
			if topicExists && p >= 0 && p < t.NumPartitions {
				base, leo, _, _ = t.Partitions[p].Watermarks()
			}
			lag := leo - co.Offset
			if lag < 0 {
				lag = 0
			}
			totalLag += lag
			offsets = append(offsets, map[string]any{
				"topic":            topicName,
				"partition":        p,
				"committed_offset": co.Offset,
				"log_start_offset": base,
				"log_end_offset":   leo,
				"lag":              lag,
				"metadata":         co.Metadata,
				"committed_at":     co.CommittedAt.Format(time.RFC3339),
			})
		}
	}

	topics := make([]string, 0, len(topicSet))
	for name := range topicSet {
		topics = append(topics, name)
	}
	sort.Strings(topics)

	return map[string]any{
		"group_id":      g.GroupID,
		"state":         g.State,
		"protocol_type": g.ProtocolType,
		"protocol_name": g.ProtocolName,
		"generation_id": g.GenerationID,
		"leader":        g.LeaderID,
		"member_count":  len(members),
		"members":       members,
		"topics":        topics,
		"total_lag":     totalLag,
		"offsets":       offsets,
	}
}

func (s *Service) inspectGroups() map[string]any {
	snaps := s.groups.DescribeGroups(nil)
	items := make([]map[string]any, 0, len(snaps))
	for _, g := range snaps {
		items = append(items, s.buildGroupDetail(g))
	}
	return map[string]any{
		"groups": items,
		"total":  len(items),
	}
}

func (s *Service) inspectGroupOffsets(params map[string]any) (any, error) {
	gid := strings.TrimSpace(optString(params, "group_id", ""))
	if gid == "" {
		return nil, fmt.Errorf("group_id is required")
	}
	snaps := s.groups.DescribeGroups([]string{gid})
	if len(snaps) == 0 {
		return nil, fmt.Errorf("group %q not found", gid)
	}
	return s.buildGroupDetail(snaps[0]), nil
}

func (s *Service) inspectResetOffset(params map[string]any) (any, error) {
	gid := strings.TrimSpace(optString(params, "group_id", ""))
	topicName := strings.TrimSpace(optString(params, "topic", ""))
	if gid == "" || topicName == "" {
		return nil, fmt.Errorf("group_id and topic are required")
	}
	t, ok := s.logs.GetTopic(topicName)
	if !ok {
		return nil, fmt.Errorf("topic %q not found", topicName)
	}
	partParam := optInt(params, "partition", -1)
	mode := strings.ToLower(strings.TrimSpace(optString(params, "mode", "latest")))
	explicitOffset := optInt64(params, "offset", 0)

	var targetParts []int32
	if partParam < 0 {
		for p := int32(0); p < t.NumPartitions; p++ {
			targetParts = append(targetParts, p)
		}
	} else {
		if partParam >= int(t.NumPartitions) {
			return nil, fmt.Errorf("partition %d out of range", partParam)
		}
		targetParts = []int32{int32(partParam)}
	}

	for _, p := range targetParts {
		base, next, _, _ := t.Partitions[p].Watermarks()
		var target int64
		switch mode {
		case "earliest":
			target = base
		case "latest":
			target = next
		default:
			target = explicitOffset
			if target < base {
				target = base
			}
			if target > next {
				target = next
			}
		}
		s.groups.CommitOffset(gid, topicName, p, target, "reset-via-console")
	}

	return s.inspectGroupOffsets(map[string]any{"group_id": gid})
}

func (s *Service) inspectSeedDemo() (any, error) {
	demoTopics := []struct {
		name       string
		partitions int32
		records    []struct {
			key     string
			value   string
			headers []Header
		}
	}{
		{
			name:       "orders.events",
			partitions: 3,
			records: []struct {
				key     string
				value   string
				headers []Header
			}{
				{
					key:     "ord-9001",
					value:   `{"event":"order.created","order_id":"ord-9001","user_id":"u-42","amount_cents":12900,"currency":"USD","items":2}`,
					headers: []Header{{Key: "source", Value: []byte("checkout-api")}, {Key: "schema", Value: []byte("v2")}},
				},
				{
					key:     "ord-9002",
					value:   `{"event":"order.paid","order_id":"ord-9002","user_id":"u-108","amount_cents":4500,"currency":"USD","provider":"stripe"}`,
					headers: []Header{{Key: "source", Value: []byte("billing-svc")}, {Key: "trace_id", Value: []byte("tr-8f91a")}},
				},
				{
					key:     "ord-9003",
					value:   `{"event":"order.shipped","order_id":"ord-9003","carrier":"dhl","tracking":"DHL-771209","region":"us-west"}`,
					headers: []Header{{Key: "source", Value: []byte("fulfillment")}},
				},
				{
					key:     "ord-9001",
					value:   `{"event":"order.fulfilled","order_id":"ord-9001","elapsed_ms":842,"warehouse":"sjc-01"}`,
					headers: []Header{{Key: "source", Value: []byte("fulfillment")}},
				},
			},
		},
		{
			name:       "payments.ledger",
			partitions: 2,
			records: []struct {
				key     string
				value   string
				headers []Header
			}{
				{
					key:     "acct-100",
					value:   `{"entry_id":"ldg-1","type":"capture","amount_cents":12900,"status":"settled"}`,
					headers: []Header{{Key: "idempotency_key", Value: []byte("idem-001")}},
				},
				{
					key:     "acct-204",
					value:   `{"entry_id":"ldg-2","type":"refund","amount_cents":-1500,"reason":"partial_return","status":"settled"}`,
					headers: []Header{{Key: "idempotency_key", Value: []byte("idem-002")}},
				},
			},
		},
		{
			name:       "telemetry.metrics",
			partitions: 3,
			records: []struct {
				key     string
				value   string
				headers []Header
			}{
				{
					key:     "edge-tokyo-1",
					value:   `{"host":"edge-tokyo-1","cpu_pct":24.6,"mem_mb":612,"p99_ms":4.2,"rps":1840}`,
					headers: []Header{{Key: "env", Value: []byte("local")}},
				},
				{
					key:     "edge-fra-2",
					value:   `{"host":"edge-fra-2","cpu_pct":31.1,"mem_mb":740,"p99_ms":6.8,"rps":2190}`,
					headers: []Header{{Key: "env", Value: []byte("local")}},
				},
			},
		},
	}

	seededMessages := 0
	for _, dt := range demoTopics {
		_, _, _ = s.logs.CreateTopic(dt.name, dt.partitions)
		for _, r := range dt.records {
			_, _, code, err := s.logs.Append(dt.name, -1, []Record{{
				Timestamp: time.Now().UnixMilli(),
				Key:       []byte(r.key),
				Value:     []byte(r.value),
				Headers:   r.headers,
			}})
			if code == ErrNone && err == nil {
				seededMessages++
			}
		}
	}

	// Seed a demo consumer group with realistic committed offsets & lag.
	if t, ok := s.logs.GetTopic("orders.events"); ok {
		for p := int32(0); p < t.NumPartitions; p++ {
			base, next, _, _ := t.Partitions[p].Watermarks()
			committed := next - 1
			if committed < base {
				committed = base
			}
			s.groups.CommitOffset("analytics-worker", "orders.events", p, committed, "demo-seed")
		}
	}
	if t, ok := s.logs.GetTopic("payments.ledger"); ok {
		for p := int32(0); p < t.NumPartitions; p++ {
			_, next, _, _ := t.Partitions[p].Watermarks()
			s.groups.CommitOffset("ledger-auditor", "payments.ledger", p, next, "demo-seed")
		}
	}

	return map[string]any{
		"status":          "seeded",
		"seeded_messages": seededMessages,
		"topics":          []string{"orders.events", "payments.ledger", "telemetry.metrics"},
	}, nil
}

func optString(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	if v, ok := m[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return def
}

func optBool(m map[string]any, key string, def bool) bool {
	if m == nil {
		return def
	}
	if v, ok := m[key]; ok {
		if b, ok := v.(bool); ok {
			return b
		}
	}
	return def
}

func optInt(m map[string]any, key string, def int) int {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok {
		return def
	}
	switch n := v.(type) {
	case int:
		return n
	case int32:
		return int(n)
	case int64:
		return int(n)
	case float64:
		return int(n)
	case string:
		if parsed, err := strconv.Atoi(n); err == nil {
			return parsed
		}
	}
	return def
}

func optInt64(m map[string]any, key string, def int64) int64 {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok {
		return def
	}
	switch n := v.(type) {
	case int:
		return int64(n)
	case int32:
		return int64(n)
	case int64:
		return n
	case float64:
		return int64(n)
	case string:
		if parsed, err := strconv.ParseInt(n, 10, 64); err == nil {
			return parsed
		}
	}
	return def
}
