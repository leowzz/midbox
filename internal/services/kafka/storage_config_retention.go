package kafka

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	ConfigOpSet      int8 = 0
	ConfigOpDelete   int8 = 1
	ConfigOpAppend   int8 = 2
	ConfigOpSubtract int8 = 3
)

type ConfigAlterOp struct {
	Name  string
	Op    int8
	Value *string
}

// AlterTopicConfigs replaces dynamic config overrides for a topic.
func (lm *LogManager) AlterTopicConfigs(name string, configs map[string]*string, validateOnly bool) (int16, error) {
	nextCfg := make(map[string]string, len(configs))
	for k, v := range configs {
		if k == "" || v == nil {
			continue
		}
		nextCfg[k] = *v
	}
	if err := validateTopicConfigs(nextCfg); err != nil {
		return ErrInvalidConfig, err
	}

	lm.mu.Lock()
	t, ok := lm.topics[name]
	if !ok {
		lm.mu.Unlock()
		return ErrUnknownTopicOrPartition, fmt.Errorf("topic %q does not exist", name)
	}
	if validateOnly {
		lm.mu.Unlock()
		return ErrNone, nil
	}

	updated := &Topic{
		Name:          t.Name,
		NumPartitions: t.NumPartitions,
		CreatedAt:     t.CreatedAt,
		Partitions:    t.Partitions,
		Configs:       nextCfg,
	}
	updated.rrCounter.Store(t.rrCounter.Load())
	lm.topics[name] = updated

	segMax := topicSegmentMaxBytes(lm.segmentMaxBytes, nextCfg)
	for _, pl := range updated.Partitions {
		pl.setSegmentMaxBytes(segMax)
	}
	err := lm.saveMetadataLocked()
	lm.mu.Unlock()
	if err != nil {
		return ErrInvalidRequest, err
	}
	return ErrNone, nil
}

// IncrementalAlterTopicConfigs applies SET/DELETE/APPEND/SUBTRACT operations to a topic's configs.
func (lm *LogManager) IncrementalAlterTopicConfigs(name string, ops []ConfigAlterOp, validateOnly bool) (int16, error) {
	lm.mu.Lock()
	t, ok := lm.topics[name]
	if !ok {
		lm.mu.Unlock()
		return ErrUnknownTopicOrPartition, fmt.Errorf("topic %q does not exist", name)
	}

	nextCfg := cloneStringMap(t.Configs)
	if err := applyConfigAlterOps(nextCfg, ops); err != nil {
		lm.mu.Unlock()
		return ErrInvalidConfig, err
	}
	if err := validateTopicConfigs(nextCfg); err != nil {
		lm.mu.Unlock()
		return ErrInvalidConfig, err
	}
	if validateOnly {
		lm.mu.Unlock()
		return ErrNone, nil
	}

	updated := &Topic{
		Name:          t.Name,
		NumPartitions: t.NumPartitions,
		CreatedAt:     t.CreatedAt,
		Partitions:    t.Partitions,
		Configs:       nextCfg,
	}
	updated.rrCounter.Store(t.rrCounter.Load())
	lm.topics[name] = updated

	segMax := topicSegmentMaxBytes(lm.segmentMaxBytes, nextCfg)
	for _, pl := range updated.Partitions {
		pl.setSegmentMaxBytes(segMax)
	}
	err := lm.saveMetadataLocked()
	lm.mu.Unlock()
	if err != nil {
		return ErrInvalidRequest, err
	}
	return ErrNone, nil
}

// BrokerConfigsSnapshot returns a copy of dynamic broker config overrides.
func (lm *LogManager) BrokerConfigsSnapshot() map[string]string {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	return cloneStringMap(lm.brokerConfigs)
}

// AlterBrokerConfigs replaces dynamic broker config overrides.
func (lm *LogManager) AlterBrokerConfigs(configs map[string]*string, validateOnly bool) (int16, error) {
	nextCfg := make(map[string]string, len(configs))
	for k, v := range configs {
		if k == "" || v == nil {
			continue
		}
		nextCfg[k] = *v
	}
	if err := validateTopicConfigs(nextCfg); err != nil {
		return ErrInvalidConfig, err
	}
	if validateOnly {
		return ErrNone, nil
	}
	lm.mu.Lock()
	lm.brokerConfigs = nextCfg
	err := lm.saveMetadataLocked()
	lm.mu.Unlock()
	if err != nil {
		return ErrInvalidRequest, err
	}
	return ErrNone, nil
}

// IncrementalAlterBrokerConfigs applies incremental config ops to broker overrides.
func (lm *LogManager) IncrementalAlterBrokerConfigs(ops []ConfigAlterOp, validateOnly bool) (int16, error) {
	lm.mu.Lock()
	nextCfg := cloneStringMap(lm.brokerConfigs)
	if err := applyConfigAlterOps(nextCfg, ops); err != nil {
		lm.mu.Unlock()
		return ErrInvalidConfig, err
	}
	if err := validateTopicConfigs(nextCfg); err != nil {
		lm.mu.Unlock()
		return ErrInvalidConfig, err
	}
	if validateOnly {
		lm.mu.Unlock()
		return ErrNone, nil
	}
	lm.brokerConfigs = nextCfg
	err := lm.saveMetadataLocked()
	lm.mu.Unlock()
	if err != nil {
		return ErrInvalidRequest, err
	}
	return ErrNone, nil
}

func (lm *LogManager) enforceRetention() {
	type partKey struct {
		topic     string
		partition int32
	}
	type evictAgg struct {
		segments int
		bytes    int64
	}
	var evicted map[partKey]*evictAgg
	for lm.totalStorage.Load() > lm.retentionBytes {
		var victim *PartitionLog
		var oldestTime time.Time

		lm.mu.RLock()
		for _, t := range lm.topics {
			for _, pl := range t.Partitions {
				ct, _, ok := pl.oldestClosedSegment()
				if !ok {
					continue
				}
				if victim == nil || ct.Before(oldestTime) {
					victim = pl
					oldestTime = ct
				}
			}
		}
		lm.mu.RUnlock()

		if victim == nil {
			break
		}
		freed, droppedMsgs := victim.dropOldestClosedSegment()
		if freed <= 0 {
			break
		}
		lm.totalStorage.Add(-freed)
		if droppedMsgs > 0 {
			lm.totalMessages.Add(-droppedMsgs)
		}
		if lm.logger.Active() {
			if evicted == nil {
				evicted = make(map[partKey]*evictAgg)
			}
			k := partKey{topic: victim.topic, partition: victim.partition}
			agg := evicted[k]
			if agg == nil {
				agg = &evictAgg{}
				evicted[k] = agg
			}
			agg.segments++
			agg.bytes += freed
		}
	}
	for k, agg := range evicted {
		lm.logger.Info("retention.evicted", fmt.Sprintf("evicted %d segments (%d bytes) from %s[%d]", agg.segments, agg.bytes, k.topic, k.partition), map[string]any{
			"topic":            k.topic,
			"partition":        int(k.partition),
			"segments_deleted": agg.segments,
			"bytes_freed":      agg.bytes,
		})
	}
}

// EnforceTimeRetention drops sealed segments older than each topic's effective retention.ms
// (or broker default retention_ms), and enforces per-topic retention.bytes if configured.
func (lm *LogManager) EnforceTimeRetention(now time.Time) {
	lm.mu.RLock()
	topics := make([]*Topic, 0, len(lm.topics))
	for _, t := range lm.topics {
		topics = append(topics, t)
	}
	lm.mu.RUnlock()

	nowMs := now.UnixMilli()
	for _, t := range topics {
		retMs := lm.effectiveRetentionMs(t)
		perPartLimit := topicRetentionBytes(t)
		if retMs <= 0 && perPartLimit <= 0 {
			continue
		}
		for _, pl := range t.Partitions {
			var segsDeleted int
			var bytesFreed int64
			if retMs > 0 {
				cutoffMs := nowMs - retMs
				freed, droppedMsgs, delSegs := pl.dropExpiredSegments(cutoffMs)
				if freed > 0 {
					lm.totalStorage.Add(-freed)
				}
				if droppedMsgs > 0 {
					lm.totalMessages.Add(-droppedMsgs)
				}
				segsDeleted += delSegs
				bytesFreed += freed
			}
			if perPartLimit > 0 {
				for {
					_, _, partBytes, _ := pl.Watermarks()
					if partBytes <= perPartLimit {
						break
					}
					freed, droppedMsgs := pl.dropOldestClosedSegment()
					if freed <= 0 {
						break
					}
					segsDeleted++
					bytesFreed += freed
					lm.totalStorage.Add(-freed)
					if droppedMsgs > 0 {
						lm.totalMessages.Add(-droppedMsgs)
					}
				}
			}
			if segsDeleted > 0 {
				lm.logger.Info("retention.evicted", fmt.Sprintf("evicted %d segments (%d bytes) from %s[%d]", segsDeleted, bytesFreed, pl.topic, pl.partition), map[string]any{
					"topic":            pl.topic,
					"partition":        int(pl.partition),
					"segments_deleted": segsDeleted,
					"bytes_freed":      bytesFreed,
				})
			}
		}
	}
}

func (lm *LogManager) effectiveRetentionMs(t *Topic) int64 {
	if raw, ok := t.Configs["retention.ms"]; ok {
		if v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64); err == nil {
			if v <= 0 {
				return 0
			}
			return v
		}
	}
	return lm.retentionMs
}

func topicRetentionBytes(t *Topic) int64 {
	if raw, ok := t.Configs["retention.bytes"]; ok {
		if v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64); err == nil && v > 0 {
			return v
		}
	}
	return 0
}

func topicSegmentMaxBytes(defaultSegMax int64, cfg map[string]string) int64 {
	if raw, ok := cfg["segment.bytes"]; ok {
		if v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64); err == nil && v >= 64 {
			return v
		}
	}
	return defaultSegMax
}

func cloneStringMap(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func validateTopicConfigs(cfg map[string]string) error {
	for k, v := range cfg {
		val := strings.TrimSpace(v)
		switch k {
		case "retention.ms", "log.retention.ms":
			n, err := strconv.ParseInt(val, 10, 64)
			if err != nil || n < -1 {
				return fmt.Errorf("invalid %s=%q", k, v)
			}
		case "retention.bytes", "log.retention.bytes":
			n, err := strconv.ParseInt(val, 10, 64)
			if err != nil || n < -1 {
				return fmt.Errorf("invalid %s=%q", k, v)
			}
		case "segment.bytes", "log.segment.bytes":
			n, err := strconv.ParseInt(val, 10, 64)
			if err != nil || n < 64 {
				return fmt.Errorf("invalid %s=%q", k, v)
			}
		case "cleanup.policy":
			if val == "" {
				return fmt.Errorf("invalid cleanup.policy=%q", v)
			}
			for _, part := range strings.Split(val, ",") {
				p := strings.TrimSpace(part)
				if p != "delete" && p != "compact" {
					return fmt.Errorf("invalid cleanup.policy=%q", v)
				}
			}
		}
	}
	return nil
}

func applyConfigAlterOps(cfg map[string]string, ops []ConfigAlterOp) error {
	for _, op := range ops {
		if op.Name == "" {
			return errors.New("empty config name")
		}
		switch op.Op {
		case ConfigOpSet:
			if op.Value == nil {
				delete(cfg, op.Name)
			} else {
				cfg[op.Name] = *op.Value
			}
		case ConfigOpDelete:
			delete(cfg, op.Name)
		case ConfigOpAppend:
			if op.Value == nil || *op.Value == "" {
				continue
			}
			if existing, ok := cfg[op.Name]; ok && existing != "" {
				cfg[op.Name] = existing + "," + *op.Value
			} else {
				cfg[op.Name] = *op.Value
			}
		case ConfigOpSubtract:
			if op.Value == nil || *op.Value == "" {
				continue
			}
			existing, ok := cfg[op.Name]
			if !ok {
				continue
			}
			removeSet := make(map[string]struct{})
			for _, item := range strings.Split(*op.Value, ",") {
				removeSet[strings.TrimSpace(item)] = struct{}{}
			}
			var kept []string
			for _, item := range strings.Split(existing, ",") {
				trimmed := strings.TrimSpace(item)
				if trimmed == "" {
					continue
				}
				if _, drop := removeSet[trimmed]; !drop {
					kept = append(kept, trimmed)
				}
			}
			if len(kept) == 0 {
				delete(cfg, op.Name)
			} else {
				cfg[op.Name] = strings.Join(kept, ",")
			}
		default:
			return fmt.Errorf("unsupported config operation %d", op.Op)
		}
	}
	return nil
}
