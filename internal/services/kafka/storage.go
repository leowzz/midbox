package kafka

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

// Topic represents a Kafka topic with N PartitionLogs.
// Fields (except rrCounter) are immutable after publication in LogManager.topics;
// structural/config mutations publish a new copy-on-write *Topic under LogManager.mu.
type Topic struct {
	Name          string
	NumPartitions int32
	CreatedAt     time.Time
	Partitions    []*PartitionLog
	Configs       map[string]string
	rrCounter     atomic.Uint64
}

func (t *Topic) choosePartition(key []byte) int32 {
	if t.NumPartitions <= 1 {
		return 0
	}
	if len(key) > 0 {
		h := murmur2(key) & 0x7fffffff
		return int32(h % uint32(t.NumPartitions))
	}
	return int32(t.rrCounter.Add(1)-1) % t.NumPartitions
}

type persistedTopicMeta struct {
	Name          string            `json:"name"`
	NumPartitions int32             `json:"num_partitions"`
	CreatedAt     time.Time         `json:"created_at"`
	Configs       map[string]string `json:"configs,omitempty"`
	LowWatermarks map[int32]int64   `json:"low_watermarks,omitempty"`
}

type persistedMetadata struct {
	Topics         map[string]persistedTopicMeta `json:"topics"`
	BrokerConfigs  map[string]string             `json:"broker_configs,omitempty"`
	NextProducerID int64                         `json:"next_producer_id"`
}

// LogManager coordinates all topics, partitions, retention, fsync, and atomic metadata persistence.
type LogManager struct {
	mu               sync.RWMutex
	dataDir          string
	topicsDir        string
	metaPath         string
	defaultParts     int32
	autoCreateTopics bool
	retentionBytes   int64
	retentionMs      int64
	segmentMaxBytes  int64
	fsync            string
	topics           map[string]*Topic
	brokerConfigs    map[string]string
	logger           *core.ServiceLogger
	nextProducerID   atomic.Int64
	totalStorage     atomic.Int64
	totalMessages    atomic.Int64
}

func newLogManager(dataDir string, defaultParts int, autoCreate bool, retentionMB int, retentionMs int64, fsync string) (*LogManager, error) {
	if defaultParts < 1 {
		defaultParts = 3
	}
	if retentionMB < 1 {
		retentionMB = 256
	}
	if retentionMs < 0 {
		retentionMs = 0
	}
	retentionBytes := int64(retentionMB) * 1024 * 1024
	segMax := defaultSegMaxByte
	if quarter := retentionBytes / 4; quarter < segMax {
		segMax = quarter
	}
	if segMax < 256*1024 {
		segMax = 256 * 1024
	}

	topicsDir := filepath.Join(dataDir, "topics")
	if err := os.MkdirAll(topicsDir, 0o755); err != nil {
		return nil, err
	}

	lm := &LogManager{
		dataDir:          dataDir,
		topicsDir:        topicsDir,
		metaPath:         filepath.Join(dataDir, "metadata.json"),
		defaultParts:     int32(defaultParts),
		autoCreateTopics: autoCreate,
		retentionBytes:   retentionBytes,
		retentionMs:      retentionMs,
		segmentMaxBytes:  segMax,
		fsync:            fsync,
		topics:           make(map[string]*Topic),
		brokerConfigs:    make(map[string]string),
	}
	lm.nextProducerID.Store(1000)

	if err := lm.loadMetadata(); err != nil {
		return nil, err
	}
	return lm, nil
}

func (lm *LogManager) loadMetadata() error {
	raw, err := os.ReadFile(lm.metaPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	var pm persistedMetadata
	if err := json.Unmarshal(raw, &pm); err != nil {
		return fmt.Errorf("parse kafka metadata.json: %w", err)
	}
	if pm.NextProducerID >= 1000 {
		lm.nextProducerID.Store(pm.NextProducerID)
	}
	if len(pm.BrokerConfigs) > 0 {
		lm.brokerConfigs = cloneStringMap(pm.BrokerConfigs)
	}
	for name, tm := range pm.Topics {
		if !isValidTopicName(name) || tm.NumPartitions < 1 {
			continue
		}
		cfg := cloneStringMap(tm.Configs)
		segMax := topicSegmentMaxBytes(lm.segmentMaxBytes, cfg)
		t := &Topic{
			Name:          name,
			NumPartitions: tm.NumPartitions,
			CreatedAt:     tm.CreatedAt,
			Partitions:    make([]*PartitionLog, tm.NumPartitions),
			Configs:       cfg,
		}
		for p := int32(0); p < tm.NumPartitions; p++ {
			pDir := filepath.Join(lm.topicsDir, name, strconv.Itoa(int(p)))
			pl, err := openPartitionLog(pDir, name, p, segMax, lm.fsync)
			if err != nil {
				return err
			}
			if lwm, ok := tm.LowWatermarks[p]; ok && lwm > 0 {
				pl.setRecoveredLowWatermark(lwm)
			}
			t.Partitions[p] = pl
			base, next, bytes, _ := pl.Watermarks()
			lm.totalStorage.Add(bytes)
			lm.totalMessages.Add(next - base)
		}
		lm.topics[name] = t
	}
	return nil
}

// saveMetadataLocked writes metadata.json atomically (caller must hold lm.mu).
func (lm *LogManager) saveMetadataLocked() error {
	pm := persistedMetadata{
		Topics:         make(map[string]persistedTopicMeta, len(lm.topics)),
		NextProducerID: lm.nextProducerID.Load(),
	}
	if len(lm.brokerConfigs) > 0 {
		pm.BrokerConfigs = cloneStringMap(lm.brokerConfigs)
	}
	for name, t := range lm.topics {
		var lwms map[int32]int64
		for p, pl := range t.Partitions {
			base, _, _, _ := pl.Watermarks()
			if base > 0 {
				if lwms == nil {
					lwms = make(map[int32]int64)
				}
				lwms[int32(p)] = base
			}
		}
		var cfg map[string]string
		if len(t.Configs) > 0 {
			cfg = cloneStringMap(t.Configs)
		}
		pm.Topics[name] = persistedTopicMeta{
			Name:          t.Name,
			NumPartitions: t.NumPartitions,
			CreatedAt:     t.CreatedAt,
			Configs:       cfg,
			LowWatermarks: lwms,
		}
	}
	return atomicWriteJSON(lm.metaPath, pm)
}

func (lm *LogManager) NextProducerID() int64 {
	id := lm.nextProducerID.Add(1)
	lm.mu.Lock()
	_ = lm.saveMetadataLocked()
	lm.mu.Unlock()
	return id
}

func (lm *LogManager) CreateTopic(name string, numPartitions int32) (*Topic, int16, error) {
	return lm.CreateTopicWithConfigs(name, numPartitions, nil)
}

func (lm *LogManager) CreateTopicWithConfigs(name string, numPartitions int32, configs map[string]string) (*Topic, int16, error) {
	return lm.createTopicWithConfigs(name, numPartitions, configs, false)
}

func (lm *LogManager) createTopicWithConfigs(name string, numPartitions int32, configs map[string]string, autoCreated bool) (*Topic, int16, error) {
	if !isValidTopicName(name) {
		return nil, ErrInvalidTopicException, fmt.Errorf("invalid topic name %q", name)
	}
	if numPartitions <= 0 {
		numPartitions = lm.defaultParts
	}
	if numPartitions > 256 {
		return nil, ErrInvalidPartitions, fmt.Errorf("too many partitions: %d", numPartitions)
	}
	cleanCfg := cloneStringMap(configs)
	if err := validateTopicConfigs(cleanCfg); err != nil {
		return nil, ErrInvalidConfig, err
	}

	lm.mu.Lock()
	if existing, ok := lm.topics[name]; ok {
		lm.mu.Unlock()
		return existing, ErrTopicAlreadyExists, fmt.Errorf("topic %q already exists", name)
	}

	segMax := topicSegmentMaxBytes(lm.segmentMaxBytes, cleanCfg)
	t := &Topic{
		Name:          name,
		NumPartitions: numPartitions,
		CreatedAt:     time.Now().UTC(),
		Partitions:    make([]*PartitionLog, numPartitions),
		Configs:       cleanCfg,
	}
	for p := int32(0); p < numPartitions; p++ {
		pDir := filepath.Join(lm.topicsDir, name, strconv.Itoa(int(p)))
		pl, err := openPartitionLog(pDir, name, p, segMax, lm.fsync)
		if err != nil {
			for j := int32(0); j < p; j++ {
				_ = t.Partitions[j].Close()
			}
			lm.mu.Unlock()
			return nil, ErrUnknownTopicOrPartition, err
		}
		t.Partitions[p] = pl
	}
	lm.topics[name] = t
	if err := lm.saveMetadataLocked(); err != nil {
		lm.mu.Unlock()
		return nil, ErrUnknownTopicOrPartition, err
	}
	lm.mu.Unlock()

	lm.logger.Info("topic.created", fmt.Sprintf("created topic %q (%d partitions)", name, numPartitions), map[string]any{
		"topic":        name,
		"partitions":   int(numPartitions),
		"auto_created": autoCreated,
	})
	return t, ErrNone, nil
}

// CreatePartitions grows the partition count of an existing topic.
func (lm *LogManager) CreatePartitions(name string, newCount int32, validateOnly bool) (int16, error) {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	t, ok := lm.topics[name]
	if !ok {
		return ErrUnknownTopicOrPartition, fmt.Errorf("topic %q does not exist", name)
	}
	if newCount <= t.NumPartitions || newCount > 256 {
		return ErrInvalidPartitions, fmt.Errorf("topic %q already has %d partitions; requested %d", name, t.NumPartitions, newCount)
	}
	if validateOnly {
		return ErrNone, nil
	}

	segMax := topicSegmentMaxBytes(lm.segmentMaxBytes, t.Configs)
	newParts := make([]*PartitionLog, newCount)
	copy(newParts, t.Partitions)
	for p := t.NumPartitions; p < newCount; p++ {
		pDir := filepath.Join(lm.topicsDir, name, strconv.Itoa(int(p)))
		pl, err := openPartitionLog(pDir, name, p, segMax, lm.fsync)
		if err != nil {
			for j := t.NumPartitions; j < p; j++ {
				_ = newParts[j].Close()
				_ = os.RemoveAll(filepath.Join(lm.topicsDir, name, strconv.Itoa(int(j))))
			}
			return ErrInvalidRequest, err
		}
		newParts[p] = pl
	}

	updated := &Topic{
		Name:          t.Name,
		NumPartitions: newCount,
		CreatedAt:     t.CreatedAt,
		Partitions:    newParts,
		Configs:       cloneStringMap(t.Configs),
	}
	updated.rrCounter.Store(t.rrCounter.Load())
	lm.topics[name] = updated
	if err := lm.saveMetadataLocked(); err != nil {
		return ErrInvalidRequest, err
	}
	return ErrNone, nil
}

// DeleteRecords advances a partition's low watermark to offset (or LEO when offset == -1),
// drops fully superseded closed segments, and persists updated metadata.
func (lm *LogManager) DeleteRecords(topicName string, partition int32, offset int64) (int64, int16) {
	t, ok := lm.GetTopic(topicName)
	if !ok || partition < 0 || partition >= t.NumPartitions {
		return -1, ErrUnknownTopicOrPartition
	}
	lwm, freed, droppedMsgs, code := t.Partitions[partition].DeleteRecords(offset)
	if code != ErrNone {
		return -1, code
	}
	if freed > 0 {
		lm.totalStorage.Add(-freed)
	}
	if droppedMsgs > 0 {
		lm.totalMessages.Add(-droppedMsgs)
	}
	if freed > 0 || droppedMsgs > 0 {
		lm.mu.Lock()
		_ = lm.saveMetadataLocked()
		lm.mu.Unlock()
	}
	return lwm, ErrNone
}

func (lm *LogManager) GetOrAutoCreateTopic(name string, allowAuto bool) (*Topic, int16) {
	lm.mu.RLock()
	t, ok := lm.topics[name]
	lm.mu.RUnlock()
	if ok {
		return t, ErrNone
	}
	if !allowAuto || !lm.autoCreateTopics {
		return nil, ErrUnknownTopicOrPartition
	}
	created, code, _ := lm.createTopicWithConfigs(name, lm.defaultParts, nil, true)
	if code == ErrTopicAlreadyExists {
		return created, ErrNone
	}
	return created, code
}

func (lm *LogManager) GetTopic(name string) (*Topic, bool) {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	t, ok := lm.topics[name]
	return t, ok
}

func (lm *LogManager) ListTopics() []*Topic {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	out := make([]*Topic, 0, len(lm.topics))
	for _, t := range lm.topics {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (lm *LogManager) DeleteTopic(name string) int16 {
	lm.mu.Lock()
	t, ok := lm.topics[name]
	if !ok {
		lm.mu.Unlock()
		return ErrUnknownTopicOrPartition
	}
	delete(lm.topics, name)
	_ = lm.saveMetadataLocked()
	lm.mu.Unlock()

	for _, pl := range t.Partitions {
		base, next, bytes, _ := pl.Watermarks()
		lm.totalStorage.Add(-bytes)
		lm.totalMessages.Add(-(next - base))
		_ = pl.Close()
	}
	_ = os.RemoveAll(filepath.Join(lm.topicsDir, name))
	lm.logger.Info("topic.deleted", fmt.Sprintf("deleted topic %q", name), map[string]any{
		"topic": name,
	})
	return ErrNone
}

func (lm *LogManager) Append(topicName string, partition int32, records []Record) (int32, int64, int16, error) {
	t, code := lm.GetOrAutoCreateTopic(topicName, true)
	if code != ErrNone {
		return partition, 0, code, fmt.Errorf("topic %q not found", topicName)
	}
	if partition < 0 {
		var key []byte
		if len(records) > 0 {
			key = records[0].Key
		}
		partition = t.choosePartition(key)
	}
	if partition < 0 || partition >= t.NumPartitions {
		return partition, 0, ErrUnknownTopicOrPartition, fmt.Errorf("invalid partition %d for topic %q", partition, topicName)
	}
	pl := t.Partitions[partition]
	baseOffset, addedBytes, err := pl.Append(records)
	if err != nil {
		if errors.Is(err, errPartitionClosed) {
			return partition, 0, ErrUnknownTopicOrPartition, err
		}
		return partition, 0, ErrCorruptMessage, err
	}
	lm.totalStorage.Add(addedBytes)
	lm.totalMessages.Add(int64(len(records)))

	if perPartLimit := topicRetentionBytes(t); perPartLimit > 0 {
		var segsDeleted int
		var bytesFreed int64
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
		if segsDeleted > 0 {
			lm.logger.Info("retention.evicted", fmt.Sprintf("evicted %d segments (%d bytes) from %s[%d]", segsDeleted, bytesFreed, topicName, partition), map[string]any{
				"topic":            topicName,
				"partition":        int(partition),
				"segments_deleted": segsDeleted,
				"bytes_freed":      bytesFreed,
			})
		}
	}

	if lm.totalStorage.Load() > lm.retentionBytes {
		lm.enforceRetention()
	}
	return partition, baseOffset, ErrNone, nil
}

func (lm *LogManager) SyncAllDirty() {
	lm.mu.RLock()
	topics := make([]*Topic, 0, len(lm.topics))
	for _, t := range lm.topics {
		topics = append(topics, t)
	}
	lm.mu.RUnlock()
	for _, t := range topics {
		for _, pl := range t.Partitions {
			pl.SyncDirty()
		}
	}
}

func (lm *LogManager) Stats() (topicCount int, partitionCount int, msgCount int64, storageBytes int64) {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	topicCount = len(lm.topics)
	for _, t := range lm.topics {
		partitionCount += int(t.NumPartitions)
		for _, pl := range t.Partitions {
			base, next, bytes, _ := pl.Watermarks()
			msgCount += next - base
			storageBytes += bytes
		}
	}
	return
}

func (lm *LogManager) Close() error {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	var firstErr error
	for _, t := range lm.topics {
		for _, pl := range t.Partitions {
			if err := pl.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func isValidTopicName(name string) bool {
	if name == "" || len(name) > 249 || name == "." || name == ".." {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' {
			continue
		}
		return false
	}
	return true
}

func atomicWriteJSON(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// murmur2 implements Kafka's default org.apache.kafka.common.utils.Utils.murmur2 hash.
func murmur2(data []byte) uint32 {
	const (
		seed uint32 = 0x9747b28c
		m    uint32 = 0x5bd1e995
		r    uint32 = 24
	)
	length := len(data)
	h := seed ^ uint32(length)
	length4 := length / 4
	for i := 0; i < length4; i++ {
		i4 := i * 4
		k := uint32(data[i4]) | uint32(data[i4+1])<<8 | uint32(data[i4+2])<<16 | uint32(data[i4+3])<<24
		k *= m
		k ^= k >> r
		k *= m
		h *= m
		h ^= k
	}
	switch length % 4 {
	case 3:
		h ^= uint32(data[(length&^3)+2]) << 16
		fallthrough
	case 2:
		h ^= uint32(data[(length&^3)+1]) << 8
		fallthrough
	case 1:
		h ^= uint32(data[length&^3])
		h *= m
	}
	h ^= h >> 13
	h *= m
	h ^= h >> 15
	return h
}
