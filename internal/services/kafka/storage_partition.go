package kafka

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

var errPartitionClosed = errors.New("kafka: partition closed")

// PartitionLog is a thread-safe segmented append-only log for a single topic partition.
type PartitionLog struct {
	mu              sync.RWMutex
	topic           string
	partition       int32
	dir             string
	segments        []*logSegment
	baseOffset      int64
	nextOffset      int64
	totalBytes      int64
	segmentMaxBytes int64
	fsync           string
	notifyCh        chan struct{}
	closed          bool
	writeBuf        []byte
	idxBuf          []byte
}

func openPartitionLog(dir, topic string, partition int32, segmentMaxBytes int64, fsync string) (*PartitionLog, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var baseOffsets []int64
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		stem := strings.TrimSuffix(e.Name(), ".log")
		if off, err := strconv.ParseInt(stem, 10, 64); err == nil {
			baseOffsets = append(baseOffsets, off)
		}
	}
	sort.Slice(baseOffsets, func(i, j int) bool { return baseOffsets[i] < baseOffsets[j] })

	pl := &PartitionLog{
		topic:           topic,
		partition:       partition,
		dir:             dir,
		segmentMaxBytes: segmentMaxBytes,
		fsync:           fsync,
		notifyCh:        make(chan struct{}),
		writeBuf:        make([]byte, 0, 64*1024),
		idxBuf:          make([]byte, 0, 256),
	}

	if len(baseOffsets) == 0 {
		seg, err := openSegment(dir, 0, true)
		if err != nil {
			return nil, err
		}
		pl.segments = []*logSegment{seg}
		pl.baseOffset = 0
		pl.nextOffset = 0
		return pl, nil
	}

	for i, base := range baseOffsets {
		isActive := i == len(baseOffsets)-1
		seg, err := openSegment(dir, base, isActive)
		if err != nil {
			_ = pl.Close()
			return nil, err
		}
		pl.segments = append(pl.segments, seg)
		pl.totalBytes += seg.size
	}
	pl.baseOffset = pl.segments[0].baseOffset
	pl.nextOffset = pl.segments[len(pl.segments)-1].nextOffset
	return pl, nil
}

// Append writes a batch of records atomically to the active segment and wakes Fetch long-pollers.
func (pl *PartitionLog) Append(records []Record) (baseOffset int64, addedBytes int64, err error) {
	if len(records) == 0 {
		pl.mu.RLock()
		off := pl.nextOffset
		pl.mu.RUnlock()
		return off, 0, nil
	}

	pl.mu.Lock()
	defer pl.mu.Unlock()

	if pl.closed || len(pl.segments) == 0 {
		return 0, 0, errPartitionClosed
	}

	active := pl.segments[len(pl.segments)-1]
	if active.size >= pl.segmentMaxBytes {
		if err := active.seal(); err != nil {
			return 0, 0, err
		}
		nextSeg, err := openSegment(pl.dir, pl.nextOffset, true)
		if err != nil {
			return 0, 0, err
		}
		pl.segments = append(pl.segments, nextSeg)
		active = nextSeg
	}

	baseOffset = pl.nextOffset
	nowMs := time.Now().UnixMilli()
	pl.writeBuf = pl.writeBuf[:0]
	pl.idxBuf = pl.idxBuf[:0]

	origIndexLen := len(active.index)
	origLastIdxPos := active.lastIdxPos
	origLogSize := active.size
	var origIdxFileSize int64
	if active.indexFile != nil {
		if fi, serr := active.indexFile.Stat(); serr == nil {
			origIdxFileSize = fi.Size()
		}
	}

	rollbackAppend := func() {
		pl.nextOffset = baseOffset
		active.index = active.index[:origIndexLen]
		active.lastIdxPos = origLastIdxPos
		if active.logFile != nil {
			_ = active.logFile.Truncate(origLogSize)
			_, _ = active.logFile.Seek(origLogSize, io.SeekStart)
		}
		if active.indexFile != nil {
			_ = active.indexFile.Truncate(origIdxFileSize)
			_, _ = active.indexFile.Seek(origIdxFileSize, io.SeekStart)
		}
	}

	curPos := active.size
	for i := range records {
		rec := &records[i]
		rec.Offset = pl.nextOffset
		if rec.Timestamp <= 0 {
			rec.Timestamp = nowMs
		}
		if rec.Timestamp > active.maxTimestamp {
			active.maxTimestamp = rec.Timestamp
		}

		recStart := len(pl.writeBuf)
		// Reserve header space.
		pl.writeBuf = append(pl.writeBuf, make([]byte, logRecordHdrSize)...)
		pl.writeBuf[recStart] = logRecordMagic
		binary.BigEndian.PutUint64(pl.writeBuf[recStart+5:recStart+13], uint64(rec.Offset))
		binary.BigEndian.PutUint64(pl.writeBuf[recStart+13:recStart+21], uint64(rec.Timestamp))
		if rec.Key == nil {
			binary.BigEndian.PutUint32(pl.writeBuf[recStart+21:recStart+25], 0xFFFFFFFF)
		} else {
			binary.BigEndian.PutUint32(pl.writeBuf[recStart+21:recStart+25], uint32(len(rec.Key)))
		}
		if rec.Value == nil {
			binary.BigEndian.PutUint32(pl.writeBuf[recStart+25:recStart+29], 0xFFFFFFFF)
		} else {
			binary.BigEndian.PutUint32(pl.writeBuf[recStart+25:recStart+29], uint32(len(rec.Value)))
		}
		binary.BigEndian.PutUint16(pl.writeBuf[recStart+29:recStart+31], uint16(len(rec.Headers)))

		if len(rec.Key) > 0 {
			pl.writeBuf = append(pl.writeBuf, rec.Key...)
		}
		if len(rec.Value) > 0 {
			pl.writeBuf = append(pl.writeBuf, rec.Value...)
		}
		for _, h := range rec.Headers {
			pl.writeBuf = binary.BigEndian.AppendUint16(pl.writeBuf, uint16(len(h.Key)))
			pl.writeBuf = append(pl.writeBuf, h.Key...)
			if h.Value == nil {
				pl.writeBuf = binary.BigEndian.AppendUint32(pl.writeBuf, 0xFFFFFFFF)
			} else {
				pl.writeBuf = binary.BigEndian.AppendUint32(pl.writeBuf, uint32(len(h.Value)))
				pl.writeBuf = append(pl.writeBuf, h.Value...)
			}
		}

		crc := crc32.Checksum(pl.writeBuf[recStart+5:], crc32cTable)
		binary.BigEndian.PutUint32(pl.writeBuf[recStart+1:recStart+5], crc)

		if len(active.index) == 0 || curPos-active.lastIdxPos >= indexIntervalByte {
			active.index = append(active.index, indexEntry{offset: rec.Offset, pos: curPos})
			active.lastIdxPos = curPos
			pl.idxBuf = binary.BigEndian.AppendUint64(pl.idxBuf, uint64(rec.Offset))
			pl.idxBuf = binary.BigEndian.AppendUint64(pl.idxBuf, uint64(curPos))
		}

		recLen := int64(len(pl.writeBuf) - recStart)
		curPos += recLen
		pl.nextOffset++
	}

	if _, err := active.logFile.Write(pl.writeBuf); err != nil {
		rollbackAppend()
		return 0, 0, err
	}
	if len(pl.idxBuf) > 0 && active.indexFile != nil {
		if _, err := active.indexFile.Write(pl.idxBuf); err != nil {
			rollbackAppend()
			return 0, 0, err
		}
	}

	addedBytes = int64(len(pl.writeBuf))
	active.size += addedBytes
	active.nextOffset = pl.nextOffset
	active.dirty = true
	pl.totalBytes += addedBytes

	if pl.fsync == "always" {
		if err := active.sync(); err != nil {
			return 0, 0, err
		}
	}

	// Wake any long-polling Fetch waiters.
	close(pl.notifyCh)
	pl.notifyCh = make(chan struct{})

	return baseOffset, addedBytes, nil
}

// parseRecordFromSlice decodes one record from an in-memory buffer slice.
// Returns (record, bytesConsumed, needMoreBytes, err).
func parseRecordFromSlice(buf []byte) (Record, int, bool, error) {
	if len(buf) < logRecordHdrSize {
		return Record{}, 0, true, nil
	}
	if buf[0] != logRecordMagic {
		return Record{}, 0, false, errors.New("corrupt record magic")
	}
	storedCRC := binary.BigEndian.Uint32(buf[1:5])
	offset := int64(binary.BigEndian.Uint64(buf[5:13]))
	ts := int64(binary.BigEndian.Uint64(buf[13:21]))
	keyLen := int32(binary.BigEndian.Uint32(buf[21:25]))
	valLen := int32(binary.BigEndian.Uint32(buf[25:29]))
	hdrCount := int(binary.BigEndian.Uint16(buf[29:31]))

	if keyLen < -1 || valLen < -1 || keyLen > 64*1024*1024 || valLen > 64*1024*1024 {
		return Record{}, 0, false, errors.New("corrupt record lengths")
	}

	p := logRecordHdrSize
	var key []byte
	if keyLen >= 0 {
		if p+int(keyLen) > len(buf) {
			return Record{}, 0, true, nil
		}
		key = make([]byte, keyLen)
		copy(key, buf[p:p+int(keyLen)])
		p += int(keyLen)
	}
	var val []byte
	if valLen >= 0 {
		if p+int(valLen) > len(buf) {
			return Record{}, 0, true, nil
		}
		val = make([]byte, valLen)
		copy(val, buf[p:p+int(valLen)])
		p += int(valLen)
	}
	var headers []Header
	if hdrCount > 0 {
		if hdrCount > 4096 {
			return Record{}, 0, false, errors.New("corrupt record header count")
		}
		headers = make([]Header, 0, min(hdrCount, len(buf)-p))
		for i := 0; i < hdrCount; i++ {
			if p+2 > len(buf) {
				return Record{}, 0, true, nil
			}
			hkLen := int(binary.BigEndian.Uint16(buf[p : p+2]))
			p += 2
			if p+hkLen+4 > len(buf) {
				return Record{}, 0, true, nil
			}
			hk := string(buf[p : p+hkLen])
			p += hkLen
			hvLen := int32(binary.BigEndian.Uint32(buf[p : p+4]))
			p += 4
			if hvLen < -1 || hvLen > 64*1024*1024 {
				return Record{}, 0, false, errors.New("corrupt header value length")
			}
			var hv []byte
			if hvLen >= 0 {
				if p+int(hvLen) > len(buf) {
					return Record{}, 0, true, nil
				}
				hv = make([]byte, hvLen)
				copy(hv, buf[p:p+int(hvLen)])
				p += int(hvLen)
			}
			headers = append(headers, Header{Key: hk, Value: hv})
		}
	}

	actualCRC := crc32.Checksum(buf[5:p], crc32cTable)
	if actualCRC != storedCRC {
		return Record{}, 0, false, errors.New("corrupt record crc32c")
	}

	return Record{
		Offset:    offset,
		Timestamp: ts,
		Key:       key,
		Value:     val,
		Headers:   headers,
	}, p, false, nil
}

// Read returns records starting at `startOffset` up to `maxBytes` and `maxRecords`.
func (pl *PartitionLog) Read(startOffset int64, maxBytes int, maxRecords int) ([]Record, int64, int64, int16) {
	pl.mu.RLock()
	defer pl.mu.RUnlock()

	if pl.closed || len(pl.segments) == 0 {
		return nil, pl.baseOffset, pl.nextOffset, ErrUnknownTopicOrPartition
	}
	if startOffset < pl.baseOffset || startOffset > pl.nextOffset {
		return nil, pl.baseOffset, pl.nextOffset, ErrOffsetOutOfRange
	}
	if startOffset == pl.nextOffset {
		return nil, pl.baseOffset, pl.nextOffset, ErrNone
	}
	if maxBytes <= 0 {
		maxBytes = 1024 * 1024
	}
	if maxRecords <= 0 {
		maxRecords = 10000
	}

	// Binary search the segment containing startOffset.
	segIdx := sort.Search(len(pl.segments), func(i int) bool {
		return pl.segments[i].baseOffset > startOffset
	}) - 1
	if segIdx < 0 {
		segIdx = 0
	}

	chunkSize := 64 * 1024
	if maxBytes+8192 < chunkSize {
		chunkSize = maxBytes + 8192
	}
	if chunkSize < 8192 {
		chunkSize = 8192
	}
	chunk := make([]byte, chunkSize)

	var out []Record
	totalReadBytes := 0
	for si := segIdx; si < len(pl.segments); si++ {
		seg := pl.segments[si]
		if seg.size == 0 {
			continue
		}
		pos := int64(0)
		if si == segIdx {
			pos = seg.lookupPos(startOffset)
		}
		for pos < seg.size {
			toRead := seg.size - pos
			if toRead > int64(len(chunk)) {
				toRead = int64(len(chunk))
			}
			n, err := seg.logFile.ReadAt(chunk[:toRead], pos)
			if n == 0 && err != nil {
				break
			}
			buf := chunk[:n]
			consumed := 0
			for consumed < len(buf) {
				rec, sz, needMore, parseErr := parseRecordFromSlice(buf[consumed:])
				if parseErr != nil {
					return out, pl.baseOffset, pl.nextOffset, ErrNone
				}
				if needMore {
					if consumed == 0 {
						// Single record larger than chunk buffer: fall back to direct readRecordAt.
						recDirect, directSz, dErr := seg.readRecordAt(pos)
						if dErr != nil {
							return out, pl.baseOffset, pl.nextOffset, ErrNone
						}
						pos += directSz
						if recDirect.Offset >= startOffset {
							approxBytes := len(recDirect.Key) + len(recDirect.Value) + 32
							if len(out) > 0 && (totalReadBytes+approxBytes > maxBytes || len(out) >= maxRecords) {
								return out, pl.baseOffset, pl.nextOffset, ErrNone
							}
							out = append(out, recDirect)
							totalReadBytes += approxBytes
							if len(out) >= maxRecords {
								return out, pl.baseOffset, pl.nextOffset, ErrNone
							}
						}
						consumed = -1 // signal pos already advanced
					}
					break
				}
				consumed += sz
				if rec.Offset < startOffset {
					continue
				}
				approxBytes := len(rec.Key) + len(rec.Value) + 32
				if len(out) > 0 && (totalReadBytes+approxBytes > maxBytes || len(out) >= maxRecords) {
					return out, pl.baseOffset, pl.nextOffset, ErrNone
				}
				out = append(out, rec)
				totalReadBytes += approxBytes
				if len(out) >= maxRecords {
					return out, pl.baseOffset, pl.nextOffset, ErrNone
				}
			}
			if consumed > 0 {
				pos += int64(consumed)
			} else if consumed == 0 {
				break
			}
		}
	}
	return out, pl.baseOffset, pl.nextOffset, ErrNone
}

// FindOffsetByTimestamp returns the first record with timestamp >= targetTs (or -1 if none).
func (pl *PartitionLog) FindOffsetByTimestamp(targetTs int64) (offset int64, ts int64) {
	pl.mu.RLock()
	defer pl.mu.RUnlock()

	for _, seg := range pl.segments {
		pos := int64(0)
		for pos < seg.size {
			rec, recSize, err := seg.readRecordAt(pos)
			if err != nil {
				break
			}
			pos += recSize
			if rec.Offset < pl.baseOffset {
				continue
			}
			if rec.Timestamp >= targetTs {
				return rec.Offset, rec.Timestamp
			}
		}
	}
	return -1, -1
}

// Watermarks returns (baseOffset, nextOffset, storageBytes, notifyCh).
func (pl *PartitionLog) Watermarks() (int64, int64, int64, <-chan struct{}) {
	pl.mu.RLock()
	defer pl.mu.RUnlock()
	return pl.baseOffset, pl.nextOffset, pl.totalBytes, pl.notifyCh
}

func (pl *PartitionLog) SyncDirty() {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	if len(pl.segments) > 0 {
		_ = pl.segments[len(pl.segments)-1].sync()
	}
}

// oldestClosedSegment returns the oldest non-active segment's creation time and size, or false if none.
func (pl *PartitionLog) oldestClosedSegment() (time.Time, int64, bool) {
	pl.mu.RLock()
	defer pl.mu.RUnlock()
	if len(pl.segments) <= 1 {
		return time.Time{}, 0, false
	}
	return pl.segments[0].createdAt, pl.segments[0].size, true
}

// dropOldestClosedSegment removes the oldest closed segment to satisfy retention.
func (pl *PartitionLog) dropOldestClosedSegment() (int64, int64) {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	if pl.closed || len(pl.segments) <= 1 {
		return 0, 0
	}
	oldBase := pl.baseOffset
	oldest := pl.segments[0]
	pl.segments = pl.segments[1:]
	if pl.segments[0].baseOffset > pl.baseOffset {
		pl.baseOffset = pl.segments[0].baseOffset
	}
	freed := oldest.size
	pl.totalBytes -= freed
	if pl.totalBytes < 0 {
		pl.totalBytes = 0
	}
	droppedMsgs := pl.baseOffset - oldBase
	if droppedMsgs < 0 {
		droppedMsgs = 0
	}
	_ = oldest.close()
	_ = os.Remove(oldest.logPath)
	_ = os.Remove(oldest.indexPath)
	return freed, droppedMsgs
}

// dropExpiredSegments drops sealed segments whose maxTimestamp is strictly older than cutoffMs,
// keeping the active head segment intact.
func (pl *PartitionLog) dropExpiredSegments(cutoffMs int64) (freedBytes int64, droppedMsgs int64, deletedSegs int) {
	pl.mu.RLock()
	if pl.closed || len(pl.segments) <= 1 {
		pl.mu.RUnlock()
		return 0, 0, 0
	}
	pl.mu.RUnlock()

	pl.mu.Lock()
	defer pl.mu.Unlock()
	if pl.closed || len(pl.segments) <= 1 {
		return 0, 0, 0
	}
	oldBase := pl.baseOffset
	for len(pl.segments) > 1 {
		seg := pl.segments[0]
		segTs := seg.maxTimestamp
		if segTs <= 0 {
			segTs = seg.createdAt.UnixMilli()
		}
		if segTs >= cutoffMs {
			break
		}
		pl.segments = pl.segments[1:]
		freed := seg.size
		freedBytes += freed
		deletedSegs++
		pl.totalBytes -= freed
		if pl.totalBytes < 0 {
			pl.totalBytes = 0
		}
		_ = seg.close()
		_ = os.Remove(seg.logPath)
		_ = os.Remove(seg.indexPath)
	}
	if freedBytes > 0 {
		if pl.segments[0].baseOffset > pl.baseOffset {
			pl.baseOffset = pl.segments[0].baseOffset
		}
		droppedMsgs = pl.baseOffset - oldBase
		if droppedMsgs < 0 {
			droppedMsgs = 0
		}
	}
	return freedBytes, droppedMsgs, deletedSegs
}

// DeleteRecords advances the partition's low watermark to targetOffset (or LEO if targetOffset == -1)
// and drops any sealed segments completely below targetOffset.
func (pl *PartitionLog) DeleteRecords(targetOffset int64) (lowWatermark int64, freedBytes int64, droppedMsgs int64, errCode int16) {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	if pl.closed || len(pl.segments) == 0 {
		return -1, 0, 0, ErrUnknownTopicOrPartition
	}
	if targetOffset == -1 {
		targetOffset = pl.nextOffset
	}
	if targetOffset < -1 || targetOffset > pl.nextOffset {
		return -1, 0, 0, ErrOffsetOutOfRange
	}
	if targetOffset <= pl.baseOffset {
		return pl.baseOffset, 0, 0, ErrNone
	}

	oldBase := pl.baseOffset
	for len(pl.segments) > 1 && pl.segments[0].nextOffset <= targetOffset {
		oldest := pl.segments[0]
		pl.segments = pl.segments[1:]
		freed := oldest.size
		freedBytes += freed
		pl.totalBytes -= freed
		_ = oldest.close()
		_ = os.Remove(oldest.logPath)
		_ = os.Remove(oldest.indexPath)
	}
	if pl.totalBytes < 0 {
		pl.totalBytes = 0
	}
	pl.baseOffset = targetOffset
	droppedMsgs = pl.baseOffset - oldBase
	if droppedMsgs < 0 {
		droppedMsgs = 0
	}
	return pl.baseOffset, freedBytes, droppedMsgs, ErrNone
}

func (pl *PartitionLog) setSegmentMaxBytes(n int64) {
	if n < 64 {
		return
	}
	pl.mu.Lock()
	pl.segmentMaxBytes = n
	pl.mu.Unlock()
}

func (pl *PartitionLog) setRecoveredLowWatermark(lwm int64) {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	if lwm > pl.baseOffset {
		if lwm > pl.nextOffset {
			lwm = pl.nextOffset
		}
		pl.baseOffset = lwm
	}
}

func (pl *PartitionLog) Close() error {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	if pl.closed {
		return nil
	}
	pl.closed = true
	// Wake any long-polling Fetch waiters immediately when a topic/partition is deleted or stopped.
	close(pl.notifyCh)
	var firstErr error
	for _, seg := range pl.segments {
		_ = seg.sync()
		if err := seg.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	pl.segments = nil
	return firstErr
}
