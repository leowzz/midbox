package kafka

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

const (
	logRecordMagic    byte  = 0x4B // 'K'
	logRecordHdrSize  int   = 31   // magic(1)+crc(4)+offset(8)+ts(8)+keyLen(4)+valLen(4)+hdrCount(2)
	indexEntrySize    int   = 16   // offset(8)+pos(8)
	indexIntervalByte int64 = 4096 // write sparse index entry every 4KB
	defaultSegMaxByte int64 = 16 * 1024 * 1024
)

type indexEntry struct {
	offset int64
	pos    int64
}

type logSegment struct {
	baseOffset   int64
	nextOffset   int64
	logPath      string
	indexPath    string
	logFile      *os.File
	indexFile    *os.File
	size         int64
	lastIdxPos   int64
	createdAt    time.Time
	maxTimestamp int64
	index        []indexEntry
	readOnly     bool
	dirty        bool
}

func segmentBaseName(baseOffset int64) string {
	return fmt.Sprintf("%020d", baseOffset)
}

func openSegment(dir string, baseOffset int64, active bool) (*logSegment, error) {
	base := segmentBaseName(baseOffset)
	logPath := filepath.Join(dir, base+".log")
	indexPath := filepath.Join(dir, base+".index")

	flags := os.O_RDWR | os.O_CREATE
	if !active {
		flags = os.O_RDONLY
	}
	lf, err := os.OpenFile(logPath, flags, 0o644)
	if err != nil {
		return nil, err
	}

	var idxf *os.File
	if active {
		idxf, err = os.OpenFile(indexPath, os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			_ = lf.Close()
			return nil, err
		}
	}

	fi, err := lf.Stat()
	if err != nil {
		_ = lf.Close()
		if idxf != nil {
			_ = idxf.Close()
		}
		return nil, err
	}

	seg := &logSegment{
		baseOffset: baseOffset,
		nextOffset: baseOffset,
		logPath:    logPath,
		indexPath:  indexPath,
		logFile:    lf,
		indexFile:  idxf,
		size:       fi.Size(),
		createdAt:  fi.ModTime(),
		readOnly:   !active,
	}

	if err := seg.recover(active); err != nil {
		_ = seg.close()
		return nil, err
	}
	return seg, nil
}

// recover loads sparse index entries and scans any trailing records to determine exact nextOffset
// and truncate any partial/corrupt tail on crash recovery.
func (seg *logSegment) recover(active bool) error {
	// Load existing sparse index if present.
	if rawIdx, err := os.ReadFile(seg.indexPath); err == nil && len(rawIdx) >= indexEntrySize {
		n := len(rawIdx) / indexEntrySize
		seg.index = make([]indexEntry, 0, n)
		for i := 0; i < n; i++ {
			off := int64(binary.BigEndian.Uint64(rawIdx[i*16 : i*16+8]))
			pos := int64(binary.BigEndian.Uint64(rawIdx[i*16+8 : i*16+16]))
			if pos < 0 || pos > seg.size || off < seg.baseOffset {
				break
			}
			seg.index = append(seg.index, indexEntry{offset: off, pos: pos})
		}
	}

	// Determine scan start position from the last valid index entry.
	var scanPos int64
	if len(seg.index) > 0 {
		last := seg.index[len(seg.index)-1]
		scanPos = last.pos
		seg.lastIdxPos = last.pos
		seg.nextOffset = last.offset
	}

	validPos := scanPos
	for validPos < seg.size {
		rec, recSize, err := seg.readRecordAt(validPos)
		if err != nil {
			// Truncate torn/corrupt tail if active segment.
			if active {
				if err := seg.logFile.Truncate(validPos); err != nil {
					return err
				}
				seg.size = validPos
			}
			break
		}
		if len(seg.index) == 0 || validPos-seg.lastIdxPos >= indexIntervalByte {
			// Avoid duplicate index entry at the exact scanPos.
			if len(seg.index) == 0 || seg.index[len(seg.index)-1].pos < validPos {
				seg.index = append(seg.index, indexEntry{offset: rec.Offset, pos: validPos})
				seg.lastIdxPos = validPos
				if active && seg.indexFile != nil {
					var entryBuf [16]byte
					binary.BigEndian.PutUint64(entryBuf[0:8], uint64(rec.Offset))
					binary.BigEndian.PutUint64(entryBuf[8:16], uint64(validPos))
					_, _ = seg.indexFile.WriteAt(entryBuf[:], int64(len(seg.index)-1)*16)
				}
			}
		}
		validPos += recSize
		seg.nextOffset = rec.Offset + 1
		if rec.Timestamp > seg.maxTimestamp {
			seg.maxTimestamp = rec.Timestamp
		}
	}

	if !active && seg.maxTimestamp == 0 && seg.size > 0 {
		seg.maxTimestamp = seg.createdAt.UnixMilli()
	}

	if active {
		if _, err := seg.logFile.Seek(seg.size, io.SeekStart); err != nil {
			return err
		}
		if seg.indexFile != nil {
			expectedIdxSize := int64(len(seg.index) * indexEntrySize)
			_ = seg.indexFile.Truncate(expectedIdxSize)
			_, _ = seg.indexFile.Seek(expectedIdxSize, io.SeekStart)
		}
	}
	return nil
}

func (seg *logSegment) readRecordAt(pos int64) (Record, int64, error) {
	var hdr [logRecordHdrSize]byte
	if _, err := seg.logFile.ReadAt(hdr[:], pos); err != nil {
		return Record{}, 0, err
	}
	if hdr[0] != logRecordMagic {
		return Record{}, 0, errors.New("corrupt record magic")
	}
	storedCRC := binary.BigEndian.Uint32(hdr[1:5])
	offset := int64(binary.BigEndian.Uint64(hdr[5:13]))
	ts := int64(binary.BigEndian.Uint64(hdr[13:21]))
	keyLen := int32(binary.BigEndian.Uint32(hdr[21:25]))
	valLen := int32(binary.BigEndian.Uint32(hdr[25:29]))
	hdrCount := int(binary.BigEndian.Uint16(hdr[29:31]))

	if keyLen < -1 || valLen < -1 || keyLen > 64*1024*1024 || valLen > 64*1024*1024 {
		return Record{}, 0, errors.New("corrupt record lengths")
	}

	// Fast path: no headers (most common).
	var bodyPos = pos + int64(logRecordHdrSize)
	var key []byte
	var val []byte
	var headers []Header

	crc := crc32.Update(0, crc32cTable, hdr[5:])
	if keyLen >= 0 {
		key = make([]byte, keyLen)
		if keyLen > 0 {
			if _, err := seg.logFile.ReadAt(key, bodyPos); err != nil {
				return Record{}, 0, err
			}
			crc = crc32.Update(crc, crc32cTable, key)
			bodyPos += int64(keyLen)
		}
	}
	if valLen >= 0 {
		val = make([]byte, valLen)
		if valLen > 0 {
			if _, err := seg.logFile.ReadAt(val, bodyPos); err != nil {
				return Record{}, 0, err
			}
			crc = crc32.Update(crc, crc32cTable, val)
			bodyPos += int64(valLen)
		}
	}

	if hdrCount > 0 {
		if hdrCount > 4096 {
			return Record{}, 0, errors.New("corrupt record header count")
		}
		headers = make([]Header, 0, hdrCount)
		var hkLenBuf [2]byte
		var hvLenBuf [4]byte
		for i := 0; i < hdrCount; i++ {
			if _, err := seg.logFile.ReadAt(hkLenBuf[:], bodyPos); err != nil {
				return Record{}, 0, err
			}
			crc = crc32.Update(crc, crc32cTable, hkLenBuf[:])
			bodyPos += 2
			hkLen := int(binary.BigEndian.Uint16(hkLenBuf[:]))
			if bodyPos+int64(hkLen) > seg.size {
				return Record{}, 0, errors.New("corrupt header key length")
			}
			hkBytes := make([]byte, hkLen)
			if hkLen > 0 {
				if _, err := seg.logFile.ReadAt(hkBytes, bodyPos); err != nil {
					return Record{}, 0, err
				}
				crc = crc32.Update(crc, crc32cTable, hkBytes)
				bodyPos += int64(hkLen)
			}
			if _, err := seg.logFile.ReadAt(hvLenBuf[:], bodyPos); err != nil {
				return Record{}, 0, err
			}
			crc = crc32.Update(crc, crc32cTable, hvLenBuf[:])
			bodyPos += 4
			hvLen := int32(binary.BigEndian.Uint32(hvLenBuf[:]))
			if hvLen < -1 || hvLen > 64*1024*1024 || (hvLen > 0 && bodyPos+int64(hvLen) > seg.size) {
				return Record{}, 0, errors.New("corrupt header value length")
			}
			var hvBytes []byte
			if hvLen >= 0 {
				hvBytes = make([]byte, hvLen)
				if hvLen > 0 {
					if _, err := seg.logFile.ReadAt(hvBytes, bodyPos); err != nil {
						return Record{}, 0, err
					}
					crc = crc32.Update(crc, crc32cTable, hvBytes)
					bodyPos += int64(hvLen)
				}
			}
			headers = append(headers, Header{Key: string(hkBytes), Value: hvBytes})
		}
	}

	if crc != storedCRC {
		return Record{}, 0, errors.New("corrupt record crc32c")
	}

	return Record{
		Offset:    offset,
		Timestamp: ts,
		Key:       key,
		Value:     val,
		Headers:   headers,
	}, bodyPos - pos, nil
}

// lookupPos performs O(log N) binary search over the sparse index to find the largest file pos <= targetOffset.
func (seg *logSegment) lookupPos(targetOffset int64) int64 {
	if len(seg.index) == 0 {
		return 0
	}
	idx := sort.Search(len(seg.index), func(i int) bool {
		return seg.index[i].offset > targetOffset
	})
	if idx == 0 {
		return 0
	}
	return seg.index[idx-1].pos
}

func (seg *logSegment) sync() error {
	if !seg.dirty {
		return nil
	}
	if seg.logFile != nil {
		if err := seg.logFile.Sync(); err != nil {
			return err
		}
	}
	if seg.indexFile != nil {
		if err := seg.indexFile.Sync(); err != nil {
			return err
		}
	}
	seg.dirty = false
	return nil
}

func (seg *logSegment) seal() error {
	if seg.readOnly {
		return nil
	}
	_ = seg.sync()
	if seg.indexFile != nil {
		_ = seg.indexFile.Close()
		seg.indexFile = nil
	}
	if seg.logFile != nil {
		_ = seg.logFile.Close()
	}
	rf, err := os.OpenFile(seg.logPath, os.O_RDONLY, 0o644)
	if err != nil {
		return err
	}
	seg.logFile = rf
	seg.readOnly = true
	return nil
}

func (seg *logSegment) close() error {
	var firstErr error
	if seg.indexFile != nil {
		if err := seg.indexFile.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		seg.indexFile = nil
	}
	if seg.logFile != nil {
		if err := seg.logFile.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		seg.logFile = nil
	}
	return firstErr
}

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
		pl.nextOffset = baseOffset
		return 0, 0, err
	}
	if len(pl.idxBuf) > 0 && active.indexFile != nil {
		if _, err := active.indexFile.Write(pl.idxBuf); err != nil {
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
