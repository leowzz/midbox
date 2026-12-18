package kafka

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"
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
