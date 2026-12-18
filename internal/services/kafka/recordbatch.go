package kafka

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

var (
	crc32cTable       = crc32.MakeTable(crc32.Castagnoli)
	xerialSnappyMagic = []byte{0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0x00}
)

// Header represents a Kafka record header key/value pair.
type Header struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

// Record is the canonical in-memory representation of a Kafka message.
type Record struct {
	Offset    int64
	Timestamp int64 // epoch milliseconds
	Key       []byte
	Value     []byte
	Headers   []Header
}

// decodeRecords decodes either one or more Kafka RecordBatch v2 frames or legacy MessageSet v0/v1 frames.
func decodeRecords(data []byte) ([]Record, int16, error) {
	return decodeRecordsDepth(data, 0)
}

func decodeRecordsDepth(data []byte, depth int) ([]Record, int16, error) {
	if depth > 4 {
		return nil, ErrCorruptMessage, errors.New("nested compressed message depth exceeded")
	}
	if len(data) == 0 {
		return nil, ErrNone, nil
	}
	var out []Record
	pos := 0
	for pos < len(data) {
		if pos+12 > len(data) {
			return nil, ErrCorruptMessage, errors.New("truncated record batch header")
		}
		batchLen := int(binary.BigEndian.Uint32(data[pos+8 : pos+12]))
		if batchLen <= 0 || pos+12+batchLen > len(data) {
			return nil, ErrCorruptMessage, fmt.Errorf("invalid batch length %d", batchLen)
		}
		frame := data[pos : pos+12+batchLen]
		pos += 12 + batchLen

		// Check magic byte:
		// RecordBatch v2 has partitionLeaderEpoch(4) at offset 12..16, magic at offset 16 (== 2).
		// MessageSet v0/v1 has crc(4) at offset 12..16, magic at offset 16 (== 0 or 1).
		if len(frame) < 17 {
			return nil, ErrCorruptMessage, errors.New("record frame too short")
		}
		magic := frame[16]
		switch magic {
		case 2:
			recs, code, err := decodeRecordBatchV2(frame)
			if err != nil {
				return nil, code, err
			}
			out = append(out, recs...)
		case 0, 1:
			recs, code, err := decodeMessageSetLegacy(frame, magic, depth)
			if err != nil {
				return nil, code, err
			}
			out = append(out, recs...)
		default:
			return nil, ErrCorruptMessage, fmt.Errorf("unsupported record magic %d", magic)
		}
	}
	return out, ErrNone, nil
}

type unsupportedCompressionError struct {
	codec int16
}

func (e unsupportedCompressionError) Error() string {
	return fmt.Sprintf("unsupported compression codec %d", e.codec)
}

// decompressPayload decompresses a Kafka RecordBatch/MessageSet payload for codecs 0..4
// while enforcing maxFrameBytes to prevent decompression bombs.
func decompressPayload(codec int16, payload []byte) ([]byte, int16, error) {
	switch codec {
	case 0: // none
		return payload, ErrNone, nil
	case 1: // gzip
		zr, err := gzip.NewReader(bytes.NewReader(payload))
		if err != nil {
			return nil, ErrCorruptMessage, fmt.Errorf("gzip open: %w", err)
		}
		decompressed, err := io.ReadAll(io.LimitReader(zr, maxFrameBytes+1))
		_ = zr.Close()
		if err != nil {
			return nil, ErrCorruptMessage, fmt.Errorf("gzip read: %w", err)
		}
		if len(decompressed) > maxFrameBytes {
			return nil, ErrRecordListTooLarge, errors.New("decompressed batch exceeds limit")
		}
		return decompressed, ErrNone, nil
	case 2: // snappy (both xerial framing and raw snappy block)
		return decompressSnappy(payload)
	case 3: // lz4
		lr := lz4.NewReader(bytes.NewReader(payload))
		decompressed, err := io.ReadAll(io.LimitReader(lr, maxFrameBytes+1))
		if err != nil {
			return nil, ErrCorruptMessage, fmt.Errorf("lz4 read: %w", err)
		}
		if len(decompressed) > maxFrameBytes {
			return nil, ErrRecordListTooLarge, errors.New("decompressed batch exceeds limit")
		}
		return decompressed, ErrNone, nil
	case 4: // zstd
		zr, err := zstd.NewReader(bytes.NewReader(payload),
			zstd.WithDecoderMaxMemory(maxFrameBytes),
			zstd.WithDecoderConcurrency(1),
		)
		if err != nil {
			return nil, ErrCorruptMessage, fmt.Errorf("zstd open: %w", err)
		}
		decompressed, err := io.ReadAll(io.LimitReader(zr, maxFrameBytes+1))
		zr.Close()
		if err != nil {
			return nil, ErrCorruptMessage, fmt.Errorf("zstd read: %w", err)
		}
		if len(decompressed) > maxFrameBytes {
			return nil, ErrRecordListTooLarge, errors.New("decompressed batch exceeds limit")
		}
		return decompressed, ErrNone, nil
	default:
		return nil, ErrUnsupportedCompression, unsupportedCompressionError{codec: codec}
	}
}

func decompressSnappy(payload []byte) ([]byte, int16, error) {
	// Xerial Snappy framing: 8-byte magic (\x82SNAPPY\x00) + version(4B) + compat(4B) + repeated [int32 chunkLen][snappy block].
	if len(payload) >= len(xerialSnappyMagic) && bytes.Equal(payload[:len(xerialSnappyMagic)], xerialSnappyMagic) {
		if len(payload) < 16 {
			return nil, ErrCorruptMessage, errors.New("truncated xerial snappy header")
		}
		pos := 16
		var out []byte
		var scratch []byte
		for pos < len(payload) {
			if pos+4 > len(payload) {
				return nil, ErrCorruptMessage, errors.New("truncated xerial snappy chunk length")
			}
			chunkLen := int(int32(binary.BigEndian.Uint32(payload[pos : pos+4])))
			pos += 4
			if chunkLen <= 0 || pos+chunkLen > len(payload) {
				return nil, ErrCorruptMessage, fmt.Errorf("invalid xerial snappy chunk length %d", chunkLen)
			}
			chunk := payload[pos : pos+chunkLen]
			pos += chunkLen

			decLen, err := snappy.DecodedLen(chunk)
			if err != nil || decLen < 0 {
				return nil, ErrCorruptMessage, fmt.Errorf("snappy xerial decoded len: %w", err)
			}
			if decLen > maxFrameBytes || len(out) > maxFrameBytes-decLen {
				return nil, ErrRecordListTooLarge, errors.New("decompressed batch exceeds limit")
			}
			if cap(scratch) < decLen {
				scratch = make([]byte, decLen)
			} else {
				scratch = scratch[:decLen]
			}
			decoded, err := snappy.Decode(scratch, chunk)
			if err != nil {
				return nil, ErrCorruptMessage, fmt.Errorf("snappy xerial decode: %w", err)
			}
			out = append(out, decoded...)
		}
		return out, ErrNone, nil
	}

	// Raw Snappy block.
	decLen, err := snappy.DecodedLen(payload)
	if err != nil || decLen < 0 {
		return nil, ErrCorruptMessage, fmt.Errorf("snappy raw decoded len: %w", err)
	}
	if decLen > maxFrameBytes {
		return nil, ErrRecordListTooLarge, errors.New("decompressed batch exceeds limit")
	}
	decoded, err := snappy.Decode(nil, payload)
	if err != nil {
		return nil, ErrCorruptMessage, fmt.Errorf("snappy raw decode: %w", err)
	}
	return decoded, ErrNone, nil
}

func decodeRecordBatchV2(frame []byte) ([]Record, int16, error) {
	// RecordBatch v2 header is 61 bytes:
	// baseOffset(8) + batchLength(4) + partitionLeaderEpoch(4) + magic(1) + crc(4) +
	// attributes(2) + lastOffsetDelta(4) + baseTimestamp(8) + maxTimestamp(8) +
	// producerId(8) + producerEpoch(2) + baseSequence(4) + recordsCount(4) = 61 bytes.
	if len(frame) < 61 {
		return nil, ErrCorruptMessage, errors.New("record batch v2 header truncated")
	}
	expectedCRC := binary.BigEndian.Uint32(frame[17:21])
	actualCRC := crc32.Checksum(frame[21:], crc32cTable)
	if expectedCRC != actualCRC {
		return nil, ErrCorruptMessage, fmt.Errorf("record batch crc32c mismatch: got %x want %x", actualCRC, expectedCRC)
	}

	baseOffset := int64(binary.BigEndian.Uint64(frame[0:8]))
	attributes := int16(binary.BigEndian.Uint16(frame[21:23]))
	baseTimestamp := int64(binary.BigEndian.Uint64(frame[27:35]))
	if baseTimestamp <= 0 {
		baseTimestamp = time.Now().UnixMilli()
	}
	recordsCount := int(int32(binary.BigEndian.Uint32(frame[57:61])))
	if recordsCount < 0 {
		return nil, ErrCorruptMessage, errors.New("negative records count")
	}

	payload := frame[61:]
	compression := attributes & 0x07
	if compression != 0 {
		var code int16
		var err error
		payload, code, err = decompressPayload(compression, payload)
		if err != nil {
			return nil, code, err
		}
	}

	r := newWireReader(payload)
	outCap := recordsCount
	if outCap > r.remaining() {
		outCap = r.remaining()
	}
	out := make([]Record, 0, outCap)
	for i := 0; i < recordsCount; i++ {
		recLen, err := r.readVarint()
		if err != nil {
			return nil, ErrCorruptMessage, err
		}
		if recLen < 0 || int(recLen) > r.remaining() {
			return nil, ErrCorruptMessage, errors.New("invalid record length in batch")
		}
		recBytes, err := r.readRaw(int(recLen))
		if err != nil {
			return nil, ErrCorruptMessage, err
		}
		rr := newWireReader(recBytes)
		if _, err := rr.readInt8(); err != nil { // attributes
			return nil, ErrCorruptMessage, err
		}
		tsDelta, err := rr.readVarint()
		if err != nil {
			return nil, ErrCorruptMessage, err
		}
		offsetDelta, err := rr.readVarint()
		if err != nil {
			return nil, ErrCorruptMessage, err
		}
		keyLen, err := rr.readVarint()
		if err != nil {
			return nil, ErrCorruptMessage, err
		}
		var key []byte
		if keyLen >= 0 {
			kb, err := rr.readRaw(int(keyLen))
			if err != nil {
				return nil, ErrCorruptMessage, err
			}
			key = make([]byte, len(kb))
			copy(key, kb)
		}
		valLen, err := rr.readVarint()
		if err != nil {
			return nil, ErrCorruptMessage, err
		}
		var val []byte
		if valLen >= 0 {
			vb, err := rr.readRaw(int(valLen))
			if err != nil {
				return nil, ErrCorruptMessage, err
			}
			val = make([]byte, len(vb))
			copy(val, vb)
		}
		headerCount, err := rr.readVarint()
		if err != nil {
			return nil, ErrCorruptMessage, err
		}
		if headerCount < 0 || int(headerCount) > rr.remaining() {
			return nil, ErrCorruptMessage, errors.New("invalid record header count")
		}
		var headers []Header
		if headerCount > 0 {
			headers = make([]Header, 0, min(int(headerCount), rr.remaining()))
			for h := int64(0); h < headerCount; h++ {
				hkLen, err := rr.readVarint()
				if err != nil {
					return nil, ErrCorruptMessage, err
				}
				if hkLen < 0 || int(hkLen) > rr.remaining() {
					return nil, ErrCorruptMessage, errors.New("invalid header key length")
				}
				var hk string
				if hkLen > 0 {
					hkb, err := rr.readRaw(int(hkLen))
					if err != nil {
						return nil, ErrCorruptMessage, err
					}
					hk = string(hkb)
				}
				hvLen, err := rr.readVarint()
				if err != nil {
					return nil, ErrCorruptMessage, err
				}
				if hvLen < -1 || int(hvLen) > rr.remaining() {
					return nil, ErrCorruptMessage, errors.New("invalid header value length")
				}
				var hv []byte
				if hvLen >= 0 {
					hvb, err := rr.readRaw(int(hvLen))
					if err != nil {
						return nil, ErrCorruptMessage, err
					}
					hv = make([]byte, len(hvb))
					copy(hv, hvb)
				}
				headers = append(headers, Header{Key: hk, Value: hv})
			}
		}
		ts := baseTimestamp + tsDelta
		if ts <= 0 {
			ts = time.Now().UnixMilli()
		}
		out = append(out, Record{
			Offset:    baseOffset + offsetDelta,
			Timestamp: ts,
			Key:       key,
			Value:     val,
			Headers:   headers,
		})
	}
	return out, ErrNone, nil
}

func decodeMessageSetLegacy(frame []byte, magic byte, depth int) ([]Record, int16, error) {
	// frame: offset(8) + msgSize(4) + crc(4) + magic(1) + attributes(1) + [timestamp(8) if magic==1] + key + value
	if len(frame) < 18 {
		return nil, ErrCorruptMessage, errors.New("legacy message truncated")
	}
	expectedCRC := binary.BigEndian.Uint32(frame[12:16])
	actualCRC := crc32.ChecksumIEEE(frame[16:])
	if expectedCRC != actualCRC {
		return nil, ErrCorruptMessage, fmt.Errorf("legacy message crc32 mismatch")
	}
	r := newWireReader(frame[17:])
	attrs, err := r.readInt8()
	if err != nil {
		return nil, ErrCorruptMessage, err
	}
	ts := time.Now().UnixMilli()
	if magic == 1 {
		t, err := r.readInt64()
		if err != nil {
			return nil, ErrCorruptMessage, err
		}
		if t > 0 {
			ts = t
		}
	}
	key, err := r.readBytes()
	if err != nil {
		return nil, ErrCorruptMessage, err
	}
	val, err := r.readBytes()
	if err != nil {
		return nil, ErrCorruptMessage, err
	}

	compression := int16(attrs & 0x07)
	if compression == 0 {
		return []Record{{Timestamp: ts, Key: key, Value: val}}, ErrNone, nil
	}
	inner, code, err := decompressPayload(compression, val)
	if err != nil {
		return nil, code, err
	}
	return decodeRecordsDepth(inner, depth+1)
}

// encodeRecordBatchV2 encodes records into a valid Kafka RecordBatch v2 byte slice with CRC32C.
func encodeRecordBatchV2(records []Record) []byte {
	if len(records) == 0 {
		return nil
	}
	baseOffset := records[0].Offset
	lastOffsetDelta := int32(records[len(records)-1].Offset - baseOffset)
	baseTimestamp := records[0].Timestamp
	maxTimestamp := baseTimestamp
	for _, rec := range records {
		if rec.Timestamp > maxTimestamp {
			maxTimestamp = rec.Timestamp
		}
	}

	// Encode individual records first.
	recBuf := newWireWriter(len(records) * 64)
	tmp := newWireWriter(128)
	for _, rec := range records {
		tmp.buf = tmp.buf[:0]
		tmp.writeInt8(0) // attributes
		tmp.writeVarint(rec.Timestamp - baseTimestamp)
		tmp.writeVarint(rec.Offset - baseOffset)
		if rec.Key == nil {
			tmp.writeVarint(-1)
		} else {
			tmp.writeVarint(int64(len(rec.Key)))
			tmp.writeRaw(rec.Key)
		}
		if rec.Value == nil {
			tmp.writeVarint(-1)
		} else {
			tmp.writeVarint(int64(len(rec.Value)))
			tmp.writeRaw(rec.Value)
		}
		tmp.writeVarint(int64(len(rec.Headers)))
		for _, h := range rec.Headers {
			tmp.writeVarint(int64(len(h.Key)))
			tmp.writeRaw([]byte(h.Key))
			if h.Value == nil {
				tmp.writeVarint(-1)
			} else {
				tmp.writeVarint(int64(len(h.Value)))
				tmp.writeRaw(h.Value)
			}
		}
		recBuf.writeVarint(int64(len(tmp.buf)))
		recBuf.writeRaw(tmp.buf)
	}

	// Build CRC-covered body (from attributes onwards): 40 bytes fixed + encoded records.
	bodyLen := 40 + len(recBuf.buf)
	totalLen := 21 + bodyLen // baseOffset(8) + batchLength(4) + leaderEpoch(4) + magic(1) + crc(4) + body
	out := make([]byte, totalLen)

	binary.BigEndian.PutUint64(out[0:8], uint64(baseOffset))
	binary.BigEndian.PutUint32(out[8:12], uint32(totalLen-12))
	binary.BigEndian.PutUint32(out[12:16], 0) // partitionLeaderEpoch
	out[16] = 2                               // magic = 2
	// out[17:21] filled with CRC32C after body is written
	binary.BigEndian.PutUint16(out[21:23], 0) // attributes (uncompressed, CreateTime)
	binary.BigEndian.PutUint32(out[23:27], uint32(lastOffsetDelta))
	binary.BigEndian.PutUint64(out[27:35], uint64(baseTimestamp))
	binary.BigEndian.PutUint64(out[35:43], uint64(maxTimestamp))
	binary.BigEndian.PutUint64(out[43:51], ^uint64(0)) // producerId = -1
	binary.BigEndian.PutUint16(out[51:53], 0xFFFF)     // producerEpoch = -1
	binary.BigEndian.PutUint32(out[53:57], 0xFFFFFFFF) // baseSequence = -1
	binary.BigEndian.PutUint32(out[57:61], uint32(len(records)))
	copy(out[61:], recBuf.buf)

	crc := crc32.Checksum(out[21:], crc32cTable)
	binary.BigEndian.PutUint32(out[17:21], crc)
	return out
}

// encodeMessageSetLegacy encodes records as legacy MessageSet v0 or v1 (for Fetch v0-v3 clients).
func encodeMessageSetLegacy(records []Record, magic byte) []byte {
	if len(records) == 0 {
		return nil
	}
	w := newWireWriter(len(records) * 64)
	body := newWireWriter(128)
	for _, rec := range records {
		body.buf = body.buf[:0]
		body.writeByte(magic)
		body.writeByte(0) // attributes
		if magic == 1 {
			body.writeInt64(rec.Timestamp)
		}
		body.writeBytes(rec.Key)
		body.writeBytes(rec.Value)

		crc := crc32.ChecksumIEEE(body.buf)
		w.writeInt64(rec.Offset)
		w.writeInt32(int32(4 + len(body.buf)))
		w.writeUint32(crc)
		w.writeRaw(body.buf)
	}
	return w.buf
}
