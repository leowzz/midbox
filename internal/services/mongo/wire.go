package mongo

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
)

const (
	OpReply      int32 = 1
	OpQuery      int32 = 2004
	OpCompressed int32 = 2012
	OpMsg        int32 = 2013

	CompressorNoop   uint8 = 0
	CompressorSnappy uint8 = 1
	CompressorZlib   uint8 = 2
	CompressorZstd   uint8 = 3

	opMsgFlagChecksumPresent uint32 = 1 << 0
	opMsgFlagMoreToCome      uint32 = 1 << 1
)

// MsgHeader is the standard 16-byte MongoDB wire protocol header.
type MsgHeader struct {
	MessageLength int32
	RequestID     int32
	ResponseTo    int32
	OpCode        int32
}

// WireRequest represents a decoded incoming OP_MSG or OP_QUERY request.
type WireRequest struct {
	Header       MsgHeader
	DB           string
	Body         Doc
	MoreToCome   bool
	IsLegacy     bool  // true for OP_QUERY (must reply with OP_REPLY)
	CompressorID uint8 // non-zero if received inside OP_COMPRESSED
}

// ReadWireRequest reads and decodes one MongoDB wire frame from r.
func ReadWireRequest(r io.Reader, maxMessageBytes int) (*WireRequest, error) {
	var hdrBuf [16]byte
	if _, err := io.ReadFull(r, hdrBuf[:]); err != nil {
		return nil, err
	}

	hdr := MsgHeader{
		MessageLength: int32(binary.LittleEndian.Uint32(hdrBuf[0:4])),
		RequestID:     int32(binary.LittleEndian.Uint32(hdrBuf[4:8])),
		ResponseTo:    int32(binary.LittleEndian.Uint32(hdrBuf[8:12])),
		OpCode:        int32(binary.LittleEndian.Uint32(hdrBuf[12:16])),
	}

	if hdr.MessageLength < 16 {
		return nil, fmt.Errorf("invalid mongo message length %d", hdr.MessageLength)
	}
	if maxMessageBytes > 0 && int(hdr.MessageLength) > maxMessageBytes {
		return nil, fmt.Errorf("mongo message length %d exceeds max %d", hdr.MessageLength, maxMessageBytes)
	}

	payloadLen := int(hdr.MessageLength) - 16
	payload := make([]byte, payloadLen)
	if payloadLen > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, err
		}
	}

	switch hdr.OpCode {
	case OpMsg:
		return decodeOpMsg(hdr, payload)
	case OpQuery:
		return decodeOpQuery(hdr, payload)
	case OpCompressed:
		return decodeOpCompressed(hdr, payload, maxMessageBytes)
	default:
		return nil, fmt.Errorf("unsupported mongo opcode %d", hdr.OpCode)
	}
}

func decodeOpCompressed(hdr MsgHeader, payload []byte, maxMessageBytes int) (*WireRequest, error) {
	// int32 originalOpcode + int32 uncompressedSize + uint8 compressorId + compressedMessage
	if len(payload) < 9 {
		return nil, errors.New("truncated OP_COMPRESSED payload")
	}
	originalOpcode := int32(binary.LittleEndian.Uint32(payload[0:4]))
	uncompressedSize := int32(binary.LittleEndian.Uint32(payload[4:8]))
	compressorID := payload[8]
	compressed := payload[9:]

	if originalOpcode == OpCompressed {
		return nil, errors.New("nested OP_COMPRESSED is not allowed")
	}
	if uncompressedSize < 0 {
		return nil, fmt.Errorf("invalid OP_COMPRESSED uncompressedSize %d", uncompressedSize)
	}
	if maxMessageBytes > 0 && int64(uncompressedSize)+16 > int64(maxMessageBytes) {
		return nil, fmt.Errorf("mongo uncompressed message length %d exceeds max %d", int64(uncompressedSize)+16, maxMessageBytes)
	}

	uncompressed, err := decompressWirePayload(compressorID, compressed, int(uncompressedSize))
	if err != nil {
		return nil, fmt.Errorf("OP_COMPRESSED decompress (id=%d): %w", compressorID, err)
	}
	if len(uncompressed) != int(uncompressedSize) {
		return nil, fmt.Errorf("OP_COMPRESSED uncompressed length mismatch: got %d want %d", len(uncompressed), uncompressedSize)
	}

	innerHdr := MsgHeader{
		MessageLength: int32(16 + len(uncompressed)),
		RequestID:     hdr.RequestID,
		ResponseTo:    hdr.ResponseTo,
		OpCode:        originalOpcode,
	}

	var req *WireRequest
	switch originalOpcode {
	case OpMsg:
		req, err = decodeOpMsg(innerHdr, uncompressed)
	case OpQuery:
		req, err = decodeOpQuery(innerHdr, uncompressed)
	default:
		return nil, fmt.Errorf("unsupported OP_COMPRESSED inner opcode %d", originalOpcode)
	}
	if err != nil {
		return nil, err
	}
	req.CompressorID = compressorID
	return req, nil
}

func decompressWirePayload(compressorID uint8, compressed []byte, expectedSize int) ([]byte, error) {
	switch compressorID {
	case CompressorNoop:
		out := make([]byte, len(compressed))
		copy(out, compressed)
		return out, nil

	case CompressorSnappy:
		decLen, err := snappy.DecodedLen(compressed)
		if err != nil {
			return nil, err
		}
		if decLen != expectedSize {
			return nil, fmt.Errorf("snappy decoded length %d != declared %d", decLen, expectedSize)
		}
		return snappy.Decode(make([]byte, decLen), compressed)

	case CompressorZlib:
		zr, err := zlib.NewReader(bytes.NewReader(compressed))
		if err != nil {
			return nil, err
		}
		defer func() { _ = zr.Close() }()
		out, err := io.ReadAll(io.LimitReader(zr, int64(expectedSize)+1))
		if err != nil {
			return nil, err
		}
		if len(out) > expectedSize {
			return nil, fmt.Errorf("zlib decompressed payload exceeds declared size %d", expectedSize)
		}
		return out, nil

	case CompressorZstd:
		zr, err := zstd.NewReader(bytes.NewReader(compressed), zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true))
		if err != nil {
			return nil, err
		}
		defer zr.Close()
		out, err := io.ReadAll(io.LimitReader(zr, int64(expectedSize)+1))
		if err != nil {
			return nil, err
		}
		if len(out) > expectedSize {
			return nil, fmt.Errorf("zstd decompressed payload exceeds declared size %d", expectedSize)
		}
		return out, nil

	default:
		return nil, fmt.Errorf("unsupported compressor id %d", compressorID)
	}
}

func compressWirePayload(compressorID uint8, raw []byte) ([]byte, error) {
	switch compressorID {
	case CompressorNoop:
		out := make([]byte, len(raw))
		copy(out, raw)
		return out, nil

	case CompressorSnappy:
		return snappy.Encode(nil, raw), nil

	case CompressorZlib:
		var buf bytes.Buffer
		zw := zlib.NewWriter(&buf)
		if _, err := zw.Write(raw); err != nil {
			_ = zw.Close()
			return nil, err
		}
		if err := zw.Close(); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil

	case CompressorZstd:
		enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithLowerEncoderMem(true))
		if err != nil {
			return nil, err
		}
		defer func() { _ = enc.Close() }()
		return enc.EncodeAll(raw, nil), nil

	default:
		return nil, fmt.Errorf("unsupported compressor id %d", compressorID)
	}
}

// EncodeOpCompressed wraps an uncompressed inner frame payload (excluding its 16-byte header)
// into an OP_COMPRESSED (2012) wire frame.
func EncodeOpCompressed(requestID, responseTo, originalOpcode int32, compressorID uint8, uncompressedPayload []byte) ([]byte, error) {
	compressed, err := compressWirePayload(compressorID, uncompressedPayload)
	if err != nil {
		return nil, err
	}
	// 16 header + 4 originalOpcode + 4 uncompressedSize + 1 compressorId + compressed
	totalLen := 16 + 9 + len(compressed)
	buf := make([]byte, 25, totalLen)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(totalLen))
	binary.LittleEndian.PutUint32(buf[4:8], uint32(requestID))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(responseTo))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(OpCompressed))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(originalOpcode))
	binary.LittleEndian.PutUint32(buf[20:24], uint32(len(uncompressedPayload)))
	buf[24] = compressorID
	buf = append(buf, compressed...)
	return buf, nil
}

func decodeOpMsg(hdr MsgHeader, payload []byte) (*WireRequest, error) {
	if len(payload) < 5 {
		return nil, errors.New("truncated OP_MSG payload")
	}
	flags := binary.LittleEndian.Uint32(payload[0:4])
	end := len(payload)
	if flags&opMsgFlagChecksumPresent != 0 {
		if end < 8 {
			return nil, errors.New("truncated OP_MSG checksum")
		}
		end -= 4
	}

	pos := 4
	var body Doc
	hasBody := false
	sequences := make(map[string][]any)

	for pos < end {
		kind := payload[pos]
		pos++
		switch kind {
		case 0: // Body
			doc, n, err := ReadBSONDoc(payload[pos:end])
			if err != nil {
				return nil, fmt.Errorf("OP_MSG kind 0 body: %w", err)
			}
			body = doc
			hasBody = true
			pos += n

		case 1: // Document Sequence
			if pos+4 > end {
				return nil, errors.New("truncated OP_MSG kind 1 size")
			}
			seqSize := int(int32(binary.LittleEndian.Uint32(payload[pos : pos+4])))
			if seqSize < 5 || pos+seqSize > end {
				return nil, fmt.Errorf("invalid OP_MSG kind 1 size %d", seqSize)
			}
			seqEnd := pos + seqSize
			seqPos := pos + 4
			ident, nextPos, err := readCString(payload, seqPos, seqEnd)
			if err != nil {
				return nil, fmt.Errorf("OP_MSG kind 1 identifier: %w", err)
			}
			seqPos = nextPos
			docs := sequences[ident]
			for seqPos < seqEnd {
				d, n, err := ReadBSONDoc(payload[seqPos:seqEnd])
				if err != nil {
					return nil, fmt.Errorf("OP_MSG kind 1 doc in %q: %w", ident, err)
				}
				docs = append(docs, d)
				seqPos += n
			}
			sequences[ident] = docs
			pos = seqEnd

		default:
			return nil, fmt.Errorf("unsupported OP_MSG section kind %d", kind)
		}
	}

	if !hasBody {
		return nil, errors.New("OP_MSG missing section kind 0 body")
	}

	// Merge document sequences (e.g. "documents", "updates", "deletes") into body
	for ident, docs := range sequences {
		if existing, ok := body.Array(ident); ok {
			body.Set(ident, append(existing, docs...))
		} else {
			body.Set(ident, docs)
		}
	}

	dbName := body.String("$db", "admin")
	return &WireRequest{
		Header:     hdr,
		DB:         dbName,
		Body:       body,
		MoreToCome: flags&opMsgFlagMoreToCome != 0,
		IsLegacy:   false,
	}, nil
}

func decodeOpQuery(hdr MsgHeader, payload []byte) (*WireRequest, error) {
	// int32 flags + cstring fullCollectionName + int32 skip + int32 return + BSON query
	if len(payload) < 13 {
		return nil, errors.New("truncated OP_QUERY payload")
	}
	pos := 4 // skip flags
	fullColl, nextPos, err := readCString(payload, pos, len(payload))
	if err != nil {
		return nil, fmt.Errorf("OP_QUERY collection name: %w", err)
	}
	pos = nextPos
	if pos+8 > len(payload) {
		return nil, errors.New("truncated OP_QUERY skip/return")
	}
	pos += 8 // skip numberToSkip + numberToReturn

	doc, _, err := ReadBSONDoc(payload[pos:])
	if err != nil {
		return nil, fmt.Errorf("OP_QUERY document: %w", err)
	}

	dbName := "admin"
	if dot := strings.IndexByte(fullColl, '.'); dot > 0 {
		dbName = fullColl[:dot]
	} else if fullColl != "" {
		dbName = fullColl
	}

	return &WireRequest{
		Header:   hdr,
		DB:       dbName,
		Body:     doc,
		IsLegacy: true,
	}, nil
}

// EncodeOpMsgResponse encodes a single BSON response document as an OP_MSG (2013) frame.
func EncodeOpMsgResponse(requestID, responseTo int32, doc Doc) ([]byte, error) {
	// 16 header + 4 flagBits + 1 kind(0) + BSON body
	buf := make([]byte, 21, 160)
	var err error
	buf, err = AppendBSONDoc(buf, doc)
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(buf)))
	binary.LittleEndian.PutUint32(buf[4:8], uint32(requestID))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(responseTo))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(OpMsg))
	binary.LittleEndian.PutUint32(buf[16:20], 0) // flagBits
	buf[20] = 0                                  // section kind 0
	return buf, nil
}

// EncodeOpReplyResponse encodes a single BSON response document as a legacy OP_REPLY (1) frame.
func EncodeOpReplyResponse(requestID, responseTo int32, doc Doc) ([]byte, error) {
	// 16 header + 4 responseFlags + 8 cursorID + 4 startingFrom + 4 numberReturned + BSON doc
	buf := make([]byte, 36, 176)
	var err error
	buf, err = AppendBSONDoc(buf, doc)
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(buf)))
	binary.LittleEndian.PutUint32(buf[4:8], uint32(requestID))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(responseTo))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(OpReply))
	binary.LittleEndian.PutUint32(buf[16:20], 8) // AwaitCapable
	binary.LittleEndian.PutUint64(buf[20:28], 0) // cursorID
	binary.LittleEndian.PutUint32(buf[28:32], 0) // startingFrom
	binary.LittleEndian.PutUint32(buf[32:36], 1) // numberReturned
	return buf, nil
}
