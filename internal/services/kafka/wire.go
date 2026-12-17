package kafka

import (
	"encoding/binary"
	"errors"
	"fmt"
)

var errShortBuffer = errors.New("kafka wire: unexpected EOF")

// wireReader decodes big-endian Kafka protocol frames (both standard and KIP-482 flexible).
type wireReader struct {
	buf []byte
	pos int
}

func newWireReader(b []byte) *wireReader {
	return &wireReader{buf: b}
}

func (r *wireReader) remaining() int {
	return len(r.buf) - r.pos
}

func (r *wireReader) readByte() (byte, error) {
	if r.pos+1 > len(r.buf) {
		return 0, errShortBuffer
	}
	v := r.buf[r.pos]
	r.pos++
	return v, nil
}

func (r *wireReader) readInt8() (int8, error) {
	b, err := r.readByte()
	return int8(b), err
}

func (r *wireReader) readBool() (bool, error) {
	b, err := r.readByte()
	return b != 0, err
}

func (r *wireReader) readInt16() (int16, error) {
	if r.pos+2 > len(r.buf) {
		return 0, errShortBuffer
	}
	v := int16(binary.BigEndian.Uint16(r.buf[r.pos : r.pos+2]))
	r.pos += 2
	return v, nil
}

func (r *wireReader) readInt32() (int32, error) {
	if r.pos+4 > len(r.buf) {
		return 0, errShortBuffer
	}
	v := int32(binary.BigEndian.Uint32(r.buf[r.pos : r.pos+4]))
	r.pos += 4
	return v, nil
}

func (r *wireReader) readUint32() (uint32, error) {
	if r.pos+4 > len(r.buf) {
		return 0, errShortBuffer
	}
	v := binary.BigEndian.Uint32(r.buf[r.pos : r.pos+4])
	r.pos += 4
	return v, nil
}

func (r *wireReader) readInt64() (int64, error) {
	if r.pos+8 > len(r.buf) {
		return 0, errShortBuffer
	}
	v := int64(binary.BigEndian.Uint64(r.buf[r.pos : r.pos+8]))
	r.pos += 8
	return v, nil
}

func (r *wireReader) readUvarint() (uint64, error) {
	v, n := binary.Uvarint(r.buf[r.pos:])
	if n == 0 {
		return 0, errShortBuffer
	}
	if n < 0 {
		return 0, errors.New("kafka wire: uvarint overflow")
	}
	r.pos += n
	return v, nil
}

func (r *wireReader) readVarint() (int64, error) {
	v, n := binary.Varint(r.buf[r.pos:])
	if n == 0 {
		return 0, errShortBuffer
	}
	if n < 0 {
		return 0, errors.New("kafka wire: varint overflow")
	}
	r.pos += n
	return v, nil
}

func (r *wireReader) readRaw(n int) ([]byte, error) {
	if n < 0 || r.pos+n > len(r.buf) {
		return nil, errShortBuffer
	}
	out := r.buf[r.pos : r.pos+n]
	r.pos += n
	return out, nil
}

// readString reads a non-nullable int16-prefixed string.
func (r *wireReader) readString() (string, error) {
	n, err := r.readInt16()
	if err != nil {
		return "", err
	}
	if n < 0 {
		return "", fmt.Errorf("kafka wire: negative string len %d", n)
	}
	b, err := r.readRaw(int(n))
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// readNullableString reads an int16-prefixed nullable string (-1 = null).
func (r *wireReader) readNullableString() (string, bool, error) {
	n, err := r.readInt16()
	if err != nil {
		return "", false, err
	}
	if n < 0 {
		return "", true, nil
	}
	b, err := r.readRaw(int(n))
	if err != nil {
		return "", false, err
	}
	return string(b), false, nil
}

func (r *wireReader) readCompactString() (string, error) {
	u, err := r.readUvarint()
	if err != nil {
		return "", err
	}
	if u == 0 {
		return "", nil
	}
	b, err := r.readRaw(int(u - 1))
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func (r *wireReader) readCompactNullableString() (string, bool, error) {
	u, err := r.readUvarint()
	if err != nil {
		return "", false, err
	}
	if u == 0 {
		return "", true, nil
	}
	b, err := r.readRaw(int(u - 1))
	if err != nil {
		return "", false, err
	}
	return string(b), false, nil
}

func (r *wireReader) readFlexString(flex bool) (string, error) {
	if flex {
		return r.readCompactString()
	}
	return r.readString()
}

func (r *wireReader) readFlexNullableString(flex bool) (string, bool, error) {
	if flex {
		return r.readCompactNullableString()
	}
	return r.readNullableString()
}

func (r *wireReader) readBytes() ([]byte, error) {
	n, err := r.readInt32()
	if err != nil {
		return nil, err
	}
	if n < 0 {
		return nil, nil
	}
	b, err := r.readRaw(int(n))
	if err != nil {
		return nil, err
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp, nil
}

func (r *wireReader) readCompactBytes() ([]byte, error) {
	u, err := r.readUvarint()
	if err != nil {
		return nil, err
	}
	if u == 0 {
		return nil, nil
	}
	b, err := r.readRaw(int(u - 1))
	if err != nil {
		return nil, err
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp, nil
}

func (r *wireReader) readFlexBytes(flex bool) ([]byte, error) {
	if flex {
		return r.readCompactBytes()
	}
	return r.readBytes()
}

// readArrayLen returns -1 for a null array.
func (r *wireReader) readArrayLen(flex bool) (int, error) {
	if flex {
		u, err := r.readUvarint()
		if err != nil {
			return 0, err
		}
		if u == 0 {
			return -1, nil
		}
		return int(u - 1), nil
	}
	n, err := r.readInt32()
	if err != nil {
		return 0, err
	}
	return int(n), nil
}

func (r *wireReader) skipTaggedFields() error {
	count, err := r.readUvarint()
	if err != nil {
		return err
	}
	for i := uint64(0); i < count; i++ {
		if _, err := r.readUvarint(); err != nil { // tag
			return err
		}
		sz, err := r.readUvarint() // size
		if err != nil {
			return err
		}
		if _, err := r.readRaw(int(sz)); err != nil {
			return err
		}
	}
	return nil
}

func (r *wireReader) skipFlexTags(flex bool) error {
	if !flex {
		return nil
	}
	return r.skipTaggedFields()
}

// wireWriter encodes big-endian Kafka protocol frames.
type wireWriter struct {
	buf []byte
}

func newWireWriter(capHint int) *wireWriter {
	if capHint <= 0 {
		capHint = 256
	}
	return &wireWriter{buf: make([]byte, 0, capHint)}
}

func (w *wireWriter) bytes() []byte {
	return w.buf
}

func (w *wireWriter) writeByte(b byte) {
	w.buf = append(w.buf, b)
}

func (w *wireWriter) writeInt8(v int8) {
	w.buf = append(w.buf, byte(v))
}

func (w *wireWriter) writeBool(v bool) {
	if v {
		w.buf = append(w.buf, 1)
	} else {
		w.buf = append(w.buf, 0)
	}
}

func (w *wireWriter) writeInt16(v int16) {
	w.buf = binary.BigEndian.AppendUint16(w.buf, uint16(v))
}

func (w *wireWriter) writeInt32(v int32) {
	w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(v))
}

func (w *wireWriter) writeUint32(v uint32) {
	w.buf = binary.BigEndian.AppendUint32(w.buf, v)
}

func (w *wireWriter) writeInt64(v int64) {
	w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(v))
}

func (w *wireWriter) writeUvarint(v uint64) {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], v)
	w.buf = append(w.buf, tmp[:n]...)
}

func (w *wireWriter) writeVarint(v int64) {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutVarint(tmp[:], v)
	w.buf = append(w.buf, tmp[:n]...)
}

func (w *wireWriter) writeRaw(b []byte) {
	w.buf = append(w.buf, b...)
}

func (w *wireWriter) writeString(s string) {
	w.writeInt16(int16(len(s)))
	w.buf = append(w.buf, s...)
}

func (w *wireWriter) writeNullableString(s *string) {
	if s == nil {
		w.writeInt16(-1)
		return
	}
	w.writeInt16(int16(len(*s)))
	w.buf = append(w.buf, (*s)...)
}

func (w *wireWriter) writeCompactString(s string) {
	w.writeUvarint(uint64(len(s) + 1))
	w.buf = append(w.buf, s...)
}

func (w *wireWriter) writeCompactNullableString(s *string) {
	if s == nil {
		w.writeUvarint(0)
		return
	}
	w.writeUvarint(uint64(len(*s) + 1))
	w.buf = append(w.buf, (*s)...)
}

func (w *wireWriter) writeFlexString(flex bool, s string) {
	if flex {
		w.writeCompactString(s)
	} else {
		w.writeString(s)
	}
}

func (w *wireWriter) writeFlexNullableString(flex bool, s *string) {
	if flex {
		w.writeCompactNullableString(s)
	} else {
		w.writeNullableString(s)
	}
}

func (w *wireWriter) writeBytes(b []byte) {
	if b == nil {
		w.writeInt32(-1)
		return
	}
	w.writeInt32(int32(len(b)))
	w.buf = append(w.buf, b...)
}

func (w *wireWriter) writeCompactBytes(b []byte) {
	if b == nil {
		w.writeUvarint(0)
		return
	}
	w.writeUvarint(uint64(len(b) + 1))
	w.buf = append(w.buf, b...)
}

func (w *wireWriter) writeFlexBytes(flex bool, b []byte) {
	if flex {
		w.writeCompactBytes(b)
	} else {
		w.writeBytes(b)
	}
}

func (w *wireWriter) writeArrayLen(flex bool, n int) {
	if flex {
		if n < 0 {
			w.writeUvarint(0)
		} else {
			w.writeUvarint(uint64(n + 1))
		}
		return
	}
	w.writeInt32(int32(n))
}

func (w *wireWriter) writeFlexTags(flex bool) {
	if flex {
		w.writeByte(0)
	}
}

func strPtr(s string) *string {
	return &s
}
