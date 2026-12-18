package mongo

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"
)

// MarshalBSON encodes doc into binary BSON bytes.
func MarshalBSON(doc Doc) ([]byte, error) {
	return AppendBSONDoc(make([]byte, 0, BSONSize(doc)), doc)
}

// AppendBSONDoc appends the binary BSON encoding of doc to dst.
func AppendBSONDoc(dst []byte, doc Doc) ([]byte, error) {
	start := len(dst)
	dst = append(dst, 0, 0, 0, 0) // placeholder for int32 size
	for _, e := range doc {
		var err error
		dst, err = appendBSONElement(dst, e.Key, e.Value)
		if err != nil {
			return nil, err
		}
	}
	dst = append(dst, 0x00) // document terminator
	size := len(dst) - start
	if size > math.MaxInt32 {
		return nil, errors.New("bson document exceeds int32 length")
	}
	binary.LittleEndian.PutUint32(dst[start:start+4], uint32(size))
	return dst, nil
}

func appendBSONArray(dst []byte, arr []any) ([]byte, error) {
	start := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	for i, item := range arr {
		var err error
		dst, err = appendBSONElement(dst, strconv.Itoa(i), item)
		if err != nil {
			return nil, err
		}
	}
	dst = append(dst, 0x00)
	size := len(dst) - start
	binary.LittleEndian.PutUint32(dst[start:start+4], uint32(size))
	return dst, nil
}

func appendCString(dst []byte, s string) []byte {
	dst = append(dst, s...)
	return append(dst, 0x00)
}

func appendBSONElement(dst []byte, key string, val any) ([]byte, error) {
	switch v := val.(type) {
	case nil:
		dst = append(dst, TypeNull)
		dst = appendCString(dst, key)
	case float64:
		dst = append(dst, TypeDouble)
		dst = appendCString(dst, key)
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], math.Float64bits(v))
		dst = append(dst, b[:]...)
	case float32:
		dst = append(dst, TypeDouble)
		dst = appendCString(dst, key)
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], math.Float64bits(float64(v)))
		dst = append(dst, b[:]...)
	case string:
		dst = append(dst, TypeString)
		dst = appendCString(dst, key)
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], uint32(len(v)+1))
		dst = append(dst, b[:]...)
		dst = append(dst, v...)
		dst = append(dst, 0x00)
	case Doc:
		dst = append(dst, TypeDocument)
		dst = appendCString(dst, key)
		var err error
		dst, err = AppendBSONDoc(dst, v)
		if err != nil {
			return nil, err
		}
	case []any:
		dst = append(dst, TypeArray)
		dst = appendCString(dst, key)
		var err error
		dst, err = appendBSONArray(dst, v)
		if err != nil {
			return nil, err
		}
	case Binary:
		dst = append(dst, TypeBinary)
		dst = appendCString(dst, key)
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], uint32(len(v.Data)))
		dst = append(dst, b[:]...)
		dst = append(dst, v.Subtype)
		dst = append(dst, v.Data...)
	case []byte:
		dst = append(dst, TypeBinary)
		dst = appendCString(dst, key)
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], uint32(len(v)))
		dst = append(dst, b[:]...)
		dst = append(dst, 0x00)
		dst = append(dst, v...)
	case ObjectID:
		dst = append(dst, TypeObjectID)
		dst = appendCString(dst, key)
		dst = append(dst, v[:]...)
	case bool:
		dst = append(dst, TypeBoolean)
		dst = appendCString(dst, key)
		if v {
			dst = append(dst, 0x01)
		} else {
			dst = append(dst, 0x00)
		}
	case time.Time:
		dst = append(dst, TypeDateTime)
		dst = appendCString(dst, key)
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(v.UTC().UnixMilli()))
		dst = append(dst, b[:]...)
	case Regex:
		dst = append(dst, TypeRegex)
		dst = appendCString(dst, key)
		dst = appendCString(dst, v.Pattern)
		dst = appendCString(dst, v.Options)
	case int32:
		dst = append(dst, TypeInt32)
		dst = appendCString(dst, key)
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], uint32(v))
		dst = append(dst, b[:]...)
	case int:
		if v >= math.MinInt32 && v <= math.MaxInt32 {
			dst = append(dst, TypeInt32)
			dst = appendCString(dst, key)
			var b [4]byte
			binary.LittleEndian.PutUint32(b[:], uint32(int32(v)))
			dst = append(dst, b[:]...)
		} else {
			dst = append(dst, TypeInt64)
			dst = appendCString(dst, key)
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], uint64(int64(v)))
			dst = append(dst, b[:]...)
		}
	case int64:
		dst = append(dst, TypeInt64)
		dst = appendCString(dst, key)
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(v))
		dst = append(dst, b[:]...)
	case Timestamp:
		dst = append(dst, TypeTimestamp)
		dst = appendCString(dst, key)
		var b [8]byte
		binary.LittleEndian.PutUint32(b[0:4], v.I)
		binary.LittleEndian.PutUint32(b[4:8], v.T)
		dst = append(dst, b[:]...)
	case Decimal128:
		dst = append(dst, TypeDecimal128)
		dst = appendCString(dst, key)
		dst = append(dst, v[:]...)
	case MinKey:
		dst = append(dst, TypeMinKey)
		dst = appendCString(dst, key)
	case MaxKey:
		dst = append(dst, TypeMaxKey)
		dst = appendCString(dst, key)
	default:
		return nil, fmt.Errorf("unsupported bson type %T for key %q", val, key)
	}
	return dst, nil
}

// UnmarshalBSON decodes a single BSON document from data.
func UnmarshalBSON(data []byte) (Doc, error) {
	doc, n, err := ReadBSONDoc(data)
	if err != nil {
		return nil, err
	}
	if n != len(data) {
		return nil, fmt.Errorf("trailing bytes after bson document: %d", len(data)-n)
	}
	return doc, nil
}

// ReadBSONDoc decodes one BSON document starting at data[0], returning the document and bytes consumed.
func ReadBSONDoc(data []byte) (Doc, int, error) {
	if len(data) < 5 {
		return nil, 0, errors.New("truncated bson document header")
	}
	size := int(int32(binary.LittleEndian.Uint32(data[0:4])))
	if size < 5 || size > len(data) {
		return nil, 0, fmt.Errorf("invalid bson document size %d (available %d)", size, len(data))
	}
	if data[size-1] != 0x00 {
		return nil, 0, errors.New("missing bson document null terminator")
	}

	var doc Doc
	pos := 4
	end := size - 1
	for pos < end {
		typ := data[pos]
		pos++
		key, next, err := readCString(data, pos, end)
		if err != nil {
			return nil, 0, err
		}
		pos = next
		val, next, err := readBSONValue(typ, data, pos, end)
		if err != nil {
			return nil, 0, fmt.Errorf("field %q: %w", key, err)
		}
		pos = next
		doc = append(doc, Elem{Key: key, Value: val})
	}
	if pos != end {
		return nil, 0, errors.New("bson document parse overran end")
	}
	return doc, size, nil
}

func readCString(data []byte, pos, end int) (string, int, error) {
	idx := bytes.IndexByte(data[pos:end], 0x00)
	if idx < 0 {
		return "", 0, errors.New("unterminated cstring")
	}
	return string(data[pos : pos+idx]), pos + idx + 1, nil
}

func readBSONValue(typ byte, data []byte, pos, end int) (any, int, error) {
	switch typ {
	case TypeDouble:
		if pos+8 > end {
			return nil, 0, errors.New("truncated double")
		}
		v := math.Float64frombits(binary.LittleEndian.Uint64(data[pos : pos+8]))
		return v, pos + 8, nil
	case TypeString:
		if pos+4 > end {
			return nil, 0, errors.New("truncated string length")
		}
		slen := int(int32(binary.LittleEndian.Uint32(data[pos : pos+4])))
		pos += 4
		if slen < 1 || pos+slen > end {
			return nil, 0, errors.New("invalid string length")
		}
		if data[pos+slen-1] != 0x00 {
			return nil, 0, errors.New("unterminated bson string")
		}
		return string(data[pos : pos+slen-1]), pos + slen, nil
	case TypeDocument:
		sub, n, err := ReadBSONDoc(data[pos:end])
		if err != nil {
			return nil, 0, err
		}
		if sub == nil {
			sub = Doc{}
		}
		return sub, pos + n, nil
	case TypeArray:
		sub, n, err := ReadBSONDoc(data[pos:end])
		if err != nil {
			return nil, 0, err
		}
		arr := make([]any, len(sub))
		for i, e := range sub {
			arr[i] = e.Value
		}
		return arr, pos + n, nil
	case TypeBinary:
		if pos+5 > end {
			return nil, 0, errors.New("truncated binary header")
		}
		blen := int(int32(binary.LittleEndian.Uint32(data[pos : pos+4])))
		sub := data[pos+4]
		pos += 5
		if blen < 0 || pos+blen > end {
			return nil, 0, errors.New("invalid binary length")
		}
		cp := make([]byte, blen)
		copy(cp, data[pos:pos+blen])
		return Binary{Subtype: sub, Data: cp}, pos + blen, nil
	case TypeUndefined, TypeNull:
		return nil, pos, nil
	case TypeObjectID:
		if pos+12 > end {
			return nil, 0, errors.New("truncated objectid")
		}
		var oid ObjectID
		copy(oid[:], data[pos:pos+12])
		return oid, pos + 12, nil
	case TypeBoolean:
		if pos+1 > end {
			return nil, 0, errors.New("truncated boolean")
		}
		return data[pos] != 0, pos + 1, nil
	case TypeDateTime:
		if pos+8 > end {
			return nil, 0, errors.New("truncated datetime")
		}
		ms := int64(binary.LittleEndian.Uint64(data[pos : pos+8]))
		return time.UnixMilli(ms).UTC(), pos + 8, nil
	case TypeRegex:
		pat, next, err := readCString(data, pos, end)
		if err != nil {
			return nil, 0, err
		}
		opts, next, err := readCString(data, next, end)
		if err != nil {
			return nil, 0, err
		}
		return Regex{Pattern: pat, Options: opts}, next, nil
	case TypeInt32:
		if pos+4 > end {
			return nil, 0, errors.New("truncated int32")
		}
		v := int32(binary.LittleEndian.Uint32(data[pos : pos+4]))
		return v, pos + 4, nil
	case TypeTimestamp:
		if pos+8 > end {
			return nil, 0, errors.New("truncated timestamp")
		}
		inc := binary.LittleEndian.Uint32(data[pos : pos+4])
		t := binary.LittleEndian.Uint32(data[pos+4 : pos+8])
		return Timestamp{T: t, I: inc}, pos + 8, nil
	case TypeInt64:
		if pos+8 > end {
			return nil, 0, errors.New("truncated int64")
		}
		v := int64(binary.LittleEndian.Uint64(data[pos : pos+8]))
		return v, pos + 8, nil
	case TypeDecimal128:
		if pos+16 > end {
			return nil, 0, errors.New("truncated decimal128")
		}
		var d Decimal128
		copy(d[:], data[pos:pos+16])
		return d, pos + 16, nil
	case TypeMinKey:
		return MinKey{}, pos, nil
	case TypeMaxKey:
		return MaxKey{}, pos, nil
	default:
		return nil, 0, fmt.Errorf("unsupported bson type 0x%02x", typ)
	}
}
