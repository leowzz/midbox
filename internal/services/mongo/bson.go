package mongo

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// BSON element type bytes per BSON Specification v1.1.
const (
	TypeDouble     byte = 0x01
	TypeString     byte = 0x02
	TypeDocument   byte = 0x03
	TypeArray      byte = 0x04
	TypeBinary     byte = 0x05
	TypeUndefined  byte = 0x06
	TypeObjectID   byte = 0x07
	TypeBoolean    byte = 0x08
	TypeDateTime   byte = 0x09
	TypeNull       byte = 0x0A
	TypeRegex      byte = 0x0B
	TypeInt32      byte = 0x10
	TypeTimestamp  byte = 0x11
	TypeInt64      byte = 0x12
	TypeDecimal128 byte = 0x13
	TypeMinKey     byte = 0xFF
	TypeMaxKey     byte = 0x7F
)

// Elem represents a single key-value entry in an ordered BSON document.
type Elem struct {
	Key   string
	Value any
}

// Doc is an ordered BSON document preserving insertion/wire field order.
// Preserving field order is critical for MongoDB wire protocol commands where
// the first key identifies the command name and target collection.
type Doc []Elem

// ObjectID is a 12-byte MongoDB ObjectID.
type ObjectID [12]byte

// Binary represents BSON binary data (type 0x05).
type Binary struct {
	Subtype byte
	Data    []byte
}

// Regex represents a BSON regular expression (type 0x0B).
type Regex struct {
	Pattern string
	Options string
}

// Timestamp represents a BSON internal timestamp (type 0x11).
type Timestamp struct {
	T uint32 // Unix seconds
	I uint32 // Ordinal increment
}

// Decimal128 represents a 16-byte IEEE 754-2008 decimal128 value (type 0x13).
type Decimal128 [16]byte

// MinKey represents the BSON MinKey sentinel (type 0xFF).
type MinKey struct{}

// MaxKey represents the BSON MaxKey sentinel (type 0x7F).
type MaxKey struct{}

var (
	oidProcessRand [5]byte
	oidCounter     atomic.Uint32
)

func init() {
	var buf [8]byte
	_, _ = rand.Read(buf[:])
	copy(oidProcessRand[:], buf[:5])
	oidCounter.Store(binary.BigEndian.Uint32([]byte{0, buf[5], buf[6], buf[7]}))
}

// NewObjectID generates a monotonic, spec-compliant 12-byte ObjectID.
func NewObjectID() ObjectID {
	var id ObjectID
	binary.BigEndian.PutUint32(id[0:4], uint32(time.Now().Unix()))
	copy(id[4:9], oidProcessRand[:])
	c := oidCounter.Add(1)
	id[9] = byte(c >> 16)
	id[10] = byte(c >> 8)
	id[11] = byte(c)
	return id
}

// Hex returns the 24-character lowercase hex encoding of an ObjectID.
func (id ObjectID) Hex() string {
	return hex.EncodeToString(id[:])
}

func (id ObjectID) String() string {
	return id.Hex()
}

// ParseObjectID parses a 24-character hex string into an ObjectID.
func ParseObjectID(s string) (ObjectID, error) {
	var id ObjectID
	if len(s) != 24 {
		return id, fmt.Errorf("invalid ObjectID hex length %d", len(s))
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return id, err
	}
	copy(id[:], b)
	return id, nil
}

// CommandName returns the first field key of the document (the MongoDB command name).
func (d Doc) CommandName() string {
	if len(d) == 0 {
		return ""
	}
	return d[0].Key
}

// Get retrieves the value for the first element matching key.
func (d Doc) Get(key string) (any, bool) {
	for _, e := range d {
		if e.Key == key {
			return e.Value, true
		}
	}
	return nil, false
}

// Has returns true if the document contains key.
func (d Doc) Has(key string) bool {
	_, ok := d.Get(key)
	return ok
}

// Set updates key in-place if present, or appends a new Elem.
func (d *Doc) Set(key string, val any) {
	for i := range *d {
		if (*d)[i].Key == key {
			(*d)[i].Value = val
			return
		}
	}
	*d = append(*d, Elem{Key: key, Value: val})
}

// Delete removes key from the document, returning true if it existed.
func (d *Doc) Delete(key string) bool {
	for i := range *d {
		if (*d)[i].Key == key {
			*d = append((*d)[:i], (*d)[i+1:]...)
			return true
		}
	}
	return false
}

// String returns the string value of key, or def if missing/non-string.
func (d Doc) String(key, def string) string {
	v, ok := d.Get(key)
	if !ok {
		return def
	}
	if s, ok := v.(string); ok {
		return s
	}
	return def
}

// Int64 returns the integer value of key (coercing int32/int64/float64), or def.
func (d Doc) Int64(key string, def int64) int64 {
	v, ok := d.Get(key)
	if !ok {
		return def
	}
	if n, ok := asInt64(v); ok {
		return n
	}
	return def
}

// Bool returns the boolean value of key (also accepting numeric 0/non-0), or def.
func (d Doc) Bool(key string, def bool) bool {
	v, ok := d.Get(key)
	if !ok {
		return def
	}
	switch x := v.(type) {
	case bool:
		return x
	case int32:
		return x != 0
	case int64:
		return x != 0
	case float64:
		return x != 0
	}
	return def
}

// SubDoc returns a nested Doc value for key.
func (d Doc) SubDoc(key string) (Doc, bool) {
	v, ok := d.Get(key)
	if !ok {
		return nil, false
	}
	sub, ok := v.(Doc)
	return sub, ok
}

// Array returns a []any value for key.
func (d Doc) Array(key string) ([]any, bool) {
	v, ok := d.Get(key)
	if !ok {
		return nil, false
	}
	arr, ok := v.([]any)
	return arr, ok
}

// Clone deep-copies the document.
func (d Doc) Clone() Doc {
	if d == nil {
		return nil
	}
	cp := make(Doc, len(d))
	for i, e := range d {
		cp[i] = Elem{Key: e.Key, Value: CloneValue(e.Value)}
	}
	return cp
}

// CloneValue deep-copies any BSON value.
func CloneValue(v any) any {
	switch x := v.(type) {
	case Doc:
		return x.Clone()
	case []any:
		cp := make([]any, len(x))
		for i, item := range x {
			cp[i] = CloneValue(item)
		}
		return cp
	case Binary:
		data := make([]byte, len(x.Data))
		copy(data, x.Data)
		return Binary{Subtype: x.Subtype, Data: data}
	default:
		return v
	}
}

// BSONSize computes the exact binary BSON byte length of doc without allocating.
func BSONSize(doc Doc) int {
	n := 5 // 4-byte length + 1-byte terminator
	for _, e := range doc {
		n += 1 + len(e.Key) + 1 + bsonValueSize(e.Value)
	}
	return n
}

func bsonValueSize(val any) int {
	switch v := val.(type) {
	case nil, MinKey, MaxKey:
		return 0
	case bool:
		return 1
	case int32:
		return 4
	case int:
		if v >= math.MinInt32 && v <= math.MaxInt32 {
			return 4
		}
		return 8
	case int64, float64, float32, time.Time, Timestamp:
		return 8
	case ObjectID:
		return 12
	case Decimal128:
		return 16
	case string:
		return 4 + len(v) + 1
	case Binary:
		return 4 + 1 + len(v.Data)
	case []byte:
		return 4 + 1 + len(v)
	case Regex:
		return len(v.Pattern) + 1 + len(v.Options) + 1
	case Doc:
		return BSONSize(v)
	case []any:
		n := 5
		for i, item := range v {
			// key length for decimal index i
			kl := 1
			for x := i; x >= 10; x /= 10 {
				kl++
			}
			n += 1 + kl + 1 + bsonValueSize(item)
		}
		return n
	default:
		return 0
	}
}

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

// --- Extended JSON / JSON Conversions ---

// DocToExtJSON converts a Doc into a JSON-serializable map using relaxed Extended JSON
// for special BSON types so round-tripping from the web console preserves ObjectIDs and Dates.
func DocToExtJSON(d Doc) map[string]any {
	out := make(map[string]any, len(d))
	for _, e := range d {
		out[e.Key] = ValueToExtJSON(e.Value)
	}
	return out
}

// ValueToExtJSON converts any BSON value to relaxed Extended JSON representation.
func ValueToExtJSON(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case Doc:
		return DocToExtJSON(x)
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = ValueToExtJSON(item)
		}
		return out
	case ObjectID:
		return map[string]any{"$oid": x.Hex()}
	case time.Time:
		return map[string]any{"$date": x.UTC().Format(time.RFC3339Nano)}
	case Binary:
		return map[string]any{
			"$binary": map[string]any{
				"base64":  base64.StdEncoding.EncodeToString(x.Data),
				"subType": fmt.Sprintf("%02x", x.Subtype),
			},
		}
	case Regex:
		return map[string]any{
			"$regularExpression": map[string]any{
				"pattern": x.Pattern,
				"options": x.Options,
			},
		}
	case Timestamp:
		return map[string]any{
			"$timestamp": map[string]any{
				"t": x.T,
				"i": x.I,
			},
		}
	case Decimal128:
		return map[string]any{"$numberDecimalHex": hex.EncodeToString(x[:])}
	case MinKey:
		return map[string]any{"$minKey": 1}
	case MaxKey:
		return map[string]any{"$maxKey": 1}
	case int32:
		return int64(x)
	case int64:
		return x
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return map[string]any{"$numberDouble": strconv.FormatFloat(x, 'g', -1, 64)}
		}
		return x
	default:
		return x
	}
}

// JSONToDoc parses a JSON object into an ordered BSON Doc, preserving key order and
// decoding Extended JSON wrappers ($oid, $date, $numberInt, $numberLong, $regularExpression, etc.).
func JSONToDoc(data []byte) (Doc, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	val, err := decodeJSONValue(dec)
	if err != nil {
		return nil, err
	}
	doc, ok := val.(Doc)
	if !ok {
		return nil, fmt.Errorf("expected JSON object, got %T", val)
	}
	return doc, nil
}

// JSONToArray parses a JSON array (e.g. aggregation pipeline) into []any preserving nested Doc key order.
func JSONToArray(data []byte) ([]any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	val, err := decodeJSONValue(dec)
	if err != nil {
		return nil, err
	}
	arr, ok := val.([]any)
	if !ok {
		return nil, fmt.Errorf("expected JSON array, got %T", val)
	}
	return arr, nil
}

// AnyToDoc coerces a JSON string, map[string]any, or Doc into a BSON Doc.
func AnyToDoc(v any) (Doc, error) {
	if v == nil {
		return Doc{}, nil
	}
	switch x := v.(type) {
	case Doc:
		return x, nil
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return Doc{}, nil
		}
		return JSONToDoc([]byte(s))
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		return JSONToDoc(raw)
	}
}

// AnyToArray coerces a JSON string or slice into []any of BSON values.
func AnyToArray(v any) ([]any, error) {
	if v == nil {
		return nil, nil
	}
	switch x := v.(type) {
	case []any:
		raw, err := json.Marshal(x)
		if err != nil {
			return nil, err
		}
		return JSONToArray(raw)
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return []any{}, nil
		}
		return JSONToArray([]byte(s))
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		return JSONToArray(raw)
	}
}

func decodeJSONValue(dec *json.Decoder) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	return decodeJSONToken(dec, tok)
}

func decodeJSONToken(dec *json.Decoder, tok json.Token) (any, error) {
	switch t := tok.(type) {
	case json.Delim:
		switch t {
		case '{':
			doc := Doc{}
			for dec.More() {
				kTok, err := dec.Token()
				if err != nil {
					return nil, err
				}
				key, ok := kTok.(string)
				if !ok {
					return nil, fmt.Errorf("expected object key string")
				}
				val, err := decodeJSONValue(dec)
				if err != nil {
					return nil, err
				}
				doc = append(doc, Elem{Key: key, Value: val})
			}
			// consume '}'
			if _, err := dec.Token(); err != nil {
				return nil, err
			}
			return maybeUnwrapExtJSON(doc)
		case '[':
			arr := []any{}
			for dec.More() {
				val, err := decodeJSONValue(dec)
				if err != nil {
					return nil, err
				}
				arr = append(arr, val)
			}
			if _, err := dec.Token(); err != nil {
				return nil, err
			}
			return arr, nil
		default:
			return nil, fmt.Errorf("unexpected delimiter %q", t)
		}
	case json.Number:
		s := t.String()
		if !strings.ContainsAny(s, ".eE") {
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				if n >= math.MinInt32 && n <= math.MaxInt32 {
					return int32(n), nil
				}
				return n, nil
			}
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, err
		}
		return f, nil
	case string, bool, nil:
		return t, nil
	default:
		if errors.Is(io.EOF, nil) {
			return nil, nil
		}
		return t, nil
	}
}

func maybeUnwrapExtJSON(d Doc) (any, error) {
	if len(d) != 1 {
		return d, nil
	}
	k := d[0].Key
	v := d[0].Value
	switch k {
	case "$oid":
		if s, ok := v.(string); ok {
			oid, err := ParseObjectID(s)
			if err != nil {
				return nil, err
			}
			return oid, nil
		}
	case "$date":
		switch dv := v.(type) {
		case string:
			if t, err := time.Parse(time.RFC3339Nano, dv); err == nil {
				return t.UTC(), nil
			}
			if t, err := time.Parse(time.RFC3339, dv); err == nil {
				return t.UTC(), nil
			}
		case int32:
			return time.UnixMilli(int64(dv)).UTC(), nil
		case int64:
			return time.UnixMilli(dv).UTC(), nil
		case float64:
			return time.UnixMilli(int64(dv)).UTC(), nil
		case Doc:
			if nl, ok := dv.Get("$numberLong"); ok {
				if s, ok := nl.(string); ok {
					if ms, err := strconv.ParseInt(s, 10, 64); err == nil {
						return time.UnixMilli(ms).UTC(), nil
					}
				}
			}
		}
	case "$numberInt":
		if s, ok := v.(string); ok {
			if n, err := strconv.ParseInt(s, 10, 32); err == nil {
				return int32(n), nil
			}
		}
	case "$numberLong":
		if s, ok := v.(string); ok {
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				return n, nil
			}
		}
	case "$numberDouble":
		if s, ok := v.(string); ok {
			if f, err := strconv.ParseFloat(s, 64); err == nil {
				return f, nil
			}
		}
	case "$regularExpression":
		if sub, ok := v.(Doc); ok {
			return Regex{
				Pattern: sub.String("pattern", ""),
				Options: sub.String("options", ""),
			}, nil
		}
	case "$binary":
		if sub, ok := v.(Doc); ok {
			raw, err := base64.StdEncoding.DecodeString(sub.String("base64", ""))
			if err != nil {
				return nil, err
			}
			subTypeHex := sub.String("subType", "00")
			st, _ := strconv.ParseUint(subTypeHex, 16, 8)
			return Binary{Subtype: byte(st), Data: raw}, nil
		}
	case "$timestamp":
		if sub, ok := v.(Doc); ok {
			return Timestamp{
				T: uint32(sub.Int64("t", 0)),
				I: uint32(sub.Int64("i", 0)),
			}, nil
		}
	case "$numberDecimalHex":
		if s, ok := v.(string); ok && len(s) == 32 {
			if b, err := hex.DecodeString(s); err == nil {
				var dec Decimal128
				copy(dec[:], b)
				return dec, nil
			}
		}
	case "$minKey":
		return MinKey{}, nil
	case "$maxKey":
		return MaxKey{}, nil
	}
	return d, nil
}

// --- BSON Comparison, Type Ranking & Canonical Index Keys ---

func asFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case int32:
		return float64(x), true
	case int64:
		return float64(x), true
	case int:
		return float64(x), true
	case float64:
		return x, true
	case float32:
		return float64(x), true
	default:
		return 0, false
	}
}

func asInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case int:
		return int64(x), true
	case float64:
		return int64(x), true
	default:
		return 0, false
	}
}

func bsonTypeRank(v any) int {
	switch v.(type) {
	case MinKey:
		return 0
	case nil:
		return 1
	case int32, int64, int, float64, float32, Decimal128:
		return 2
	case string:
		return 3
	case Doc:
		return 4
	case []any:
		return 5
	case Binary:
		return 6
	case ObjectID:
		return 7
	case bool:
		return 8
	case time.Time:
		return 9
	case Timestamp:
		return 10
	case Regex:
		return 11
	case MaxKey:
		return 12
	default:
		return 13
	}
}

// CompareBSON compares two BSON values following MongoDB's BSON comparison order.
func CompareBSON(a, b any) int {
	ra, rb := bsonTypeRank(a), bsonTypeRank(b)
	if ra != rb {
		if ra < rb {
			return -1
		}
		return 1
	}

	switch av := a.(type) {
	case MinKey, MaxKey, nil:
		return 0
	case int32, int64, int, float64, float32:
		if ai, okA := toExactInt64(a); okA {
			if bi, okB := toExactInt64(b); okB {
				if ai < bi {
					return -1
				}
				if ai > bi {
					return 1
				}
				return 0
			}
		}
		af, _ := asFloat64(a)
		bf, _ := asFloat64(b)
		if math.IsNaN(af) && math.IsNaN(bf) {
			return 0
		}
		if math.IsNaN(af) {
			return -1
		}
		if math.IsNaN(bf) {
			return 1
		}
		if af < bf {
			return -1
		}
		if af > bf {
			return 1
		}
		return 0
	case Decimal128:
		bv, ok := b.(Decimal128)
		if !ok {
			return 1
		}
		return bytes.Compare(av[:], bv[:])
	case string:
		bv := b.(string)
		if av < bv {
			return -1
		}
		if av > bv {
			return 1
		}
		return 0
	case Doc:
		bv := b.(Doc)
		n := len(av)
		if len(bv) < n {
			n = len(bv)
		}
		for i := 0; i < n; i++ {
			if av[i].Key != bv[i].Key {
				if av[i].Key < bv[i].Key {
					return -1
				}
				return 1
			}
			if c := CompareBSON(av[i].Value, bv[i].Value); c != 0 {
				return c
			}
		}
		if len(av) < len(bv) {
			return -1
		}
		if len(av) > len(bv) {
			return 1
		}
		return 0
	case []any:
		bv := b.([]any)
		n := len(av)
		if len(bv) < n {
			n = len(bv)
		}
		for i := 0; i < n; i++ {
			if c := CompareBSON(av[i], bv[i]); c != 0 {
				return c
			}
		}
		if len(av) < len(bv) {
			return -1
		}
		if len(av) > len(bv) {
			return 1
		}
		return 0
	case Binary:
		bv := b.(Binary)
		if len(av.Data) != len(bv.Data) {
			if len(av.Data) < len(bv.Data) {
				return -1
			}
			return 1
		}
		if av.Subtype != bv.Subtype {
			if av.Subtype < bv.Subtype {
				return -1
			}
			return 1
		}
		return bytes.Compare(av.Data, bv.Data)
	case ObjectID:
		bv := b.(ObjectID)
		return bytes.Compare(av[:], bv[:])
	case bool:
		bv := b.(bool)
		if av == bv {
			return 0
		}
		if !av && bv {
			return -1
		}
		return 1
	case time.Time:
		bv := b.(time.Time)
		am, bm := av.UTC().UnixMilli(), bv.UTC().UnixMilli()
		if am < bm {
			return -1
		}
		if am > bm {
			return 1
		}
		return 0
	case Timestamp:
		bv := b.(Timestamp)
		if av.T != bv.T {
			if av.T < bv.T {
				return -1
			}
			return 1
		}
		if av.I < bv.I {
			return -1
		}
		if av.I > bv.I {
			return 1
		}
		return 0
	case Regex:
		bv := b.(Regex)
		if av.Pattern != bv.Pattern {
			if av.Pattern < bv.Pattern {
				return -1
			}
			return 1
		}
		if av.Options < bv.Options {
			return -1
		}
		if av.Options > bv.Options {
			return 1
		}
		return 0
	default:
		return 0
	}
}

func toExactInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case int:
		return int64(x), true
	default:
		return 0, false
	}
}

// EqualBSON returns true if a and b are equal according to BSON equality semantics.
func EqualBSON(a, b any) bool {
	return CompareBSON(a, b) == 0
}

// canonicalKey produces a deterministic string hash key for any BSON value so
// _id and secondary hash indexes are O(1) and respect numeric equivalence (int32(1)==int64(1)==float64(1.0)).
func canonicalKey(v any) string {
	var sb strings.Builder
	writeCanonicalKey(&sb, v)
	return sb.String()
}

func writeCanonicalKey(sb *strings.Builder, v any) {
	switch x := v.(type) {
	case nil:
		sb.WriteString("N:")
	case ObjectID:
		sb.WriteString("O:")
		sb.Write(x[:])
	case string:
		sb.WriteString("S:")
		sb.WriteString(strconv.Itoa(len(x)))
		sb.WriteByte(':')
		sb.WriteString(x)
	case int32:
		sb.WriteString("I:")
		sb.WriteString(strconv.FormatInt(int64(x), 10))
	case int64:
		sb.WriteString("I:")
		sb.WriteString(strconv.FormatInt(x, 10))
	case int:
		sb.WriteString("I:")
		sb.WriteString(strconv.FormatInt(int64(x), 10))
	case float64:
		if !math.IsNaN(x) && !math.IsInf(x, 0) && math.Trunc(x) == x && x >= math.MinInt64 && x <= float64(math.MaxInt64) {
			sb.WriteString("I:")
			sb.WriteString(strconv.FormatInt(int64(x), 10))
		} else {
			sb.WriteString("F:")
			sb.WriteString(strconv.FormatUint(math.Float64bits(x), 16))
		}
	case bool:
		if x {
			sb.WriteString("B:1")
		} else {
			sb.WriteString("B:0")
		}
	case time.Time:
		sb.WriteString("D:")
		sb.WriteString(strconv.FormatInt(x.UTC().UnixMilli(), 10))
	case Timestamp:
		sb.WriteString("T:")
		sb.WriteString(strconv.FormatUint(uint64(x.T), 10))
		sb.WriteByte(':')
		sb.WriteString(strconv.FormatUint(uint64(x.I), 10))
	case Binary:
		sb.WriteString("X:")
		sb.WriteByte(x.Subtype)
		sb.WriteByte(':')
		sb.Write(x.Data)
	case Regex:
		sb.WriteString("R:")
		sb.WriteString(x.Pattern)
		sb.WriteByte(0)
		sb.WriteString(x.Options)
	case Decimal128:
		sb.WriteString("M:")
		sb.Write(x[:])
	case MinKey:
		sb.WriteString("MIN")
	case MaxKey:
		sb.WriteString("MAX")
	case Doc:
		sb.WriteString("{")
		for _, e := range x {
			sb.WriteString(strconv.Itoa(len(e.Key)))
			sb.WriteByte(':')
			sb.WriteString(e.Key)
			sb.WriteByte('=')
			writeCanonicalKey(sb, e.Value)
			sb.WriteByte(';')
		}
		sb.WriteString("}")
	case []any:
		sb.WriteString("[")
		for _, item := range x {
			writeCanonicalKey(sb, item)
			sb.WriteByte(',')
		}
		sb.WriteString("]")
	default:
		sb.WriteString(fmt.Sprintf("?:%v", v))
	}
}
