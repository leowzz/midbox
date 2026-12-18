package mongo

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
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
