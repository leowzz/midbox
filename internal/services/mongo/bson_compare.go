package mongo

import (
	"bytes"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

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
