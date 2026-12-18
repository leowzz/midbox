package mongo

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
)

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
