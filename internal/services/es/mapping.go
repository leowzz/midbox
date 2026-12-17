package es

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"time"
)

// FieldMapping describes an Elasticsearch field mapping entry.
type FieldMapping struct {
	Type        string                   `json:"type,omitempty"`
	Fields      map[string]*FieldMapping `json:"fields,omitempty"`
	Properties  map[string]*FieldMapping `json:"properties,omitempty"`
	IgnoreAbove int                      `json:"ignore_above,omitempty"`
}

// IndexMapping stores field mappings for an index.
type IndexMapping struct {
	Properties map[string]*FieldMapping `json:"properties"`
}

func newIndexMapping() *IndexMapping {
	return &IndexMapping{
		Properties: make(map[string]*FieldMapping),
	}
}

func (m *IndexMapping) Clone() *IndexMapping {
	if m == nil {
		return newIndexMapping()
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return newIndexMapping()
	}
	cp := newIndexMapping()
	_ = json.Unmarshal(raw, cp)
	if cp.Properties == nil {
		cp.Properties = make(map[string]*FieldMapping)
	}
	return cp
}

// MergeFromRaw merges an ES mapping JSON object (either {"properties": {...}} or {"mappings": {"properties": {...}}}).
func (m *IndexMapping) MergeFromRaw(raw map[string]any) {
	if raw == nil {
		return
	}
	propsRaw, ok := raw["properties"].(map[string]any)
	if !ok {
		if inner, ok2 := raw["mappings"].(map[string]any); ok2 {
			propsRaw, _ = inner["properties"].(map[string]any)
		}
	}
	if propsRaw == nil {
		return
	}
	mergePropertyMap(m.Properties, propsRaw)
}

func mergePropertyMap(dst map[string]*FieldMapping, src map[string]any) {
	for name, val := range src {
		obj, ok := val.(map[string]any)
		if !ok {
			continue
		}
		fm := parseFieldMapping(obj)
		if existing, exists := dst[name]; exists {
			if fm.Type != "" {
				existing.Type = fm.Type
			}
			if fm.IgnoreAbove > 0 {
				existing.IgnoreAbove = fm.IgnoreAbove
			}
			if len(fm.Fields) > 0 {
				if existing.Fields == nil {
					existing.Fields = make(map[string]*FieldMapping)
				}
				for fk, fv := range fm.Fields {
					existing.Fields[fk] = fv
				}
			}
			if len(fm.Properties) > 0 {
				if existing.Properties == nil {
					existing.Properties = make(map[string]*FieldMapping)
				}
				for pk, pv := range fm.Properties {
					existing.Properties[pk] = pv
				}
			}
		} else {
			dst[name] = fm
		}
	}
}

func parseFieldMapping(obj map[string]any) *FieldMapping {
	fm := &FieldMapping{}
	if t, ok := obj["type"].(string); ok {
		fm.Type = t
	}
	if ia, ok := toFloat64(obj["ignore_above"]); ok {
		fm.IgnoreAbove = int(ia)
	}
	if fields, ok := obj["fields"].(map[string]any); ok {
		fm.Fields = make(map[string]*FieldMapping, len(fields))
		for k, v := range fields {
			if sub, ok2 := v.(map[string]any); ok2 {
				fm.Fields[k] = parseFieldMapping(sub)
			}
		}
	}
	if props, ok := obj["properties"].(map[string]any); ok {
		fm.Properties = make(map[string]*FieldMapping, len(props))
		mergePropertyMap(fm.Properties, props)
	}
	return fm
}

// FieldType returns the resolved mapping type for a dotted field path (e.g. "user.name", "title.keyword").
func (m *IndexMapping) FieldType(path string) string {
	if m == nil || path == "" {
		return ""
	}
	parts := strings.Split(path, ".")
	props := m.Properties
	var cur *FieldMapping
	for i, part := range parts {
		if props != nil {
			if fm, ok := props[part]; ok {
				cur = fm
				props = fm.Properties
				continue
			}
		}
		if cur != nil && cur.Fields != nil && i == len(parts)-1 {
			if sub, ok := cur.Fields[part]; ok {
				return sub.Type
			}
		}
		return ""
	}
	if cur == nil {
		return ""
	}
	if cur.Type == "" && len(cur.Properties) > 0 {
		return "object"
	}
	return cur.Type
}

// FlatFields returns a map of dotted field path -> type for UI inspection.
func (m *IndexMapping) FlatFields() map[string]string {
	out := make(map[string]string)
	if m == nil {
		return out
	}
	var walk func(prefix string, props map[string]*FieldMapping)
	walk = func(prefix string, props map[string]*FieldMapping) {
		for k, fm := range props {
			full := k
			if prefix != "" {
				full = prefix + "." + k
			}
			if fm.Type != "" {
				out[full] = fm.Type
			} else if len(fm.Properties) > 0 {
				out[full] = "object"
			}
			for fk, fv := range fm.Fields {
				if fv.Type != "" {
					out[full+"."+fk] = fv.Type
				}
			}
			if len(fm.Properties) > 0 {
				walk(full, fm.Properties)
			}
		}
	}
	walk("", m.Properties)
	return out
}

// InferAndUpdate dynamically updates the mapping based on a document's flattened field values.
func (m *IndexMapping) InferAndUpdate(doc map[string]any) {
	if m == nil || doc == nil {
		return
	}
	if m.Properties == nil {
		m.Properties = make(map[string]*FieldMapping)
	}
	inferObject(m.Properties, doc)
}

func inferObject(props map[string]*FieldMapping, obj map[string]any) {
	for k, v := range obj {
		inferValue(props, k, v)
	}
}

func inferValue(props map[string]*FieldMapping, key string, v any) {
	if v == nil {
		return
	}
	switch val := v.(type) {
	case map[string]any:
		fm, exists := props[key]
		if !exists {
			fm = &FieldMapping{Properties: make(map[string]*FieldMapping)}
			props[key] = fm
		}
		if fm.Properties == nil {
			fm.Properties = make(map[string]*FieldMapping)
		}
		inferObject(fm.Properties, val)
	case []any:
		for _, elem := range val {
			inferValue(props, key, elem)
		}
	case bool:
		if _, exists := props[key]; !exists {
			props[key] = &FieldMapping{Type: "boolean"}
		}
	case float64:
		if existing, exists := props[key]; !exists {
			if math.Trunc(val) == val && val >= math.MinInt64 && val <= math.MaxInt64 {
				props[key] = &FieldMapping{Type: "long"}
			} else {
				props[key] = &FieldMapping{Type: "double"}
			}
		} else if existing.Type == "long" && math.Trunc(val) != val {
			existing.Type = "double"
		}
	case json.Number:
		if existing, exists := props[key]; !exists {
			s := val.String()
			if strings.ContainsAny(s, ".eE") {
				props[key] = &FieldMapping{Type: "double"}
			} else {
				props[key] = &FieldMapping{Type: "long"}
			}
		} else if existing.Type == "long" && strings.ContainsAny(val.String(), ".eE") {
			existing.Type = "double"
		}
	case int:
		if _, exists := props[key]; !exists {
			props[key] = &FieldMapping{Type: "long"}
		}
	case int64:
		if _, exists := props[key]; !exists {
			props[key] = &FieldMapping{Type: "long"}
		}
	case string:
		if _, exists := props[key]; !exists {
			if _, ok := parseDateValue(val); ok {
				props[key] = &FieldMapping{Type: "date"}
			} else {
				props[key] = &FieldMapping{
					Type: "text",
					Fields: map[string]*FieldMapping{
						"keyword": {
							Type:        "keyword",
							IgnoreAbove: 256,
						},
					},
				}
			}
		}
	}
}

// flattenDocument flattens nested maps and arrays into dotted field paths -> slice of scalar values.
func flattenDocument(doc map[string]any) map[string][]any {
	out := make(map[string][]any, len(doc))
	var walk func(prefix string, v any)
	walk = func(prefix string, v any) {
		if v == nil {
			return
		}
		switch val := v.(type) {
		case map[string]any:
			for k, sub := range val {
				next := k
				if prefix != "" {
					next = prefix + "." + k
				}
				walk(next, sub)
			}
		case []any:
			for _, elem := range val {
				walk(prefix, elem)
			}
		default:
			if prefix != "" {
				out[prefix] = append(out[prefix], normalizeScalar(val))
			}
		}
	}
	walk("", doc)
	return out
}

func normalizeScalar(v any) any {
	switch n := v.(type) {
	case json.Number:
		if !strings.ContainsAny(n.String(), ".eE") {
			if iv, err := n.Int64(); err == nil {
				return iv
			}
		}
		if fv, err := n.Float64(); err == nil {
			return fv
		}
		return n.String()
	case int:
		return int64(n)
	case float64:
		if math.Trunc(n) == n && n >= math.MinInt64 && n <= math.MaxInt64 {
			return int64(n)
		}
		return n
	default:
		return v
	}
}

var dateLayouts = []string{
	time.RFC3339Nano,
	time.RFC3339,
	"2006-01-02T15:04:05.999999999",
	"2006-01-02T15:04:05",
	"2006-01-02 15:04:05",
	"2006-01-02",
}

// parseDateValue attempts to parse an ISO-8601 / RFC3339 date string.
func parseDateValue(s string) (time.Time, bool) {
	if len(s) < 10 || len(s) > 40 {
		return time.Time{}, false
	}
	// Fast pre-check: YYYY-MM-DD starts with 4 digits and '-' at index 4 and 7.
	if s[4] != '-' || s[7] != '-' {
		return time.Time{}, false
	}
	for _, idx := range []int{0, 1, 2, 3, 5, 6, 8, 9} {
		if s[idx] < '0' || s[idx] > '9' {
			return time.Time{}, false
		}
	}
	for _, layout := range dateLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

// parseDateMath parses either an ISO date string, epoch millis, or ES date math like
// "now", "now-7d", "now+1M/d", "2026-03-01T00:00:00Z||+7d/d".
func parseDateMath(v any) (time.Time, bool) {
	switch val := v.(type) {
	case float64:
		return time.UnixMilli(int64(val)).UTC(), true
	case int64:
		return time.UnixMilli(val).UTC(), true
	case int:
		return time.UnixMilli(int64(val)).UTC(), true
	case json.Number:
		if iv, err := val.Int64(); err == nil {
			return time.UnixMilli(iv).UTC(), true
		}
	case string:
		s := strings.TrimSpace(val)
		if s == "" {
			return time.Time{}, false
		}
		if strings.HasPrefix(s, "now") {
			base := time.Now().UTC()
			rest := s[3:]
			if rest == "" {
				return base, true
			}
			return applyDateMathExpr(base, rest)
		}
		if sep := strings.Index(s, "||"); sep >= 0 {
			base, ok := parseDateValue(strings.TrimSpace(s[:sep]))
			if !ok {
				return time.Time{}, false
			}
			rest := strings.TrimSpace(s[sep+2:])
			if rest == "" {
				return base, true
			}
			return applyDateMathExpr(base, rest)
		}
		return parseDateValue(s)
	}
	return time.Time{}, false
}

func applyDateMathExpr(base time.Time, expr string) (time.Time, bool) {
	t := base.UTC()
	i := 0
	n := len(expr)
	for i < n {
		op := expr[i]
		i++
		switch op {
		case '+', '-':
			numStart := i
			for i < n && expr[i] >= '0' && expr[i] <= '9' {
				i++
			}
			num := 1
			if i > numStart {
				parsed, err := strconv.Atoi(expr[numStart:i])
				if err != nil {
					return time.Time{}, false
				}
				num = parsed
			}
			if i >= n {
				return time.Time{}, false
			}
			unit := expr[i]
			i++
			sign := 1
			if op == '-' {
				sign = -1
			}
			switch unit {
			case 's':
				t = t.Add(time.Duration(sign*num) * time.Second)
			case 'm':
				t = t.Add(time.Duration(sign*num) * time.Minute)
			case 'h':
				t = t.Add(time.Duration(sign*num) * time.Hour)
			case 'd':
				t = t.Add(time.Duration(sign*num) * 24 * time.Hour)
			case 'w':
				t = t.Add(time.Duration(sign*num) * 7 * 24 * time.Hour)
			case 'M':
				t = t.AddDate(0, sign*num, 0)
			case 'y':
				t = t.AddDate(sign*num, 0, 0)
			default:
				return time.Time{}, false
			}
		case '/':
			if i >= n {
				return time.Time{}, false
			}
			unit := expr[i]
			i++
			switch unit {
			case 's':
				t = t.Truncate(time.Second)
			case 'm':
				t = t.Truncate(time.Minute)
			case 'h':
				t = t.Truncate(time.Hour)
			case 'd':
				t = time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
			case 'w':
				daysSinceMon := (int(t.Weekday()) + 6) % 7
				t = time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, -daysSinceMon)
			case 'M':
				t = time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
			case 'y':
				t = time.Date(t.Year(), time.January, 1, 0, 0, 0, 0, time.UTC)
			default:
				return time.Time{}, false
			}
		default:
			return time.Time{}, false
		}
	}
	return t, true
}

func toFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case int32:
		return float64(n), true
	case uint64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f, err == nil
	}
	return 0, false
}

func scalarToString(v any) string {
	switch s := v.(type) {
	case string:
		return s
	case bool:
		if s {
			return "true"
		}
		return "false"
	case int64:
		return strconv.FormatInt(s, 10)
	case int:
		return strconv.Itoa(s)
	case float64:
		return strconv.FormatFloat(s, 'f', -1, 64)
	case json.Number:
		return s.String()
	default:
		b, _ := json.Marshal(v)
		return string(b)
	}
}
