package profile

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

type yamlLine struct {
	indent int
	text   string
	num    int
}

// ParseYAMLToMap parses a JSON object or a focused YAML subset (mappings, nested
// mappings, block/inline sequences, quoted strings, numbers, bools, null, comments)
// into a map[string]any without external dependencies.
func ParseYAMLToMap(data []byte) (map[string]any, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return map[string]any{}, nil
	}
	if trimmed[0] == '{' {
		var out map[string]any
		if err := json.Unmarshal(trimmed, &out); err != nil {
			return nil, fmt.Errorf("parse JSON manifest: %w", err)
		}
		if out == nil {
			out = map[string]any{}
		}
		return out, nil
	}

	rawLines := strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n")
	lines := make([]yamlLine, 0, len(rawLines))
	for i, raw := range rawLines {
		stripped := stripYAMLComment(raw)
		if strings.TrimSpace(stripped) == "" {
			continue
		}
		indent := 0
		for indent < len(stripped) {
			if stripped[indent] == ' ' {
				indent++
				continue
			}
			if stripped[indent] == '\t' {
				return nil, fmt.Errorf("line %d: tabs are not supported for YAML indentation", i+1)
			}
			break
		}
		lines = append(lines, yamlLine{
			indent: indent,
			text:   strings.TrimSpace(stripped[indent:]),
			num:    i + 1,
		})
	}
	if len(lines) == 0 {
		return map[string]any{}, nil
	}

	val, next, err := parseYAMLBlock(lines, 0, lines[0].indent)
	if err != nil {
		return nil, err
	}
	if next < len(lines) {
		return nil, fmt.Errorf("line %d: unexpected trailing YAML content %q", lines[next].num, lines[next].text)
	}
	m, ok := val.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("manifest root must be a mapping object")
	}
	return m, nil
}

func parseYAMLBlock(lines []yamlLine, idx, baseIndent int) (any, int, error) {
	if idx >= len(lines) {
		return nil, idx, nil
	}
	if isYAMLSeqLine(lines[idx].text) {
		return parseYAMLSeq(lines, idx, baseIndent)
	}
	return parseYAMLMap(lines, idx, baseIndent)
}

func parseYAMLMap(lines []yamlLine, idx, baseIndent int) (map[string]any, int, error) {
	out := make(map[string]any)
	for idx < len(lines) {
		ln := lines[idx]
		if ln.indent < baseIndent {
			break
		}
		if ln.indent > baseIndent {
			return nil, idx, fmt.Errorf("line %d: unexpected indentation %d (expected %d)", ln.num, ln.indent, baseIndent)
		}
		if isYAMLSeqLine(ln.text) {
			break
		}
		key, rest, ok := splitYAMLKeyValue(ln.text)
		if !ok {
			return nil, idx, fmt.Errorf("line %d: expected 'key: value', got %q", ln.num, ln.text)
		}
		idx++
		if rest == "" {
			if idx < len(lines) && lines[idx].indent > baseIndent {
				child, nextIdx, err := parseYAMLBlock(lines, idx, lines[idx].indent)
				if err != nil {
					return nil, idx, err
				}
				out[key] = child
				idx = nextIdx
			} else if idx < len(lines) && lines[idx].indent == baseIndent && isYAMLSeqLine(lines[idx].text) {
				child, nextIdx, err := parseYAMLSeq(lines, idx, baseIndent)
				if err != nil {
					return nil, idx, err
				}
				out[key] = child
				idx = nextIdx
			} else {
				out[key] = nil
			}
			continue
		}
		val, err := parseYAMLScalarOrInline(rest, ln.num)
		if err != nil {
			return nil, idx, err
		}
		out[key] = val
	}
	return out, idx, nil
}

func parseYAMLSeq(lines []yamlLine, idx, baseIndent int) ([]any, int, error) {
	var out []any
	for idx < len(lines) {
		ln := lines[idx]
		if ln.indent < baseIndent {
			break
		}
		if ln.indent > baseIndent {
			return nil, idx, fmt.Errorf("line %d: unexpected sequence indentation %d (expected %d)", ln.num, ln.indent, baseIndent)
		}
		if !isYAMLSeqLine(ln.text) {
			break
		}
		itemText := strings.TrimSpace(ln.text[1:])
		idx++
		if itemText == "" {
			if idx < len(lines) && lines[idx].indent > baseIndent {
				child, nextIdx, err := parseYAMLBlock(lines, idx, lines[idx].indent)
				if err != nil {
					return nil, idx, err
				}
				out = append(out, child)
				idx = nextIdx
			} else {
				out = append(out, nil)
			}
			continue
		}
		val, err := parseYAMLScalarOrInline(itemText, ln.num)
		if err != nil {
			return nil, idx, err
		}
		out = append(out, val)
	}
	return out, idx, nil
}

func isYAMLSeqLine(s string) bool {
	return s == "-" || strings.HasPrefix(s, "- ")
}

func splitYAMLKeyValue(text string) (key, rest string, ok bool) {
	inSingle, inDouble, escaped := false, false, false
	for i := 0; i < len(text); i++ {
		c := text[i]
		if escaped {
			escaped = false
			continue
		}
		if inDouble && c == '\\' {
			escaped = true
			continue
		}
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if c == ':' && !inSingle && !inDouble {
			if i+1 == len(text) || text[i+1] == ' ' || text[i+1] == '\t' {
				rawKey := strings.TrimSpace(text[:i])
				key = unquoteYAMLString(rawKey)
				rest = strings.TrimSpace(text[i+1:])
				return key, rest, key != ""
			}
		}
	}
	return "", "", false
}

func parseYAMLScalarOrInline(s string, lineNum int) (any, error) {
	s = strings.TrimSpace(s)
	if s == "{}" {
		return map[string]any{}, nil
	}
	if s == "[]" {
		return []any{}, nil
	}
	if strings.HasPrefix(s, "[") && strings.HasSuffix(s, "]") {
		return parseInlineSeq(s[1:len(s)-1], lineNum)
	}
	if strings.HasPrefix(s, "{") && strings.HasSuffix(s, "}") {
		var m map[string]any
		if err := json.Unmarshal([]byte(s), &m); err == nil {
			return m, nil
		}
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		if unq, err := strconv.Unquote(s); err == nil {
			return unq, nil
		}
		return s[1 : len(s)-1], nil
	}
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		return strings.ReplaceAll(s[1:len(s)-1], "''", "'"), nil
	}
	switch strings.ToLower(s) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	case "null", "~":
		return nil, nil
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n, nil
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil && !strings.EqualFold(s, "nan") && !strings.EqualFold(s, "inf") && !strings.EqualFold(s, "+inf") && !strings.EqualFold(s, "-inf") {
		return f, nil
	}
	return s, nil
}

func parseInlineSeq(inner string, lineNum int) ([]any, error) {
	var parts []string
	var cur strings.Builder
	inSingle, inDouble, escaped := false, false, false
	for i := 0; i < len(inner); i++ {
		c := inner[i]
		if escaped {
			cur.WriteByte(c)
			escaped = false
			continue
		}
		if inDouble && c == '\\' {
			cur.WriteByte(c)
			escaped = true
			continue
		}
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			cur.WriteByte(c)
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			cur.WriteByte(c)
			continue
		}
		if c == ',' && !inSingle && !inDouble {
			parts = append(parts, cur.String())
			cur.Reset()
			continue
		}
		cur.WriteByte(c)
	}
	if cur.Len() > 0 {
		parts = append(parts, cur.String())
	}
	out := make([]any, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			continue
		}
		v, err := parseYAMLScalarOrInline(trimmed, lineNum)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

func stripYAMLComment(raw string) string {
	inSingle, inDouble, escaped := false, false, false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if escaped {
			escaped = false
			continue
		}
		if inDouble && c == '\\' {
			escaped = true
			continue
		}
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if c == '#' && !inSingle && !inDouble {
			if i == 0 || raw[i-1] == ' ' || raw[i-1] == '\t' {
				return raw[:i]
			}
		}
	}
	return raw
}

func unquoteYAMLString(s string) string {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		if unq, err := strconv.Unquote(s); err == nil {
			return unq
		}
		return s[1 : len(s)-1]
	}
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		return strings.ReplaceAll(s[1:len(s)-1], "''", "'")
	}
	return s
}
