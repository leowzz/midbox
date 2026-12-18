package es

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

// evalQueryStringLocked parses Lucene-style query_string expressions (and ?q= URL parameter).
func evalQueryStringLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("query_string must be an object")
	}
	qStr, _ := body["query"].(string)
	qStr = strings.TrimSpace(qStr)
	if qStr == "" || qStr == "*" || qStr == "*:*" {
		return evalMatchAllLocked(idx, 1.0), nil
	}

	defaultField, _ := body["default_field"].(string)
	var fields []string
	if fl, ok := body["fields"].([]any); ok {
		for _, item := range fl {
			if s, ok2 := item.(string); ok2 {
				fields = append(fields, s)
			}
		}
	}
	if len(fields) == 0 && defaultField != "" && defaultField != "*" {
		fields = []string{defaultField}
	}
	defaultOp := "OR"
	if op, ok := body["default_operator"].(string); ok && strings.EqualFold(op, "AND") {
		defaultOp = "AND"
	}

	built := parseQueryStringToDSL(qStr, fields, defaultOp)
	return evalQueryLocked(idx, built)
}

// parseQueryStringToDSL translates a Lucene query string into an equivalent ES Query DSL map.
func parseQueryStringToDSL(input string, defaultFields []string, defaultOp string) map[string]any {
	tokens := tokenizeQueryString(input)
	if len(tokens) == 0 {
		return map[string]any{"match_all": map[string]any{}}
	}

	var must []any
	var should []any
	var mustNot []any

	nextOp := defaultOp
	negateNext := false
	requireNext := false
	prevMustFromDefault := false

	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		if tok == "AND" {
			nextOp = "AND"
			prevMustFromDefault = false
			continue
		}
		if tok == "OR" {
			nextOp = "OR"
			// With default_operator=AND, `a OR b` must demote `a` from must -> should so either matches.
			if prevMustFromDefault && len(must) > 0 {
				should = append(should, must[len(must)-1])
				must = must[:len(must)-1]
				prevMustFromDefault = false
			}
			continue
		}
		if tok == "NOT" {
			negateNext = true
			prevMustFromDefault = false
			continue
		}

		prefix := byte(0)
		if len(tok) > 1 && (tok[0] == '+' || tok[0] == '-') {
			prefix = tok[0]
			tok = tok[1:]
		}

		clause := buildQueryStringClause(tok, defaultFields)
		if negateNext || prefix == '-' {
			mustNot = append(mustNot, clause)
			negateNext = false
			prevMustFromDefault = false
		} else if requireNext || prefix == '+' || nextOp == "AND" {
			// If previous clause was put into should and we just saw AND, promote it to must.
			if nextOp == "AND" && len(should) > 0 && len(must) == 0 {
				must = append(must, should[len(should)-1])
				should = should[:len(should)-1]
			}
			must = append(must, clause)
			prevMustFromDefault = !requireNext && prefix != '+' && defaultOp == "AND"
			requireNext = false
		} else {
			should = append(should, clause)
			prevMustFromDefault = false
		}
		nextOp = defaultOp
	}

	if len(must) == 1 && len(should) == 0 && len(mustNot) == 0 {
		return must[0].(map[string]any)
	}
	if len(should) == 1 && len(must) == 0 && len(mustNot) == 0 {
		return should[0].(map[string]any)
	}

	boolMap := make(map[string]any)
	if len(must) > 0 {
		boolMap["must"] = must
	}
	if len(should) > 0 {
		boolMap["should"] = should
	}
	if len(mustNot) > 0 {
		boolMap["must_not"] = mustNot
	}
	return map[string]any{"bool": boolMap}
}

func buildQueryStringClause(tok string, defaultFields []string) map[string]any {
	if tok == "*" || tok == "*:*" {
		return map[string]any{"match_all": map[string]any{}}
	}

	// Check field:value syntax (only if colon isn't inside quotes).
	if colon := strings.IndexByte(tok, ':'); colon > 0 && tok[0] != '"' {
		field := tok[:colon]
		val := tok[colon+1:]

		// Range syntax: [a TO b] or {a TO b}
		if len(val) >= 2 && (val[0] == '[' || val[0] == '{') && (val[len(val)-1] == ']' || val[len(val)-1] == '}') {
			incLow := val[0] == '['
			incHigh := val[len(val)-1] == ']'
			inner := strings.TrimSpace(val[1 : len(val)-1])
			parts := strings.Split(inner, " TO ")
			if len(parts) == 2 {
				cond := make(map[string]any)
				lo := strings.TrimSpace(parts[0])
				hi := strings.TrimSpace(parts[1])
				if lo != "*" && lo != "" {
					if incLow {
						cond["gte"] = parseAutoScalar(lo)
					} else {
						cond["gt"] = parseAutoScalar(lo)
					}
				}
				if hi != "*" && hi != "" {
					if incHigh {
						cond["lte"] = parseAutoScalar(hi)
					} else {
						cond["lt"] = parseAutoScalar(hi)
					}
				}
				return map[string]any{"range": map[string]any{field: cond}}
			}
		}

		// Comparison syntax: >=, <=, >, <
		for _, op := range []struct {
			pfx string
			key string
		}{
			{">=", "gte"}, {"<=", "lte"}, {">", "gt"}, {"<", "lt"},
		} {
			if strings.HasPrefix(val, op.pfx) {
				v := strings.TrimPrefix(val, op.pfx)
				return map[string]any{"range": map[string]any{field: map[string]any{op.key: parseAutoScalar(v)}}}
			}
		}

		if len(val) >= 2 && val[0] == '"' && val[len(val)-1] == '"' {
			phrase := val[1 : len(val)-1]
			return map[string]any{"match_phrase": map[string]any{field: phrase}}
		}
		if strings.ContainsAny(val, "*?") {
			return map[string]any{"wildcard": map[string]any{field: map[string]any{"value": val, "case_insensitive": true}}}
		}
		return map[string]any{"match": map[string]any{field: val}}
	}

	// Bare phrase
	if len(tok) >= 2 && tok[0] == '"' && tok[len(tok)-1] == '"' {
		phrase := tok[1 : len(tok)-1]
		mm := map[string]any{"query": phrase, "type": "phrase"}
		if len(defaultFields) > 0 {
			fs := make([]any, len(defaultFields))
			for i, f := range defaultFields {
				fs[i] = f
			}
			mm["fields"] = fs
		}
		return map[string]any{"multi_match": mm}
	}

	mm := map[string]any{"query": tok}
	if len(defaultFields) > 0 {
		fs := make([]any, len(defaultFields))
		for i, f := range defaultFields {
			fs[i] = f
		}
		mm["fields"] = fs
	}
	return map[string]any{"multi_match": mm}
}

func parseAutoScalar(s string) any {
	s = strings.Trim(s, `"`)
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return f
	}
	return s
}

func tokenizeQueryString(input string) []string {
	var tokens []string
	var cur strings.Builder
	inQuote := false
	bracketDepth := 0

	flush := func() {
		if cur.Len() > 0 {
			tokens = append(tokens, cur.String())
			cur.Reset()
		}
	}

	for i := 0; i < len(input); i++ {
		ch := input[i]
		if ch == '"' {
			inQuote = !inQuote
			cur.WriteByte(ch)
			continue
		}
		if !inQuote {
			if ch == '[' || ch == '{' {
				bracketDepth++
				cur.WriteByte(ch)
				continue
			}
			if ch == ']' || ch == '}' {
				if bracketDepth > 0 {
					bracketDepth--
				}
				cur.WriteByte(ch)
				continue
			}
			if bracketDepth == 0 && (ch == '(' || ch == ')') {
				flush()
				continue
			}
			if bracketDepth == 0 && unicode.IsSpace(rune(ch)) {
				flush()
				continue
			}
		}
		cur.WriteByte(ch)
	}
	flush()
	return tokens
}
