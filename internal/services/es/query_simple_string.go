package es

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// --- simple_query_string ---

type sqsTokenKind uint8

const (
	sqsTokTerm sqsTokenKind = iota
	sqsTokPhrase
	sqsTokPrefix
	sqsTokOr
	sqsTokAnd
	sqsTokLParen
	sqsTokRParen
)

type sqsToken struct {
	kind      sqsTokenKind
	text      string
	unaryPlus bool
	unaryNot  bool
}

func tokenizeSimpleQueryString(input string) []sqsToken {
	var tokens []sqsToken
	i := 0
	n := len(input)

	peekIsOpBreak := func(pos int) bool {
		if pos >= n {
			return true
		}
		r, _ := utf8.DecodeRuneInString(input[pos:])
		return unicode.IsSpace(r) || r == '|' || r == ')'
	}

	for i < n {
		// Skip whitespace (decoding full UTF-8 runes so CJK continuation bytes like 0xA0/0x85 are never corrupted).
		for i < n {
			r, sz := utf8.DecodeRuneInString(input[i:])
			if !unicode.IsSpace(r) {
				break
			}
			i += sz
		}
		if i >= n {
			break
		}

		ch := input[i]
		if ch == '|' {
			tokens = append(tokens, sqsToken{kind: sqsTokOr})
			i++
			continue
		}
		if ch == ')' {
			tokens = append(tokens, sqsToken{kind: sqsTokRParen})
			i++
			continue
		}
		if ch == '(' {
			tokens = append(tokens, sqsToken{kind: sqsTokLParen})
			i++
			continue
		}

		// Check standalone binary '+' vs unary prefix '+' / '-'
		unaryPlus := false
		unaryNot := false
		if ch == '+' {
			if peekIsOpBreak(i + 1) {
				tokens = append(tokens, sqsToken{kind: sqsTokAnd})
				i++
				continue
			}
			unaryPlus = true
			i++
		} else if ch == '-' {
			if peekIsOpBreak(i + 1) {
				// Standalone '-' is ignored in simple_query_string.
				i++
				continue
			}
			unaryNot = true
			i++
		}

		if i >= n {
			break
		}

		// Group with optional prefix modifier: +( ... ) or -( ... )
		if input[i] == '(' {
			tokens = append(tokens, sqsToken{kind: sqsTokLParen, unaryPlus: unaryPlus, unaryNot: unaryNot})
			i++
			continue
		}

		// Quoted phrase: "..."
		if input[i] == '"' {
			i++
			start := i
			for i < n && input[i] != '"' {
				i++
			}
			phrase := input[start:i]
			if i < n && input[i] == '"' {
				i++
			}
			if strings.TrimSpace(phrase) != "" {
				tokens = append(tokens, sqsToken{
					kind:      sqsTokPhrase,
					text:      phrase,
					unaryPlus: unaryPlus,
					unaryNot:  unaryNot,
				})
			}
			continue
		}

		// Word or prefix* (decoding full UTF-8 runes).
		start := i
		for i < n {
			r, sz := utf8.DecodeRuneInString(input[i:])
			if unicode.IsSpace(r) || r == '|' || r == '(' || r == ')' || r == '"' {
				break
			}
			i += sz
		}
		word := input[start:i]
		if word == "" {
			continue
		}
		if strings.HasSuffix(word, "*") && len(word) > 1 {
			pfx := strings.TrimRight(word, "*")
			if pfx != "" {
				tokens = append(tokens, sqsToken{
					kind:      sqsTokPrefix,
					text:      pfx,
					unaryPlus: unaryPlus,
					unaryNot:  unaryNot,
				})
				continue
			}
		}
		tokens = append(tokens, sqsToken{
			kind:      sqsTokTerm,
			text:      word,
			unaryPlus: unaryPlus,
			unaryNot:  unaryNot,
		})
	}
	return tokens
}

func resolveAllSearchableFieldsLocked(idx *Index, rawFields []string) []fieldBoost {
	if len(rawFields) > 0 {
		return resolveFieldPatterns(idx, rawFields)
	}
	seen := make(map[string]struct{}, len(idx.inverted)+len(idx.keywordIndex))
	var out []fieldBoost
	for f := range idx.inverted {
		seen[f] = struct{}{}
		out = append(out, fieldBoost{field: f, boost: 1.0})
	}
	for f := range idx.keywordIndex {
		if _, ok := seen[f]; !ok {
			seen[f] = struct{}{}
			out = append(out, fieldBoost{field: f, boost: 1.0})
		}
	}
	return out
}

func parseSimpleQueryStringToDSL(input string, rawFields []string, prefixFields []fieldBoost, defaultOp string) map[string]any {
	tokens := tokenizeSimpleQueryString(input)
	if len(tokens) == 0 {
		return map[string]any{"match_all": map[string]any{}}
	}

	buildAtom := func(tok sqsToken) map[string]any {
		switch tok.kind {
		case sqsTokPhrase:
			mm := map[string]any{"query": tok.text, "type": "phrase"}
			if len(rawFields) > 0 {
				fs := make([]any, len(rawFields))
				for i, f := range rawFields {
					fs[i] = f
				}
				mm["fields"] = fs
			}
			return map[string]any{"multi_match": mm}

		case sqsTokPrefix:
			if len(prefixFields) == 0 {
				return map[string]any{"match_none": map[string]any{}}
			}
			if len(prefixFields) == 1 {
				fb := prefixFields[0]
				return map[string]any{
					"prefix": map[string]any{
						fb.field: map[string]any{"value": tok.text, "case_insensitive": true, "boost": fb.boost},
					},
				}
			}
			shoulds := make([]any, 0, len(prefixFields))
			for _, fb := range prefixFields {
				shoulds = append(shoulds, map[string]any{
					"prefix": map[string]any{
						fb.field: map[string]any{"value": tok.text, "case_insensitive": true, "boost": fb.boost},
					},
				})
			}
			return map[string]any{"bool": map[string]any{"should": shoulds}}

		default:
			if tok.text == "*" {
				return map[string]any{"match_all": map[string]any{}}
			}
			mm := map[string]any{"query": tok.text}
			if len(rawFields) > 0 {
				fs := make([]any, len(rawFields))
				for i, f := range rawFields {
					fs[i] = f
				}
				mm["fields"] = fs
			}
			return map[string]any{"multi_match": mm}
		}
	}

	type sqsItem struct {
		clause    map[string]any
		unaryPlus bool
		unaryNot  bool
		andBefore bool // preceded by standalone binary '+'
	}

	buildAndBranch := func(items []sqsItem) map[string]any {
		if len(items) == 0 {
			return nil
		}

		// Group consecutive binary-'+' linked positive items into AND conjunctions so
		// `a + b c` (default OR) becomes `(a AND b) OR c`, and `a + b` becomes `a AND b`.
		var must []any
		var should []any
		var mustNot []any

		for i := 0; i < len(items); {
			it := items[i]
			if it.unaryNot {
				mustNot = append(mustNot, it.clause)
				i++
				continue
			}

			// Collect any binary-'+' chain starting at i (e.g. a + b + c).
			if i+1 < len(items) && items[i+1].andBefore && !items[i+1].unaryNot {
				conj := []any{it.clause}
				hasUnaryPlus := it.unaryPlus
				j := i + 1
				for j < len(items) && items[j].andBefore && !items[j].unaryNot {
					conj = append(conj, items[j].clause)
					if items[j].unaryPlus {
						hasUnaryPlus = true
					}
					j++
				}
				conjClause := map[string]any{"bool": map[string]any{"must": conj}}
				if hasUnaryPlus || defaultOp == "AND" {
					must = append(must, conjClause)
				} else {
					should = append(should, conjClause)
				}
				i = j
				continue
			}

			if it.unaryPlus || defaultOp == "AND" {
				must = append(must, it.clause)
			} else {
				should = append(should, it.clause)
			}
			i++
		}

		if len(must) == 0 && len(should) == 0 && len(mustNot) == 0 {
			return nil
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

	pos := 0
	var parseGroup func(stopAtRParen bool) map[string]any
	parseGroup = func(stopAtRParen bool) map[string]any {
		// Split on lowest-precedence '|' (OR) into AND-branches.
		var branches [][]sqsItem
		var curBranch []sqsItem
		pendingAnd := false

		for pos < len(tokens) {
			tok := tokens[pos]
			if tok.kind == sqsTokRParen {
				pos++
				if stopAtRParen {
					break
				}
				continue
			}
			if tok.kind == sqsTokOr {
				pos++
				if len(curBranch) > 0 {
					branches = append(branches, curBranch)
					curBranch = nil
				}
				pendingAnd = false
				continue
			}
			if tok.kind == sqsTokAnd {
				pos++
				if len(curBranch) > 0 {
					pendingAnd = true
				}
				continue
			}

			var clause map[string]any
			unaryPlus := tok.unaryPlus
			unaryNot := tok.unaryNot
			if tok.kind == sqsTokLParen {
				pos++
				clause = parseGroup(true)
			} else {
				pos++
				clause = buildAtom(tok)
			}
			if clause == nil {
				pendingAnd = false
				continue
			}
			curBranch = append(curBranch, sqsItem{
				clause:    clause,
				unaryPlus: unaryPlus,
				unaryNot:  unaryNot,
				andBefore: pendingAnd,
			})
			pendingAnd = false
		}
		if len(curBranch) > 0 {
			branches = append(branches, curBranch)
		}

		branchClauses := make([]any, 0, len(branches))
		for _, br := range branches {
			if cl := buildAndBranch(br); cl != nil {
				branchClauses = append(branchClauses, cl)
			}
		}
		if len(branchClauses) == 0 {
			return nil
		}
		if len(branchClauses) == 1 {
			return branchClauses[0].(map[string]any)
		}
		return map[string]any{"bool": map[string]any{"should": branchClauses}}
	}

	res := parseGroup(false)
	if res == nil {
		return map[string]any{"match_all": map[string]any{}}
	}
	return res
}

func evalSimpleQueryStringLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("parsing_exception: simple_query_string must be an object")
	}
	qStr, _ := body["query"].(string)
	qStr = strings.TrimSpace(qStr)
	if qStr == "" {
		return make(scoredSet), nil
	}
	if qStr == "*" {
		return evalMatchAllLocked(idx, 1.0), nil
	}

	rawFields := toStringSlice(body["fields"])
	defaultOp := "OR"
	if op, ok := body["default_operator"].(string); ok && strings.EqualFold(op, "AND") {
		defaultOp = "AND"
	}
	boost := 1.0
	if b, ok := toFloat64(body["boost"]); ok {
		boost = b
	}

	prefixFields := resolveAllSearchableFieldsLocked(idx, rawFields)
	built := parseSimpleQueryStringToDSL(qStr, rawFields, prefixFields, defaultOp)
	res, err := evalQueryLocked(idx, built)
	if err != nil {
		return nil, err
	}
	if boost != 1.0 {
		for docID, sc := range res {
			res[docID] = sc * boost
		}
	}
	return res, nil
}
