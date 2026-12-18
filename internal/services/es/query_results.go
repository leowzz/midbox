package es

import (
	"sort"
	"strings"
)

// --- Sorting ---

type sortSpec struct {
	field     string
	baseField string
	desc      bool
	missing   string // _last | _first
}

func parseSortSpecs(raw any) []sortSpec {
	if raw == nil {
		return []sortSpec{{field: "_score", baseField: "_score", desc: true, missing: "_last"}}
	}
	var items []any
	switch v := raw.(type) {
	case []any:
		items = v
	default:
		items = []any{v}
	}
	specs := make([]sortSpec, 0, len(items))
	for _, it := range items {
		switch s := it.(type) {
		case string:
			desc := s == "_score"
			specs = append(specs, sortSpec{field: s, baseField: strings.TrimSuffix(s, ".keyword"), desc: desc, missing: "_last"})
		case map[string]any:
			for field, cfg := range s {
				sp := sortSpec{field: field, baseField: strings.TrimSuffix(field, ".keyword"), desc: field == "_score", missing: "_last"}
				switch c := cfg.(type) {
				case string:
					sp.desc = strings.EqualFold(c, "desc")
				case map[string]any:
					if ord, ok := c["order"].(string); ok {
						sp.desc = strings.EqualFold(ord, "desc")
					}
					if miss, ok := c["missing"].(string); ok {
						sp.missing = miss
					}
				}
				specs = append(specs, sp)
			}
		}
	}
	if len(specs) == 0 {
		return []sortSpec{{field: "_score", baseField: "_score", desc: true, missing: "_last"}}
	}
	return specs
}

func sortMatches(matches []matchedDoc, specs []sortSpec) {
	sort.SliceStable(matches, func(i, j int) bool {
		a, b := matches[i], matches[j]
		for _, sp := range specs {
			cmp := compareMatchField(a, b, sp)
			if cmp != 0 {
				return cmp < 0
			}
		}
		return a.doc.ID < b.doc.ID
	})
}

func compareMatchField(a, b matchedDoc, sp sortSpec) int {
	switch sp.field {
	case "_score":
		sa := roundScore(a.score)
		sb := roundScore(b.score)
		if sa != sb {
			if sp.desc {
				if sa > sb {
					return -1
				}
				return 1
			}
			if sa < sb {
				return -1
			}
			return 1
		}
		return 0
	case "_id":
		if a.doc.ID != b.doc.ID {
			if sp.desc {
				if a.doc.ID > b.doc.ID {
					return -1
				}
				return 1
			}
			if a.doc.ID < b.doc.ID {
				return -1
			}
			return 1
		}
		return 0
	case "_doc":
		if a.doc.InternalID != b.doc.InternalID {
			if sp.desc {
				if a.doc.InternalID > b.doc.InternalID {
					return -1
				}
				return 1
			}
			if a.doc.InternalID < b.doc.InternalID {
				return -1
			}
			return 1
		}
		return 0
	}

	va, oka := firstFieldValue(a.doc, sp.baseField)
	vb, okb := firstFieldValue(b.doc, sp.baseField)
	if !oka && !okb {
		return 0
	}
	if !oka {
		if sp.missing == "_first" {
			return -1
		}
		return 1
	}
	if !okb {
		if sp.missing == "_first" {
			return 1
		}
		return -1
	}

	cmp := compareScalars(va, vb)
	if sp.desc {
		return -cmp
	}
	return cmp
}

func firstFieldValue(doc *StoredDoc, field string) (any, bool) {
	vals := doc.Fields[field]
	if len(vals) == 0 {
		return nil, false
	}
	return vals[0], true
}

func extractSortDisplayValue(m matchedDoc, sp sortSpec) any {
	switch sp.field {
	case "_score":
		return roundScore(m.score)
	case "_id":
		return m.doc.ID
	case "_doc":
		return m.doc.InternalID
	}
	baseField := strings.TrimSuffix(sp.field, ".keyword")
	if v, ok := firstFieldValue(m.doc, baseField); ok {
		return v
	}
	return nil
}

// compareMatchToSearchAfter returns > 0 if m comes strictly after the given search_after sort values,
// 0 if equal, and < 0 if before, according to specs.
func compareMatchToSearchAfter(m matchedDoc, specs []sortSpec, after []any) int {
	for i, sp := range specs {
		target := after[i]
		var cmp int
		switch sp.field {
		case "_score":
			mv := roundScore(m.score)
			if tv, ok := toFloat64(target); ok {
				if mv < tv {
					cmp = -1
				} else if mv > tv {
					cmp = 1
				}
			} else {
				cmp = compareScalars(mv, target)
			}
			if sp.desc {
				cmp = -cmp
			}
		case "_id":
			cmp = strings.Compare(m.doc.ID, scalarToString(target))
			if sp.desc {
				cmp = -cmp
			}
		case "_doc":
			mv := float64(m.doc.InternalID)
			if tv, ok := toFloat64(target); ok {
				if mv < tv {
					cmp = -1
				} else if mv > tv {
					cmp = 1
				}
			} else {
				cmp = compareScalars(mv, target)
			}
			if sp.desc {
				cmp = -cmp
			}
		default:
			mv, hasVal := firstFieldValue(m.doc, sp.baseField)
			if !hasVal && target == nil {
				cmp = 0
			} else if !hasVal {
				if sp.missing == "_first" {
					cmp = -1
				} else {
					cmp = 1
				}
			} else if target == nil {
				if sp.missing == "_first" {
					cmp = 1
				} else {
					cmp = -1
				}
			} else {
				cmp = compareScalars(mv, target)
				if sp.desc {
					cmp = -cmp
				}
			}
		}
		if cmp != 0 {
			return cmp
		}
	}
	return 0
}

func compareScalars(a, b any) int {
	if fa, oka := toFloat64(a); oka {
		if fb, okb := toFloat64(b); okb {
			if fa < fb {
				return -1
			}
			if fa > fb {
				return 1
			}
			return 0
		}
	}
	if sa, oka := a.(string); oka {
		if sb, okb := b.(string); okb {
			if ta, doka := parseDateValue(sa); doka {
				if tb, dokb := parseDateValue(sb); dokb {
					if ta.Before(tb) {
						return -1
					}
					if ta.After(tb) {
						return 1
					}
					return 0
				}
			}
			return strings.Compare(sa, sb)
		}
	}
	return strings.Compare(scalarToString(a), scalarToString(b))
}

// --- _source filtering ---

func applySourceFilter(source map[string]any, filter any) (map[string]any, bool) {
	if filter == nil {
		return deepCloneMap(source), true
	}
	switch f := filter.(type) {
	case bool:
		if !f {
			return nil, false
		}
		return deepCloneMap(source), true
	case string:
		return filterSourceMap(source, []string{f}, nil), true
	case []any:
		inc := toStringSlice(f)
		return filterSourceMap(source, inc, nil), true
	case map[string]any:
		inc := toStringSlice(f["includes"])
		exc := toStringSlice(f["excludes"])
		return filterSourceMap(source, inc, exc), true
	}
	return deepCloneMap(source), true
}

func toStringSlice(v any) []string {
	if v == nil {
		return nil
	}
	switch s := v.(type) {
	case string:
		return []string{s}
	case []any:
		out := make([]string, 0, len(s))
		for _, it := range s {
			if str, ok := it.(string); ok {
				out = append(out, str)
			}
		}
		return out
	case []string:
		return s
	}
	return nil
}

func filterSourceMap(src map[string]any, includes, excludes []string) map[string]any {
	out := make(map[string]any)
	var walk func(prefix string, m map[string]any) map[string]any
	walk = func(prefix string, m map[string]any) map[string]any {
		res := make(map[string]any)
		for k, v := range m {
			full := k
			if prefix != "" {
				full = prefix + "." + k
			}
			if sub, ok := v.(map[string]any); ok {
				if matchesAnyGlob(excludes, full) {
					continue
				}
				child := walk(full, sub)
				if len(child) > 0 {
					res[k] = child
				}
				continue
			}
			if len(includes) > 0 && !matchesAnyGlob(includes, full) {
				continue
			}
			if len(excludes) > 0 && matchesAnyGlob(excludes, full) {
				continue
			}
			res[k] = deepCloneAny(v)
		}
		return res
	}
	out = walk("", src)
	return out
}

func matchesAnyGlob(patterns []string, path string) bool {
	for _, p := range patterns {
		if matchGlob(p, path) {
			return true
		}
		// Allow top-level object name include to match its children.
		if strings.HasPrefix(path, p+".") {
			return true
		}
	}
	return false
}

// --- Highlighting ---

type highlightConfig struct {
	preTag        string
	postTag       string
	fragmentSize  int
	numFragments  int
	fields        []string
	termsByField  map[string]map[string]struct{}
	wildcardTerms map[string]struct{}
}

func parseHighlightConfig(raw map[string]any, query map[string]any) *highlightConfig {
	cfg := &highlightConfig{
		preTag:        "<em>",
		postTag:       "</em>",
		fragmentSize:  150,
		numFragments:  5,
		termsByField:  make(map[string]map[string]struct{}),
		wildcardTerms: make(map[string]struct{}),
	}
	if pre := toStringSlice(raw["pre_tags"]); len(pre) > 0 {
		cfg.preTag = pre[0]
	}
	if post := toStringSlice(raw["post_tags"]); len(post) > 0 {
		cfg.postTag = post[0]
	}
	if fs, ok := toFloat64(raw["fragment_size"]); ok && fs > 0 {
		cfg.fragmentSize = int(fs)
	}
	if nf, ok := toFloat64(raw["number_of_fragments"]); ok && nf > 0 {
		cfg.numFragments = int(nf)
	}
	if fields, ok := raw["fields"].(map[string]any); ok {
		for f := range fields {
			cfg.fields = append(cfg.fields, f)
		}
		sort.Strings(cfg.fields)
	}
	collectQueryTerms(query, cfg.termsByField, cfg.wildcardTerms)
	return cfg
}

func collectQueryTerms(q map[string]any, byField map[string]map[string]struct{}, wild map[string]struct{}) {
	if len(q) == 0 {
		return
	}
	addTerms := func(field string, text string) {
		toks := AnalyzeQuery(text)
		for _, t := range toks {
			if field == "" || strings.ContainsAny(field, "*?") {
				wild[t.Term] = struct{}{}
			} else {
				if byField[field] == nil {
					byField[field] = make(map[string]struct{})
				}
				byField[field][t.Term] = struct{}{}
			}
		}
	}

	for qType, raw := range q {
		switch qType {
		case "match", "match_phrase":
			if obj, ok := raw.(map[string]any); ok {
				for f, v := range obj {
					if m, ok2 := v.(map[string]any); ok2 {
						addTerms(f, scalarToString(m["query"]))
					} else {
						addTerms(f, scalarToString(v))
					}
				}
			}
		case "multi_match":
			if obj, ok := raw.(map[string]any); ok {
				qs := scalarToString(obj["query"])
				fl := toStringSlice(obj["fields"])
				if len(fl) == 0 {
					addTerms("*", qs)
				} else {
					for _, spec := range fl {
						f := spec
						if caret := strings.IndexByte(f, '^'); caret >= 0 {
							f = f[:caret]
						}
						addTerms(f, qs)
					}
				}
			}
		case "term", "fuzzy":
			if obj, ok := raw.(map[string]any); ok {
				for f, v := range obj {
					if m, ok2 := v.(map[string]any); ok2 {
						addTerms(f, scalarToString(m["value"]))
					} else {
						addTerms(f, scalarToString(v))
					}
				}
			}
		case "query_string":
			if obj, ok := raw.(map[string]any); ok {
				qs, _ := obj["query"].(string)
				df, _ := obj["default_field"].(string)
				var fields []string
				if fl := toStringSlice(obj["fields"]); len(fl) > 0 {
					fields = fl
				} else if df != "" && df != "*" {
					fields = []string{df}
				}
				dsl := parseQueryStringToDSL(qs, fields, "OR")
				collectQueryTerms(dsl, byField, wild)
			}
		case "simple_query_string":
			if obj, ok := raw.(map[string]any); ok {
				qs, _ := obj["query"].(string)
				fields := toStringSlice(obj["fields"])
				toks := tokenizeSimpleQueryString(qs)
				for _, tok := range toks {
					if tok.unaryNot || tok.text == "" {
						continue
					}
					if len(fields) == 0 {
						addTerms("*", tok.text)
					} else {
						for _, spec := range fields {
							f := spec
							if caret := strings.IndexByte(f, '^'); caret >= 0 {
								f = f[:caret]
							}
							addTerms(f, tok.text)
						}
					}
				}
			}
		case "nested":
			if obj, ok := raw.(map[string]any); ok {
				if inner, ok2 := obj["query"].(map[string]any); ok2 {
					collectQueryTerms(inner, byField, wild)
				}
			}
		case "bool":
			if obj, ok := raw.(map[string]any); ok {
				for _, key := range []string{"must", "should", "filter"} {
					for _, cl := range parseClauseList(obj[key]) {
						collectQueryTerms(cl, byField, wild)
					}
				}
			}
		}
	}
}

type byteSpan struct {
	start int
	end   int
}

func buildHighlight(doc *StoredDoc, cfg *highlightConfig) map[string][]string {
	out := make(map[string][]string)

	targetFields := make([]string, 0)
	seenField := make(map[string]struct{})
	for _, spec := range cfg.fields {
		if strings.ContainsAny(spec, "*?") {
			for f := range doc.Fields {
				if matchGlob(spec, f) {
					if _, ok := seenField[f]; !ok {
						seenField[f] = struct{}{}
						targetFields = append(targetFields, f)
					}
				}
			}
		} else {
			if _, ok := seenField[spec]; !ok {
				seenField[spec] = struct{}{}
				targetFields = append(targetFields, spec)
			}
		}
	}

	for _, field := range targetFields {
		termSet := make(map[string]struct{})
		for t := range cfg.wildcardTerms {
			termSet[t] = struct{}{}
		}
		for t := range cfg.termsByField[field] {
			termSet[t] = struct{}{}
		}
		if len(termSet) == 0 {
			continue
		}

		var fragments []string
		for _, v := range doc.Fields[field] {
			str, ok := v.(string)
			if !ok || str == "" {
				continue
			}
			toks, _ := AnalyzeIndex(str)
			var spans []byteSpan
			for _, tok := range toks {
				if _, matched := termSet[tok.Term]; matched {
					spans = append(spans, byteSpan{start: tok.Start, end: tok.End})
				}
			}
			if len(spans) == 0 {
				continue
			}

			// Sort and merge overlapping/adjacent spans so CJK bigrams highlight cleanly as one unit.
			sort.Slice(spans, func(i, j int) bool {
				if spans[i].start == spans[j].start {
					return spans[i].end < spans[j].end
				}
				return spans[i].start < spans[j].start
			})
			merged := []byteSpan{spans[0]}
			for _, sp := range spans[1:] {
				last := &merged[len(merged)-1]
				if sp.start <= last.end {
					if sp.end > last.end {
						last.end = sp.end
					}
				} else {
					merged = append(merged, sp)
				}
			}

			// Render highlighted string.
			var sb strings.Builder
			cursor := 0
			for _, sp := range merged {
				if sp.start > cursor {
					sb.WriteString(str[cursor:sp.start])
				}
				sb.WriteString(cfg.preTag)
				sb.WriteString(str[sp.start:sp.end])
				sb.WriteString(cfg.postTag)
				cursor = sp.end
			}
			if cursor < len(str) {
				sb.WriteString(str[cursor:])
			}
			fragments = append(fragments, sb.String())
			if len(fragments) >= cfg.numFragments {
				break
			}
		}
		if len(fragments) > 0 {
			out[field] = fragments
		}
	}

	return out
}
