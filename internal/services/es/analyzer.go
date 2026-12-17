package es

import (
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Token represents an analyzed term with its logical position and byte offsets in the original text.
type Token struct {
	Term  string
	Pos   int
	Start int
	End   int
}

// isCJKRune reports whether r is a CJK ideograph or kana/hangul syllable that benefits from bigram tokenization.
func isCJKRune(r rune) bool {
	return unicode.Is(unicode.Han, r) ||
		unicode.Is(unicode.Hiragana, r) ||
		unicode.Is(unicode.Katakana, r) ||
		unicode.Is(unicode.Hangul, r)
}

type runeSpan struct {
	r     rune
	start int
	end   int
}

// AnalyzeIndex tokenizes text for indexing.
// Latin/digit runs are lowercased word tokens.
// CJK runs emit unigrams at every position plus overlapping bigrams so both single-character queries,
// multi-character BM25 queries, and exact CJK match_phrase queries work accurately.
// Returns the emitted tokens and the logical document length (number of positions).
func AnalyzeIndex(text string) ([]Token, int) {
	return analyzeText(text, true)
}

// AnalyzeQuery tokenizes query text.
// Latin/digit runs are lowercased word tokens.
// CJK runs of length 1 emit a unigram; length >= 2 emit overlapping bigrams at consecutive positions
// matching the positions produced by AnalyzeIndex.
func AnalyzeQuery(text string) []Token {
	toks, _ := analyzeText(text, false)
	return toks
}

func analyzeText(text string, forIndex bool) ([]Token, int) {
	if len(text) == 0 {
		return nil, 0
	}
	var tokens []Token
	pos := 0
	i := 0
	n := len(text)

	for i < n {
		r, size := utf8.DecodeRuneInString(text[i:])
		if isCJKRune(r) {
			// Gather contiguous CJK run.
			var run []runeSpan
			for i < n {
				cr, csize := utf8.DecodeRuneInString(text[i:])
				if !isCJKRune(cr) {
					break
				}
				run = append(run, runeSpan{r: unicode.ToLower(cr), start: i, end: i + csize})
				i += csize
			}
			if len(run) == 1 {
				tokens = append(tokens, Token{
					Term:  string(run[0].r),
					Pos:   pos,
					Start: run[0].start,
					End:   run[0].end,
				})
				pos++
			} else if forIndex {
				for j := 0; j < len(run); j++ {
					tokens = append(tokens, Token{
						Term:  string(run[j].r),
						Pos:   pos + j,
						Start: run[j].start,
						End:   run[j].end,
					})
					if j+1 < len(run) {
						tokens = append(tokens, Token{
							Term:  string([]rune{run[j].r, run[j+1].r}),
							Pos:   pos + j,
							Start: run[j].start,
							End:   run[j+1].end,
						})
					}
				}
				pos += len(run)
			} else {
				// Query mode for CJK length >= 2: emit bigrams at consecutive positions.
				for j := 0; j+1 < len(run); j++ {
					tokens = append(tokens, Token{
						Term:  string([]rune{run[j].r, run[j+1].r}),
						Pos:   pos + j,
						Start: run[j].start,
						End:   run[j+1].end,
					})
				}
				pos += len(run) - 1
			}
			continue
		}

		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			start := i
			var sb strings.Builder
			for i < n {
				cr, csize := utf8.DecodeRuneInString(text[i:])
				if isCJKRune(cr) || (!unicode.IsLetter(cr) && !unicode.IsDigit(cr) && cr != '_') {
					break
				}
				if cr == '_' {
					// Treat underscore as a word break so snake_case fields/logs tokenize cleanly.
					break
				}
				sb.WriteRune(unicode.ToLower(cr))
				i += csize
			}
			if sb.Len() > 0 {
				tokens = append(tokens, Token{
					Term:  sb.String(),
					Pos:   pos,
					Start: start,
					End:   i,
				})
				pos++
			}
			continue
		}

		i += size
	}

	return tokens, pos
}

// editDistance computes the Damerau-Levenshtein edit distance between two strings (in runes),
// returning maxDist+1 early if the distance exceeds maxDist.
func editDistance(a, b string, maxDist int) int {
	return editDistanceOpt(a, b, maxDist, true)
}

// editDistanceOpt computes Levenshtein (or Damerau-Levenshtein when transpositions is true) edit distance.
func editDistanceOpt(a, b string, maxDist int, transpositions bool) int {
	if a == b {
		return 0
	}
	if maxDist <= 0 {
		return 1
	}
	ra := []rune(a)
	rb := []rune(b)
	la, lb := len(ra), len(rb)
	diff := la - lb
	if diff < 0 {
		diff = -diff
	}
	if diff > maxDist {
		return maxDist + 1
	}
	if la == 0 {
		return lb
	}
	if lb == 0 {
		return la
	}

	prevPrev := make([]int, lb+1)
	prev := make([]int, lb+1)
	curr := make([]int, lb+1)
	for j := 0; j <= lb; j++ {
		prev[j] = j
	}
	for i := 1; i <= la; i++ {
		curr[0] = i
		rowMin := curr[0]
		for j := 1; j <= lb; j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			del := prev[j] + 1
			ins := curr[j-1] + 1
			sub := prev[j-1] + cost
			v := del
			if ins < v {
				v = ins
			}
			if sub < v {
				v = sub
			}
			if transpositions && i > 1 && j > 1 && ra[i-1] == rb[j-2] && ra[i-2] == rb[j-1] {
				if t := prevPrev[j-2] + 1; t < v {
					v = t
				}
			}
			curr[j] = v
			if v < rowMin {
				rowMin = v
			}
		}
		if rowMin > maxDist {
			return maxDist + 1
		}
		prevPrev, prev, curr = prev, curr, prevPrev
	}
	return prev[lb]
}

// AnalyzeWhitespace tokenizes text by splitting on Unicode whitespace while preserving byte offsets.
func AnalyzeWhitespace(text string) []Token {
	if len(text) == 0 {
		return nil
	}
	var tokens []Token
	pos := 0
	i := 0
	n := len(text)
	for i < n {
		r, size := utf8.DecodeRuneInString(text[i:])
		if unicode.IsSpace(r) {
			i += size
			continue
		}
		start := i
		for i < n {
			cr, csize := utf8.DecodeRuneInString(text[i:])
			if unicode.IsSpace(cr) {
				break
			}
			i += csize
		}
		tokens = append(tokens, Token{
			Term:  text[start:i],
			Pos:   pos,
			Start: start,
			End:   i,
		})
		pos++
	}
	return tokens
}

// resolveFuzziness resolves ES fuzziness setting ("AUTO", "0", "1", "2", or int) for a given term.
func resolveFuzziness(fuzz any, term string) int {
	if fuzz == nil {
		return 0
	}
	runeLen := utf8.RuneCountInString(term)
	if s, ok := fuzz.(string); ok {
		up := strings.ToUpper(strings.TrimSpace(s))
		switch up {
		case "", "0":
			return 0
		case "1":
			return 1
		case "2":
			return 2
		case "AUTO":
			if runeLen <= 2 {
				return 0
			}
			if runeLen <= 5 {
				return 1
			}
			return 2
		default:
			if strings.HasPrefix(up, "AUTO:") {
				if runeLen <= 2 {
					return 0
				}
				if runeLen <= 5 {
					return 1
				}
				return 2
			}
		}
		return 0
	}
	if f, ok := toFloat64(fuzz); ok {
		iv := int(f)
		if iv < 0 {
			return 0
		}
		if iv > 2 {
			return 2
		}
		return iv
	}
	return 0
}

// compileWildcard converts an ES wildcard pattern (* and ?, with \ escape) into a compiled Regexp.
func compileWildcard(pattern string, caseInsensitive bool) (*regexp.Regexp, error) {
	var sb strings.Builder
	if caseInsensitive {
		sb.WriteString("(?i)")
	}
	sb.WriteString("^(?s)")
	escaped := false
	for i := 0; i < len(pattern); i++ {
		ch := pattern[i]
		if escaped {
			sb.WriteString(regexp.QuoteMeta(string(ch)))
			escaped = false
			continue
		}
		switch ch {
		case '\\':
			escaped = true
		case '*':
			sb.WriteString(".*")
		case '?':
			sb.WriteString(".")
		default:
			sb.WriteString(regexp.QuoteMeta(string(ch)))
		}
	}
	if escaped {
		sb.WriteString(`\\`)
	}
	sb.WriteString("$")
	return regexp.Compile(sb.String())
}

// matchGlob matches simple index name patterns containing * and ?.
func matchGlob(pattern, name string) bool {
	if pattern == "*" || pattern == "_all" {
		return true
	}
	re, err := compileWildcard(pattern, false)
	if err != nil {
		return pattern == name
	}
	return re.MatchString(name)
}
