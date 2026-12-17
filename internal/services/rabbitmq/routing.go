package rabbitmq

import (
	"fmt"
	"strings"
)

// Supported exchange types.
const (
	ExchangeDirect  = "direct"
	ExchangeFanout  = "fanout"
	ExchangeTopic   = "topic"
	ExchangeHeaders = "headers"
)

func isValidExchangeType(t string) bool {
	switch t {
	case ExchangeDirect, ExchangeFanout, ExchangeTopic, ExchangeHeaders:
		return true
	default:
		return false
	}
}

// MatchBinding reports whether a binding matches a published routing key & headers
// under the specified exchange type.
func MatchBinding(exchangeType, bindingKey string, bindingArgs FieldTable, routingKey string, msgHeaders FieldTable) bool {
	switch exchangeType {
	case ExchangeDirect:
		return bindingKey == routingKey
	case ExchangeFanout:
		return true
	case ExchangeTopic:
		return MatchTopicPattern(bindingKey, routingKey)
	case ExchangeHeaders:
		return MatchHeaders(bindingArgs, msgHeaders)
	default:
		return false
	}
}

// MatchTopicPattern implements AMQP 0-9-1 topic exchange wildcard matching.
// Words are separated by '.':
//   - '*' matches exactly one word
//   - '#' matches zero or more words
func MatchTopicPattern(pattern, routingKey string) bool {
	if pattern == "#" {
		return true
	}
	if pattern == routingKey {
		return true
	}

	var patParts, keyParts []string
	if pattern != "" {
		patParts = strings.Split(pattern, ".")
	}
	if routingKey != "" {
		keyParts = strings.Split(routingKey, ".")
	}

	m, n := len(patParts), len(keyParts)
	// dp[i][j] = patParts[i:] matches keyParts[j:]
	// Iterative 2-row DP avoids exponential blowup on multiple '#' wildcards.
	next := make([]bool, n+1)
	cur := make([]bool, n+1)
	next[n] = true

	for i := m - 1; i >= 0; i-- {
		for j := range cur {
			cur[j] = false
		}
		tok := patParts[i]
		if tok == "#" {
			// '#' matches zero words (next[j]) or consumes one word and stays at i (cur[j+1]).
			cur[n] = next[n]
			for j := n - 1; j >= 0; j-- {
				cur[j] = next[j] || cur[j+1]
			}
		} else {
			for j := n - 1; j >= 0; j-- {
				if tok == "*" || tok == keyParts[j] {
					cur[j] = next[j+1]
				}
			}
		}
		next, cur = cur, next
	}
	return next[0]
}

// MatchHeaders implements AMQP headers exchange matching.
// Binding arguments starting with "x-" are treated as control directives (such as "x-match"),
// not header predicates.
// "x-match": "all" (default) requires all non-"x-" predicates to match;
// "x-match": "any" requires at least one non-"x-" predicate to match.
func MatchHeaders(bindingArgs, msgHeaders FieldTable) bool {
	matchMode := "all"
	if bindingArgs != nil {
		if raw, ok := bindingArgs["x-match"]; ok {
			if s, ok := raw.(string); ok {
				switch strings.ToLower(strings.TrimSpace(s)) {
				case "any":
					matchMode = "any"
				case "all":
					matchMode = "all"
				}
			}
		}
	}

	predicates := 0
	matched := 0
	for k, want := range bindingArgs {
		if strings.HasPrefix(k, "x-") {
			continue
		}
		predicates++
		if msgHeaders == nil {
			if matchMode == "all" {
				return false
			}
			continue
		}
		got, exists := msgHeaders[k]
		if !exists {
			if matchMode == "all" {
				return false
			}
			continue
		}
		if fieldValuesEqual(want, got) {
			matched++
			if matchMode == "any" {
				return true
			}
		} else if matchMode == "all" {
			return false
		}
	}

	if predicates == 0 {
		return matchMode == "all"
	}
	return matchMode == "all" && matched == predicates
}

func fieldValuesEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if fa, okA := asFloat64(a); okA {
		if fb, okB := asFloat64(b); okB {
			return fa == fb
		}
	}
	if ba, okA := a.(bool); okA {
		if bb, okB := b.(bool); okB {
			return ba == bb
		}
	}
	return fmt.Sprintf("%v", a) == fmt.Sprintf("%v", b)
}

func asFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint8:
		return float64(n), true
	case uint16:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	case float32:
		return float64(n), true
	case float64:
		return n, true
	default:
		return 0, false
	}
}
