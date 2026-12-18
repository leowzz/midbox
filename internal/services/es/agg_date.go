package es

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// --- date_histogram ---

type dateIntervalKind uint8

const (
	dateIntervalFixed dateIntervalKind = iota
	dateIntervalWeek
	dateIntervalMonth
	dateIntervalYear
)

type dateInterval struct {
	kind dateIntervalKind
	dur  time.Duration
	step int
}

func parseDateInterval(spec string, isFixed bool) (dateInterval, error) {
	s := strings.TrimSpace(spec)
	if s == "" {
		return dateInterval{}, fmt.Errorf("parsing_exception: date_histogram requires [calendar_interval], [fixed_interval], or [interval]")
	}
	switch strings.ToLower(s) {
	case "second":
		return dateInterval{kind: dateIntervalFixed, dur: time.Second}, nil
	case "minute":
		return dateInterval{kind: dateIntervalFixed, dur: time.Minute}, nil
	case "hour":
		return dateInterval{kind: dateIntervalFixed, dur: time.Hour}, nil
	case "day":
		return dateInterval{kind: dateIntervalFixed, dur: 24 * time.Hour}, nil
	case "week":
		return dateInterval{kind: dateIntervalWeek, step: 1}, nil
	case "month":
		return dateInterval{kind: dateIntervalMonth, step: 1}, nil
	case "quarter":
		return dateInterval{kind: dateIntervalMonth, step: 3}, nil
	case "year":
		return dateInterval{kind: dateIntervalYear, step: 1}, nil
	}

	// Parse <N><unit> (case-sensitive for m=minute vs M=month).
	if strings.HasSuffix(s, "ms") {
		num, err := strconv.Atoi(s[:len(s)-2])
		if err != nil || num <= 0 {
			return dateInterval{}, fmt.Errorf("parsing_exception: invalid date_histogram interval [%s]", spec)
		}
		return dateInterval{kind: dateIntervalFixed, dur: time.Duration(num) * time.Millisecond}, nil
	}

	unit := s[len(s)-1]
	numStr := s[:len(s)-1]
	num := 1
	if numStr != "" {
		parsed, err := strconv.Atoi(numStr)
		if err != nil || parsed <= 0 {
			return dateInterval{}, fmt.Errorf("parsing_exception: invalid date_histogram interval [%s]", spec)
		}
		num = parsed
	}
	switch unit {
	case 's':
		return dateInterval{kind: dateIntervalFixed, dur: time.Duration(num) * time.Second}, nil
	case 'm':
		return dateInterval{kind: dateIntervalFixed, dur: time.Duration(num) * time.Minute}, nil
	case 'h':
		return dateInterval{kind: dateIntervalFixed, dur: time.Duration(num) * time.Hour}, nil
	case 'd':
		return dateInterval{kind: dateIntervalFixed, dur: time.Duration(num) * 24 * time.Hour}, nil
	case 'w':
		if isFixed {
			return dateInterval{kind: dateIntervalFixed, dur: time.Duration(num) * 7 * 24 * time.Hour}, nil
		}
		return dateInterval{kind: dateIntervalWeek, step: num}, nil
	case 'M':
		return dateInterval{kind: dateIntervalMonth, step: num}, nil
	case 'q', 'Q':
		return dateInterval{kind: dateIntervalMonth, step: num * 3}, nil
	case 'y':
		return dateInterval{kind: dateIntervalYear, step: num}, nil
	default:
		return dateInterval{}, fmt.Errorf("parsing_exception: invalid date_histogram interval [%s]", spec)
	}
}

func floorDivInt64(a, b int64) int64 {
	q := a / b
	r := a % b
	if r != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

func (di dateInterval) floor(t time.Time) time.Time {
	u := t.UTC()
	switch di.kind {
	case dateIntervalFixed:
		stepMs := di.dur.Milliseconds()
		if stepMs <= 0 {
			return u
		}
		ms := u.UnixMilli()
		floored := floorDivInt64(ms, stepMs) * stepMs
		return time.UnixMilli(floored).UTC()
	case dateIntervalWeek:
		daysSinceMon := (int(u.Weekday()) + 6) % 7
		monday := time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, -daysSinceMon)
		if di.step <= 1 {
			return monday
		}
		// Align multi-week calendar intervals to epoch Monday (1969-12-29).
		epochMon := time.Date(1969, 12, 29, 0, 0, 0, 0, time.UTC)
		weeks := floorDivInt64(int64(monday.Sub(epochMon)/(24*time.Hour)), int64(7*di.step))
		return epochMon.AddDate(0, 0, int(weeks)*7*di.step)
	case dateIntervalMonth:
		if di.step <= 1 {
			return time.Date(u.Year(), u.Month(), 1, 0, 0, 0, 0, time.UTC)
		}
		mIdx := ((int(u.Month()) - 1) / di.step) * di.step
		return time.Date(u.Year(), time.Month(mIdx+1), 1, 0, 0, 0, 0, time.UTC)
	case dateIntervalYear:
		yr := u.Year()
		if di.step > 1 {
			yr = (yr / di.step) * di.step
		}
		return time.Date(yr, time.January, 1, 0, 0, 0, 0, time.UTC)
	}
	return u
}

func (di dateInterval) next(t time.Time) time.Time {
	u := t.UTC()
	switch di.kind {
	case dateIntervalFixed:
		return u.Add(di.dur)
	case dateIntervalWeek:
		return u.AddDate(0, 0, 7*di.step)
	case dateIntervalMonth:
		return u.AddDate(0, di.step, 0)
	case dateIntervalYear:
		return u.AddDate(di.step, 0, 0)
	}
	return u.Add(time.Second)
}

func formatESDate(t time.Time, format string) string {
	u := t.UTC()
	switch format {
	case "", "strict_date_optional_time", "date_optional_time":
		return u.Format("2006-01-02T15:04:05.000Z")
	case "epoch_millis":
		return strconv.FormatInt(u.UnixMilli(), 10)
	case "epoch_second":
		return strconv.FormatInt(u.Unix(), 10)
	case "basic_date":
		return u.Format("20060102")
	case "date", "strict_date":
		return u.Format("2006-01-02")
	}

	// Convert common Java/ES date pattern tokens to Go time layout.
	var sb strings.Builder
	i := 0
	n := len(format)
	for i < n {
		if format[i] == '\'' {
			i++
			for i < n && format[i] != '\'' {
				sb.WriteByte(format[i])
				i++
			}
			if i < n {
				i++
			}
			continue
		}
		switch {
		case strings.HasPrefix(format[i:], "yyyy"):
			sb.WriteString("2006")
			i += 4
		case strings.HasPrefix(format[i:], "yy"):
			sb.WriteString("06")
			i += 2
		case strings.HasPrefix(format[i:], "MM"):
			sb.WriteString("01")
			i += 2
		case strings.HasPrefix(format[i:], "dd"):
			sb.WriteString("02")
			i += 2
		case strings.HasPrefix(format[i:], "HH"):
			sb.WriteString("15")
			i += 2
		case strings.HasPrefix(format[i:], "mm"):
			sb.WriteString("04")
			i += 2
		case strings.HasPrefix(format[i:], "ss"):
			sb.WriteString("05")
			i += 2
		case strings.HasPrefix(format[i:], "SSS"):
			sb.WriteString("000")
			i += 3
		case strings.HasPrefix(format[i:], "XXX"):
			sb.WriteString("Z07:00")
			i += 3
		case strings.HasPrefix(format[i:], "XX"):
			sb.WriteString("Z0700")
			i += 2
		case format[i] == 'Z':
			sb.WriteString("Z0700")
			i++
		default:
			sb.WriteByte(format[i])
			i++
		}
	}
	return u.Format(sb.String())
}

func aggDateHistogram(docs []matchedDoc, body map[string]any, subSpecs map[string]any, idxMap map[string]*Index) (map[string]any, error) {
	field, _ := body["field"].(string)
	if field == "" {
		return nil, fmt.Errorf("parsing_exception: date_histogram requires [field]")
	}

	var intervalSpec string
	isFixed := false
	if v, ok := body["calendar_interval"].(string); ok && v != "" {
		intervalSpec = v
	} else if v, ok := body["fixed_interval"].(string); ok && v != "" {
		intervalSpec = v
		isFixed = true
	} else if v, ok := body["interval"].(string); ok && v != "" {
		intervalSpec = v
	}
	di, err := parseDateInterval(intervalSpec, isFixed)
	if err != nil {
		return nil, err
	}

	minDocCount := 0
	if mdc, ok := toFloat64(body["min_doc_count"]); ok && mdc >= 0 {
		minDocCount = int(mdc)
	}
	format, _ := body["format"].(string)

	bucketsMap := make(map[int64][]matchedDoc)
	bucketTimes := make(map[int64]time.Time)
	var minKey, maxKey int64
	var minTime, maxTime time.Time
	hasAny := false

	for _, m := range docs {
		seen := make(map[int64]struct{})
		for _, v := range aggFieldValues(m.doc, field) {
			dt, ok := parseDateMath(v)
			if !ok {
				continue
			}
			bt := di.floor(dt)
			keyMs := bt.UnixMilli()
			if _, dup := seen[keyMs]; dup {
				continue
			}
			seen[keyMs] = struct{}{}
			bucketsMap[keyMs] = append(bucketsMap[keyMs], m)
			bucketTimes[keyMs] = bt
			if !hasAny || keyMs < minKey {
				minKey = keyMs
				minTime = bt
			}
			if !hasAny || keyMs > maxKey {
				maxKey = keyMs
				maxTime = bt
			}
			hasAny = true
		}
	}

	if !hasAny {
		return map[string]any{"buckets": []any{}}, nil
	}

	var orderedTimes []time.Time
	if minDocCount == 0 {
		// Generate contiguous buckets from minTime to maxTime (capped safely at 10000).
		cur := minTime
		const maxFillBuckets = 10000
		filled := make([]time.Time, 0)
		exceeded := false
		for !cur.After(maxTime) {
			filled = append(filled, cur)
			if len(filled) > maxFillBuckets {
				exceeded = true
				break
			}
			next := di.next(cur)
			if !next.After(cur) {
				break
			}
			cur = next
		}
		if !exceeded {
			orderedTimes = filled
		}
	}
	if orderedTimes == nil {
		keys := make([]int64, 0, len(bucketsMap))
		for k := range bucketsMap {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
		orderedTimes = make([]time.Time, len(keys))
		for i, k := range keys {
			orderedTimes[i] = bucketTimes[k]
		}
	}

	resBuckets := make([]map[string]any, 0, len(orderedTimes))
	for _, bt := range orderedTimes {
		keyMs := bt.UnixMilli()
		bdocs := bucketsMap[keyMs]
		if len(bdocs) < minDocCount {
			continue
		}
		entry := map[string]any{
			"key_as_string": formatESDate(bt, format),
			"key":           keyMs,
			"doc_count":     len(bdocs),
		}
		if len(subSpecs) > 0 {
			subRes, err := executeAggs(bdocs, subSpecs, idxMap)
			if err != nil {
				return nil, err
			}
			for sk, sv := range subRes {
				entry[sk] = sv
			}
		}
		resBuckets = append(resBuckets, entry)
	}

	return map[string]any{"buckets": resBuckets}, nil
}

// --- date_range ---

func aggDateRange(docs []matchedDoc, body map[string]any, subSpecs map[string]any, idxMap map[string]*Index) (map[string]any, error) {
	field, _ := body["field"].(string)
	if field == "" {
		return nil, fmt.Errorf("parsing_exception: date_range requires [field]")
	}
	rawRanges, ok := body["ranges"].([]any)
	if !ok {
		return nil, fmt.Errorf("parsing_exception: date_range requires [ranges] array")
	}
	format, _ := body["format"].(string)
	keyed, _ := body["keyed"].(bool)

	resBuckets := make([]map[string]any, 0, len(rawRanges))
	keyedBuckets := make(map[string]any, len(rawRanges))

	for _, rr := range rawRanges {
		rm, ok := rr.(map[string]any)
		if !ok {
			continue
		}
		var fromT, toT time.Time
		hasFrom, hasTo := false, false
		if rawFrom, exists := rm["from"]; exists && rawFrom != nil {
			t, ok := parseDateMath(rawFrom)
			if !ok {
				return nil, fmt.Errorf("parsing_exception: invalid date_range [from] value [%v]", rawFrom)
			}
			fromT = t
			hasFrom = true
		}
		if rawTo, exists := rm["to"]; exists && rawTo != nil {
			t, ok := parseDateMath(rawTo)
			if !ok {
				return nil, fmt.Errorf("parsing_exception: invalid date_range [to] value [%v]", rawTo)
			}
			toT = t
			hasTo = true
		}

		var bdocs []matchedDoc
		for _, m := range docs {
			matched := false
			for _, v := range aggFieldValues(m.doc, field) {
				dt, ok := parseDateMath(v)
				if !ok {
					continue
				}
				if hasFrom && dt.Before(fromT) {
					continue
				}
				if hasTo && !dt.Before(toT) {
					continue
				}
				matched = true
				break
			}
			if matched {
				bdocs = append(bdocs, m)
			}
		}

		fromStr := "*"
		if hasFrom {
			fromStr = formatESDate(fromT, format)
		}
		toStr := "*"
		if hasTo {
			toStr = formatESDate(toT, format)
		}

		key, _ := rm["key"].(string)
		if key == "" {
			key = fromStr + "-" + toStr
		}

		entry := map[string]any{
			"doc_count": len(bdocs),
		}
		if !keyed {
			entry["key"] = key
		}
		if hasFrom {
			entry["from"] = fromT.UnixMilli()
			entry["from_as_string"] = fromStr
		}
		if hasTo {
			entry["to"] = toT.UnixMilli()
			entry["to_as_string"] = toStr
		}
		if len(subSpecs) > 0 {
			subRes, err := executeAggs(bdocs, subSpecs, idxMap)
			if err != nil {
				return nil, err
			}
			for sk, sv := range subRes {
				entry[sk] = sv
			}
		}
		if keyed {
			keyedBuckets[key] = entry
		} else {
			resBuckets = append(resBuckets, entry)
		}
	}

	if keyed {
		return map[string]any{"buckets": keyedBuckets}, nil
	}
	return map[string]any{"buckets": resBuckets}, nil
}
