package otlp

import (
	"encoding/binary"
	"encoding/json"
	"math"
	"strings"
)

const (
	coldMagic byte = 0x01

	coldTagAttrsJSON    byte = 1
	coldTagEventsJSON   byte = 2
	coldTagStatusMsg    byte = 3
	coldTagTraceID      byte = 4
	coldTagSpanID       byte = 5
	coldTagParentSpanID byte = 6
	coldTagKind         byte = 7
	coldTagStatusCode   byte = 8
	coldTagDurationBits byte = 9
	coldTagObservedNs   byte = 10
	coldTagSeverityText byte = 11
	coldTagSeverityNum  byte = 12
	coldTagComponent    byte = 13
)

const (
	spanFlagCustomTraceID  uint16 = 1 << 0
	spanFlagCustomSpanID   uint16 = 1 << 1
	spanFlagCustomParentID uint16 = 1 << 2
	spanFlagCustomDuration uint16 = 1 << 3
)

const (
	statusCodeUnset  uint8 = 0
	statusCodeOK     uint8 = 1
	statusCodeError  uint8 = 2
	statusCodeCustom uint8 = 3
)

const (
	spanKindEmpty       uint8 = 0
	spanKindInternal    uint8 = 1
	spanKindServer      uint8 = 2
	spanKindClient      uint8 = 3
	spanKindProducer    uint8 = 4
	spanKindConsumer    uint8 = 5
	spanKindUnspecified uint8 = 6
	spanKindCustom      uint8 = 255
)

const (
	sevEmpty  uint8 = 0
	sevTrace  uint8 = 1
	sevDebug  uint8 = 2
	sevInfo   uint8 = 3
	sevWarn   uint8 = 4
	sevError  uint8 = 5
	sevFatal  uint8 = 6
	sevCustom uint8 = 255
)

const logComponentOverflow uint16 = 0xFFFF

// traceKey is a pointer-free 128-bit TraceID key for standard 32-char lowercase hex trace IDs.
type traceKey [16]byte

// traceLink is a pointer-free intrusive linked-list header stored inline in spansByTrace.
type traceLink struct {
	headSeq uint64
	tailSeq uint64
	count   uint32
}

// compactSpan is a compact 80-byte value struct stored directly in ringBuf[compactSpan].
// It holds only a single string pointer (pointing to pointer-free bytes), eliminating
// per-span heap allocations, attribute maps, and GC pointer scans.
type compactSpan struct {
	traceIDHi    uint64
	traceIDLo    uint64
	spanID       uint64
	parentSpanID uint64
	startNs      int64
	endNs        int64
	cold         string
	scopeID      uint32
	nameID       uint32
	nextDelta    uint32
	statusCode   uint8
	kind         uint8
	flags        uint16
}

// compactLog is a compact 48-byte value struct stored directly in ringBuf[compactLog].
type compactLog struct {
	timeNs       int64
	body         string
	cold         string
	scopeID      uint32
	componentID  uint16
	severityNum  uint8
	severityCode uint8
}

// --- Span & Log packing / materialization ---

func (s *Store) packSpanLocked(rec SpanRecord) compactSpan {
	cs := compactSpan{
		startNs:    rec.StartTimeUnixNano,
		endNs:      rec.EndTimeUnixNano,
		statusCode: encodeStatusCode(rec.StatusCode),
		kind:       encodeSpanKind(rec.Kind),
	}

	var customTraceID, customSpanID, customParentID string
	if hi, lo, ok := parseLowerHex128(rec.TraceID); ok && (hi != 0 || lo != 0) {
		cs.traceIDHi = hi
		cs.traceIDLo = lo
	} else {
		cs.flags |= spanFlagCustomTraceID
		customTraceID = rec.TraceID
	}

	if v, ok := parseLowerHexUint64(rec.SpanID); ok && v != 0 {
		cs.spanID = v
	} else if rec.SpanID != "" {
		cs.flags |= spanFlagCustomSpanID
		customSpanID = rec.SpanID
	}

	if rec.ParentSpanID != "" {
		if v, ok := parseLowerHexUint64(rec.ParentSpanID); ok && v != 0 {
			cs.parentSpanID = v
		} else {
			cs.flags |= spanFlagCustomParentID
			customParentID = rec.ParentSpanID
		}
	}

	var customDuration bool
	derivedDur := 0.0
	if rec.EndTimeUnixNano >= rec.StartTimeUnixNano {
		derivedDur = float64(rec.EndTimeUnixNano-rec.StartTimeUnixNano) / 1e6
	}
	if rec.DurationMs != 0 && math.Abs(rec.DurationMs-derivedDur) > 1e-9 {
		cs.flags |= spanFlagCustomDuration
		customDuration = true
	}

	var resEntry *resourceEntry
	if len(rec.ResourceAttributes) > 0 {
		resEntry = s.resources.intern(rec.ResourceAttributes, &s.keyBuf)
	}
	cs.scopeID = s.scopes.intern(rec.Service, rec.ScopeName, resEntry)
	if resEntry != nil && cs.scopeID != 0 && s.scopes.entries[cs.scopeID].refCount > 1 {
		// Scope already existed and holds the shared ref to resEntry; drop our duplicate intern ref.
		s.resources.release(resEntry)
	}
	cs.nameID = s.spanNames.intern(rec.Name)

	var attrsJSON, eventsJSON []byte
	if len(rec.Attributes) > 0 {
		if b, err := json.Marshal(rec.Attributes); err == nil && len(b) > 2 {
			attrsJSON = b
		}
	}
	if len(rec.Events) > 0 {
		if b, err := json.Marshal(rec.Events); err == nil && len(b) > 2 {
			eventsJSON = b
		}
	}

	hasOther := len(eventsJSON) > 0 ||
		rec.StatusMessage != "" ||
		customTraceID != "" ||
		customSpanID != "" ||
		customParentID != "" ||
		cs.kind == spanKindCustom ||
		cs.statusCode == statusCodeCustom ||
		customDuration

	if !hasOther {
		if len(attrsJSON) > 0 {
			cs.cold = string(attrsJSON)
		}
		return cs
	}

	buf := s.coldBuf[:0]
	buf = append(buf, coldMagic)
	buf = appendColdField(buf, coldTagAttrsJSON, attrsJSON)
	buf = appendColdField(buf, coldTagEventsJSON, eventsJSON)
	buf = appendColdFieldStr(buf, coldTagStatusMsg, rec.StatusMessage)
	buf = appendColdFieldStr(buf, coldTagTraceID, customTraceID)
	buf = appendColdFieldStr(buf, coldTagSpanID, customSpanID)
	buf = appendColdFieldStr(buf, coldTagParentSpanID, customParentID)
	if cs.kind == spanKindCustom {
		buf = appendColdFieldStr(buf, coldTagKind, rec.Kind)
	}
	if cs.statusCode == statusCodeCustom {
		buf = appendColdFieldStr(buf, coldTagStatusCode, rec.StatusCode)
	}
	if customDuration {
		buf = appendColdUint64(buf, coldTagDurationBits, math.Float64bits(rec.DurationMs))
	}
	cs.cold = string(buf)
	if cap(buf) <= 64*1024 {
		s.coldBuf = buf[:0]
	} else {
		s.coldBuf = nil
	}
	return cs
}

func (s *Store) releaseSpanRefsLocked(sp compactSpan) {
	s.scopes.release(sp.scopeID, &s.resources)
	s.spanNames.release(sp.nameID)
}

func (s *Store) spanTraceID(sp *compactSpan) string {
	if sp.flags&spanFlagCustomTraceID != 0 {
		return coldReadField(sp.cold, coldTagTraceID)
	}
	return formatLowerHex128(sp.traceIDHi, sp.traceIDLo)
}

func (s *Store) spanHasParent(sp *compactSpan) bool {
	return sp.parentSpanID != 0 || sp.flags&spanFlagCustomParentID != 0
}

func (s *Store) materializeSpanLocked(sp *compactSpan) SpanRecord {
	svc, scopeName, resAttrs := s.scopes.get(sp.scopeID)
	rec := SpanRecord{
		TraceID:            s.spanTraceID(sp),
		Name:               s.spanNames.get(sp.nameID),
		Kind:               decodeSpanKind(sp.kind, sp.cold),
		Service:            svc,
		ScopeName:          scopeName,
		StartTimeUnixNano:  sp.startNs,
		EndTimeUnixNano:    sp.endNs,
		StatusCode:         decodeStatusCode(sp.statusCode, sp.cold),
		StatusMessage:      coldReadField(sp.cold, coldTagStatusMsg),
		ResourceAttributes: resAttrs,
	}
	if sp.flags&spanFlagCustomSpanID != 0 {
		rec.SpanID = coldReadField(sp.cold, coldTagSpanID)
	} else if sp.spanID != 0 {
		rec.SpanID = formatLowerHexUint64(sp.spanID)
	}
	if sp.flags&spanFlagCustomParentID != 0 {
		rec.ParentSpanID = coldReadField(sp.cold, coldTagParentSpanID)
	} else if sp.parentSpanID != 0 {
		rec.ParentSpanID = formatLowerHexUint64(sp.parentSpanID)
	}
	if sp.flags&spanFlagCustomDuration != 0 {
		if raw := coldReadField(sp.cold, coldTagDurationBits); len(raw) == 8 {
			rec.DurationMs = math.Float64frombits(binary.LittleEndian.Uint64([]byte(raw)))
		}
	} else if sp.endNs >= sp.startNs {
		rec.DurationMs = float64(sp.endNs-sp.startNs) / 1e6
	}
	if raw := coldReadField(sp.cold, coldTagAttrsJSON); raw != "" {
		var attrs map[string]any
		if err := json.Unmarshal([]byte(raw), &attrs); err == nil {
			rec.Attributes = attrs
		}
	}
	if raw := coldReadField(sp.cold, coldTagEventsJSON); raw != "" {
		var events []SpanEvent
		if err := json.Unmarshal([]byte(raw), &events); err == nil {
			rec.Events = events
		}
	}
	return rec
}

func (s *Store) packLogLocked(rec LogRecord) compactLog {
	cl := compactLog{
		timeNs:       rec.TimeUnixNano,
		body:         rec.Body,
		severityCode: encodeSeverityText(rec.SeverityText),
	}
	customSevNum := false
	if rec.SeverityNumber >= 0 && rec.SeverityNumber < 255 {
		cl.severityNum = uint8(rec.SeverityNumber)
	} else {
		cl.severityNum = 255
		customSevNum = true
	}

	var resEntry *resourceEntry
	if len(rec.ResourceAttributes) > 0 {
		resEntry = s.resources.intern(rec.ResourceAttributes, &s.keyBuf)
	}
	cl.scopeID = s.scopes.intern(rec.Service, rec.ScopeName, resEntry)
	if resEntry != nil && cl.scopeID != 0 && s.scopes.entries[cl.scopeID].refCount > 1 {
		s.resources.release(resEntry)
	}

	comp := extractLogComponent(rec.Attributes, rec.ScopeName)
	var overflowComp string
	if comp != "" {
		if id := s.logComponents.intern(comp); id < uint32(logComponentOverflow) {
			cl.componentID = uint16(id)
		} else {
			s.logComponents.release(id)
			cl.componentID = logComponentOverflow
			overflowComp = comp
		}
	}

	var attrsJSON []byte
	if len(rec.Attributes) > 0 {
		if b, err := json.Marshal(rec.Attributes); err == nil && len(b) > 2 {
			attrsJSON = b
		}
	}

	hasOther := rec.TraceID != "" ||
		rec.SpanID != "" ||
		rec.ObservedTimeUnixNano != 0 ||
		cl.severityCode == sevCustom ||
		customSevNum ||
		overflowComp != ""

	if !hasOther {
		if len(attrsJSON) > 0 {
			cl.cold = string(attrsJSON)
		}
		return cl
	}

	buf := s.coldBuf[:0]
	buf = append(buf, coldMagic)
	buf = appendColdField(buf, coldTagAttrsJSON, attrsJSON)
	buf = appendColdFieldStr(buf, coldTagTraceID, rec.TraceID)
	buf = appendColdFieldStr(buf, coldTagSpanID, rec.SpanID)
	if rec.ObservedTimeUnixNano != 0 {
		buf = appendColdUint64(buf, coldTagObservedNs, uint64(rec.ObservedTimeUnixNano))
	}
	if cl.severityCode == sevCustom {
		buf = appendColdFieldStr(buf, coldTagSeverityText, rec.SeverityText)
	}
	if customSevNum {
		buf = appendColdUint64(buf, coldTagSeverityNum, uint64(rec.SeverityNumber))
	}
	buf = appendColdFieldStr(buf, coldTagComponent, overflowComp)
	cl.cold = string(buf)
	if cap(buf) <= 64*1024 {
		s.coldBuf = buf[:0]
	} else {
		s.coldBuf = nil
	}
	return cl
}

func (s *Store) releaseLogRefsLocked(cl compactLog) {
	s.scopes.release(cl.scopeID, &s.resources)
	if cl.componentID != 0 && cl.componentID != logComponentOverflow {
		s.logComponents.release(uint32(cl.componentID))
	}
}

func (s *Store) logComponentStr(cl *compactLog) string {
	if cl.componentID == 0 {
		return ""
	}
	if cl.componentID == logComponentOverflow {
		return coldReadField(cl.cold, coldTagComponent)
	}
	return s.logComponents.get(uint32(cl.componentID))
}

func (s *Store) materializeLogLocked(cl *compactLog) LogRecord {
	svc, scopeName, resAttrs := s.scopes.get(cl.scopeID)
	sevNum := int(cl.severityNum)
	if cl.severityNum == 255 {
		if raw := coldReadField(cl.cold, coldTagSeverityNum); len(raw) == 8 {
			sevNum = int(int64(binary.LittleEndian.Uint64([]byte(raw))))
		}
	}
	var obsNs int64
	if raw := coldReadField(cl.cold, coldTagObservedNs); len(raw) == 8 {
		obsNs = int64(binary.LittleEndian.Uint64([]byte(raw)))
	}
	rec := LogRecord{
		TimeUnixNano:         cl.timeNs,
		ObservedTimeUnixNano: obsNs,
		SeverityNumber:       sevNum,
		SeverityText:         decodeSeverityText(cl.severityCode, cl.cold),
		Body:                 cl.body,
		Service:              svc,
		ScopeName:            scopeName,
		TraceID:              coldReadField(cl.cold, coldTagTraceID),
		SpanID:               coldReadField(cl.cold, coldTagSpanID),
		ResourceAttributes:   resAttrs,
	}
	if raw := coldReadField(cl.cold, coldTagAttrsJSON); raw != "" {
		var attrs map[string]any
		if err := json.Unmarshal([]byte(raw), &attrs); err == nil {
			rec.Attributes = attrs
		}
	}
	return rec
}

func extractLogComponent(attrs map[string]any, scopeName string) string {
	for _, key := range []string{"midbox.service", "component", "subsystem"} {
		if v := attrString(attrs, key); v != "" {
			return v
		}
	}
	return strings.TrimSpace(scopeName)
}

func compactSpanTimeNs(sp *compactSpan) int64 {
	if sp.endNs > sp.startNs {
		return sp.endNs
	}
	return sp.startNs
}

func compactLogTimeNs(cl *compactLog) int64 {
	if cl.timeNs > 0 {
		return cl.timeNs
	}
	if raw := coldReadField(cl.cold, coldTagObservedNs); len(raw) == 8 {
		return int64(binary.LittleEndian.Uint64([]byte(raw)))
	}
	return 0
}
