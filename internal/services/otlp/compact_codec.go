package otlp

import (
	"encoding/binary"
	"encoding/json"
	"strings"
)

// --- Reference-counted string & scope pools (leak-free under eviction) ---

type strPoolEntry struct {
	val      string
	refCount int
}

type strPool struct {
	byVal   map[string]uint32
	entries []strPoolEntry // 1-indexed; slot 0 unused
	free    []uint32
}

func (p *strPool) intern(s string) uint32 {
	if s == "" {
		return 0
	}
	if p.byVal == nil {
		p.byVal = make(map[string]uint32)
		p.entries = make([]strPoolEntry, 1)
	}
	if id, ok := p.byVal[s]; ok {
		p.entries[id].refCount++
		return id
	}
	s = internStr(s)
	var id uint32
	if n := len(p.free); n > 0 {
		id = p.free[n-1]
		p.free = p.free[:n-1]
		p.entries[id] = strPoolEntry{val: s, refCount: 1}
	} else {
		id = uint32(len(p.entries))
		p.entries = append(p.entries, strPoolEntry{val: s, refCount: 1})
	}
	p.byVal[s] = id
	return id
}

func (p *strPool) release(id uint32) {
	if id == 0 || int(id) >= len(p.entries) {
		return
	}
	e := &p.entries[id]
	if e.refCount <= 0 {
		return
	}
	e.refCount--
	if e.refCount == 0 {
		delete(p.byVal, e.val)
		e.val = ""
		p.free = append(p.free, id)
	}
}

func (p *strPool) get(id uint32) string {
	if id == 0 || int(id) >= len(p.entries) {
		return ""
	}
	return p.entries[id].val
}

func (p *strPool) len() int {
	return len(p.byVal)
}

func (p *strPool) clear() {
	p.byVal = nil
	p.entries = nil
	p.free = nil
}

type scopeKey struct {
	service   string
	scopeName string
	resEntry  *resourceEntry
}

type scopeEntry struct {
	service   string
	scopeName string
	resEntry  *resourceEntry
	refCount  int
}

type scopePool struct {
	byKey   map[scopeKey]uint32
	entries []scopeEntry // 1-indexed; slot 0 unused
	free    []uint32
}

func (p *scopePool) intern(service, scopeName string, res *resourceEntry) uint32 {
	if service == "" && scopeName == "" && res == nil {
		return 0
	}
	service = internStr(service)
	scopeName = internStr(scopeName)
	k := scopeKey{service: service, scopeName: scopeName, resEntry: res}
	if p.byKey == nil {
		p.byKey = make(map[scopeKey]uint32)
		p.entries = make([]scopeEntry, 1)
	}
	if id, ok := p.byKey[k]; ok {
		p.entries[id].refCount++
		return id
	}
	var id uint32
	if n := len(p.free); n > 0 {
		id = p.free[n-1]
		p.free = p.free[:n-1]
		p.entries[id] = scopeEntry{service: service, scopeName: scopeName, resEntry: res, refCount: 1}
	} else {
		id = uint32(len(p.entries))
		p.entries = append(p.entries, scopeEntry{service: service, scopeName: scopeName, resEntry: res, refCount: 1})
	}
	p.byKey[k] = id
	return id
}

func (p *scopePool) release(id uint32, resources *resourceInterner) {
	if id == 0 || int(id) >= len(p.entries) {
		return
	}
	e := &p.entries[id]
	if e.refCount <= 0 {
		return
	}
	e.refCount--
	if e.refCount == 0 {
		delete(p.byKey, scopeKey{service: e.service, scopeName: e.scopeName, resEntry: e.resEntry})
		resources.release(e.resEntry)
		*e = scopeEntry{}
		p.free = append(p.free, id)
	}
}

func (p *scopePool) get(id uint32) (service, scopeName string, resAttrs map[string]any) {
	if id == 0 || int(id) >= len(p.entries) {
		return "", "", nil
	}
	e := &p.entries[id]
	if e.resEntry != nil {
		return e.service, e.scopeName, e.resEntry.attrs
	}
	return e.service, e.scopeName, nil
}

func (p *scopePool) service(id uint32) string {
	if id == 0 || int(id) >= len(p.entries) {
		return ""
	}
	return p.entries[id].service
}

// --- Hex & enum helpers ---

func hexNibbleLower(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	default:
		return 0, false
	}
}

func parseLowerHexUint64(s string) (uint64, bool) {
	if len(s) != 16 {
		return 0, false
	}
	var v uint64
	for i := 0; i < 16; i++ {
		n, ok := hexNibbleLower(s[i])
		if !ok {
			return 0, false
		}
		v = (v << 4) | uint64(n)
	}
	return v, true
}

func parseLowerHex128(s string) (uint64, uint64, bool) {
	if len(s) != 32 {
		return 0, 0, false
	}
	hi, ok1 := parseLowerHexUint64(s[:16])
	if !ok1 {
		return 0, 0, false
	}
	lo, ok2 := parseLowerHexUint64(s[16:])
	if !ok2 {
		return 0, 0, false
	}
	return hi, lo, true
}

const lowerHexDigits = "0123456789abcdef"

func formatLowerHexUint64(v uint64) string {
	var buf [16]byte
	for i := 15; i >= 0; i-- {
		buf[i] = lowerHexDigits[v&0xf]
		v >>= 4
	}
	return string(buf[:])
}

func formatLowerHex128(hi, lo uint64) string {
	var buf [32]byte
	for i := 15; i >= 0; i-- {
		buf[i] = lowerHexDigits[hi&0xf]
		hi >>= 4
	}
	for i := 31; i >= 16; i-- {
		buf[i] = lowerHexDigits[lo&0xf]
		lo >>= 4
	}
	return string(buf[:])
}

func makeTraceKey(hi, lo uint64) traceKey {
	var k traceKey
	binary.BigEndian.PutUint64(k[:8], hi)
	binary.BigEndian.PutUint64(k[8:], lo)
	return k
}

func traceKeyToString(k traceKey) string {
	return formatLowerHex128(binary.BigEndian.Uint64(k[:8]), binary.BigEndian.Uint64(k[8:]))
}

func encodeStatusCode(s string) uint8 {
	switch s {
	case "", "UNSET":
		return statusCodeUnset
	case "OK":
		return statusCodeOK
	case "ERROR":
		return statusCodeError
	default:
		return statusCodeCustom
	}
}

func decodeStatusCode(code uint8, cold string) string {
	switch code {
	case statusCodeUnset:
		return "UNSET"
	case statusCodeOK:
		return "OK"
	case statusCodeError:
		return "ERROR"
	default:
		if s := coldReadField(cold, coldTagStatusCode); s != "" {
			return s
		}
		return "UNSET"
	}
}

func encodeSpanKind(s string) uint8 {
	switch s {
	case "":
		return spanKindEmpty
	case "INTERNAL":
		return spanKindInternal
	case "SERVER":
		return spanKindServer
	case "CLIENT":
		return spanKindClient
	case "PRODUCER":
		return spanKindProducer
	case "CONSUMER":
		return spanKindConsumer
	case "UNSPECIFIED":
		return spanKindUnspecified
	default:
		return spanKindCustom
	}
}

func decodeSpanKind(code uint8, cold string) string {
	switch code {
	case spanKindEmpty:
		return ""
	case spanKindInternal:
		return "INTERNAL"
	case spanKindServer:
		return "SERVER"
	case spanKindClient:
		return "CLIENT"
	case spanKindProducer:
		return "PRODUCER"
	case spanKindConsumer:
		return "CONSUMER"
	case spanKindUnspecified:
		return "UNSPECIFIED"
	default:
		return coldReadField(cold, coldTagKind)
	}
}

func encodeSeverityText(s string) uint8 {
	switch s {
	case "":
		return sevEmpty
	case "TRACE":
		return sevTrace
	case "DEBUG":
		return sevDebug
	case "INFO":
		return sevInfo
	case "WARN":
		return sevWarn
	case "ERROR":
		return sevError
	case "FATAL":
		return sevFatal
	default:
		return sevCustom
	}
}

func decodeSeverityText(code uint8, cold string) string {
	switch code {
	case sevEmpty:
		return ""
	case sevTrace:
		return "TRACE"
	case sevDebug:
		return "DEBUG"
	case sevInfo:
		return "INFO"
	case sevWarn:
		return "WARN"
	case sevError:
		return "ERROR"
	case sevFatal:
		return "FATAL"
	default:
		return coldReadField(cold, coldTagSeverityText)
	}
}

// --- Cold TLV codec ---

func appendColdField(dst []byte, tag byte, val []byte) []byte {
	if len(val) == 0 {
		return dst
	}
	dst = append(dst, tag)
	dst = binary.AppendUvarint(dst, uint64(len(val)))
	return append(dst, val...)
}

func appendColdFieldStr(dst []byte, tag byte, val string) []byte {
	if val == "" {
		return dst
	}
	dst = append(dst, tag)
	dst = binary.AppendUvarint(dst, uint64(len(val)))
	return append(dst, val...)
}

func appendColdUint64(dst []byte, tag byte, v uint64) []byte {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], v)
	return appendColdField(dst, tag, b[:])
}

func coldReadField(cold string, targetTag byte) string {
	if len(cold) == 0 {
		return ""
	}
	if cold[0] == '{' {
		if targetTag == coldTagAttrsJSON {
			return cold
		}
		return ""
	}
	if cold[0] != coldMagic {
		return ""
	}
	i := 1
	for i < len(cold) {
		tag := cold[i]
		i++
		length, n := decodeUvarintStr(cold[i:])
		if n <= 0 || i+n+int(length) > len(cold) {
			return ""
		}
		i += n
		val := cold[i : i+int(length)]
		i += int(length)
		if tag == targetTag {
			return val
		}
	}
	return ""
}

func decodeUvarintStr(s string) (uint64, int) {
	var x uint64
	var shift uint
	for i := 0; i < len(s) && i < binary.MaxVarintLen64; i++ {
		b := s[i]
		if b < 0x80 {
			if i == binary.MaxVarintLen64-1 && b > 1 {
				return 0, -(i + 1)
			}
			return x | uint64(b)<<shift, i + 1
		}
		x |= uint64(b&0x7f) << shift
		shift += 7
	}
	return 0, 0
}

func coldAttrsMatchQuery(cold, qLower string) bool {
	if qLower == "" {
		return true
	}
	raw := coldReadField(cold, coldTagAttrsJSON)
	if raw == "" {
		return false
	}
	// Fast reject without decoding map unless JSON contains escapes.
	if !strings.Contains(raw, `\u`) && !strings.Contains(strings.ToLower(raw), qLower) {
		return false
	}
	var attrs map[string]any
	if err := json.Unmarshal([]byte(raw), &attrs); err != nil {
		return false
	}
	return attrsMatchQuery(attrs, qLower)
}
