package redis

import (
	"math/bits"
	"strconv"
	"strings"
	"time"
)

const (
	maxBitmapBytes = 512 << 20 // 512 MiB
	maxBitOffset   = int64(maxBitmapBytes)*8 - 1
)

func parseBitOffset(raw string) (int64, error) {
	off, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || off < 0 || off > maxBitOffset {
		return 0, errBitOffset
	}
	return off, nil
}

type bitErr string

func (e bitErr) Error() string { return string(e) }

const (
	errBitOffset = bitErr("ERR bit offset is not an integer or out of range")
	errBitValue  = bitErr("ERR bit is not an integer or out of range")
)

func (s *Store) cmdSetBit(ctx execContext, args []string) Reply {
	if len(args) != 3 {
		return wrongArgs("setbit")
	}
	key := args[0]
	offset, err := parseBitOffset(args[1])
	if err != nil {
		return ErrorReply(err.Error())
	}
	if args[2] != "0" && args[2] != "1" {
		return ErrorReply(errBitValue.Error())
	}
	bitVal := args[2] == "1"

	byteIdx := int(offset / 8)
	mask := byte(1 << (7 - uint(offset%8)))

	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	if !ok {
		e = &entry{kind: kindString}
		db.data[key] = e
	} else if e.kind != kindString {
		s.mu.Unlock()
		return replyWrong
	}

	b := []byte(e.strVal)
	if byteIdx >= len(b) {
		grown := make([]byte, byteIdx+1)
		copy(grown, b)
		b = grown
	}
	var old int64
	if b[byteIdx]&mask != 0 {
		old = 1
	}
	if bitVal {
		b[byteIdx] |= mask
	} else {
		b[byteIdx] &^= mask
	}
	e.strVal = string(b)
	s.touchKeyLocked(db, key)
	s.mu.Unlock()

	s.recordAOF(ctx, []string{"SETBIT", key, args[1], args[2]})
	return IntReply(old)
}

func (s *Store) cmdGetBit(ctx execContext, args []string) Reply {
	if len(args) != 2 {
		return wrongArgs("getbit")
	}
	offset, err := parseBitOffset(args[1])
	if err != nil {
		return ErrorReply(err.Error())
	}

	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return replyZero
	}
	if e.kind != kindString {
		s.mu.RUnlock()
		return replyWrong
	}
	str := e.strVal
	s.mu.RUnlock()

	byteIdx := int(offset / 8)
	if byteIdx >= len(str) {
		return replyZero
	}
	mask := byte(1 << (7 - uint(offset%8)))
	if str[byteIdx]&mask != 0 {
		return replyOne
	}
	return replyZero
}

func (s *Store) cmdBitCount(ctx execContext, args []string) Reply {
	if len(args) == 0 {
		return wrongArgs("bitcount")
	}
	if len(args) != 1 && len(args) != 3 && len(args) != 4 {
		return ErrorReply("ERR syntax error")
	}

	var (
		hasRange bool
		start    int64
		end      int64
		bitMode  bool
	)
	if len(args) >= 3 {
		hasRange = true
		var err1, err2 error
		start, err1 = strconv.ParseInt(args[1], 10, 64)
		end, err2 = strconv.ParseInt(args[2], 10, 64)
		if err1 != nil || err2 != nil {
			return ErrorReply("ERR value is not an integer or out of range")
		}
		if len(args) == 4 {
			switch strings.ToUpper(args[3]) {
			case "BYTE":
				bitMode = false
			case "BIT":
				bitMode = true
			default:
				return ErrorReply("ERR syntax error")
			}
		}
	}

	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return replyZero
	}
	if e.kind != kindString {
		s.mu.RUnlock()
		return replyWrong
	}
	str := e.strVal
	s.mu.RUnlock()

	n := int64(len(str))
	if n == 0 {
		return replyZero
	}

	if !hasRange {
		var total int64
		for i := 0; i < len(str); i++ {
			total += int64(bits.OnesCount8(str[i]))
		}
		return IntReply(total)
	}

	if !bitMode {
		if start < 0 {
			start = n + start
		}
		if end < 0 {
			end = n + end
		}
		if start < 0 {
			start = 0
		}
		if end >= n {
			end = n - 1
		}
		if start > end || start >= n || end < 0 {
			return replyZero
		}
		var total int64
		for i := start; i <= end; i++ {
			total += int64(bits.OnesCount8(str[i]))
		}
		return IntReply(total)
	}

	// BIT mode
	totalBits := n * 8
	if start < 0 {
		start = totalBits + start
	}
	if end < 0 {
		end = totalBits + end
	}
	if start < 0 {
		start = 0
	}
	if end >= totalBits {
		end = totalBits - 1
	}
	if start > end || start >= totalBits || end < 0 {
		return replyZero
	}

	firstByte := start / 8
	lastByte := end / 8
	startOff := uint(start % 8)
	endOff := uint(end % 8)

	if firstByte == lastByte {
		mask := byte(0xFF>>startOff) & byte(0xFF<<(7-endOff))
		return IntReply(int64(bits.OnesCount8(str[firstByte] & mask)))
	}

	var total int64
	total += int64(bits.OnesCount8(str[firstByte] & byte(0xFF>>startOff)))
	for i := firstByte + 1; i < lastByte; i++ {
		total += int64(bits.OnesCount8(str[i]))
	}
	total += int64(bits.OnesCount8(str[lastByte] & byte(0xFF<<(7-endOff))))
	return IntReply(total)
}

func (s *Store) cmdBitPos(ctx execContext, args []string) Reply {
	if len(args) < 2 {
		return wrongArgs("bitpos")
	}
	if len(args) > 5 {
		return ErrorReply("ERR syntax error")
	}
	if args[1] != "0" && args[1] != "1" {
		return ErrorReply("ERR The bit argument must be 1 or 0.")
	}
	wantOne := args[1] == "1"

	var (
		hasStart bool
		hasEnd   bool
		start    int64
		end      int64
		bitMode  bool
	)
	if len(args) >= 3 {
		v, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			return ErrorReply("ERR value is not an integer or out of range")
		}
		start = v
		hasStart = true
	}
	if len(args) >= 4 {
		v, err := strconv.ParseInt(args[3], 10, 64)
		if err != nil {
			return ErrorReply("ERR value is not an integer or out of range")
		}
		end = v
		hasEnd = true
	}
	if len(args) == 5 {
		switch strings.ToUpper(args[4]) {
		case "BYTE":
			bitMode = false
		case "BIT":
			bitMode = true
		default:
			return ErrorReply("ERR syntax error")
		}
	}

	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		if wantOne {
			return IntReply(-1)
		}
		return replyZero
	}
	if e.kind != kindString {
		s.mu.RUnlock()
		return replyWrong
	}
	str := e.strVal
	s.mu.RUnlock()

	n := int64(len(str))
	if n == 0 {
		if wantOne {
			return IntReply(-1)
		}
		return replyZero
	}

	if !bitMode {
		if !hasStart {
			start = 0
		}
		if !hasEnd {
			end = n - 1
		}
		if start < 0 {
			start = n + start
		}
		if end < 0 {
			end = n + end
		}
		if start < 0 {
			start = 0
		}
		if end >= n {
			end = n - 1
		}
		if start > end || start >= n || end < 0 {
			return IntReply(-1)
		}

		for i := start; i <= end; i++ {
			b := str[i]
			if wantOne {
				if b != 0 {
					return IntReply(i*8 + int64(bits.LeadingZeros8(b)))
				}
			} else {
				if b != 0xFF {
					return IntReply(i*8 + int64(bits.LeadingZeros8(^b)))
				}
			}
		}
		if !wantOne && !hasEnd {
			return IntReply(n * 8)
		}
		return IntReply(-1)
	}

	// BIT mode (len(args) == 5 so start & end are always provided)
	totalBits := n * 8
	if start < 0 {
		start = totalBits + start
	}
	if end < 0 {
		end = totalBits + end
	}
	if start < 0 {
		start = 0
	}
	if end >= totalBits {
		end = totalBits - 1
	}
	if start > end || start >= totalBits || end < 0 {
		return IntReply(-1)
	}

	for pos := start; pos <= end; pos++ {
		b := str[pos/8]
		mask := byte(1 << (7 - uint(pos%8)))
		isSet := (b & mask) != 0
		if isSet == wantOne {
			return IntReply(pos)
		}
	}
	return IntReply(-1)
}

func (s *Store) cmdBitOp(ctx execContext, args []string) Reply {
	if len(args) < 3 {
		return wrongArgs("bitop")
	}
	op := strings.ToUpper(args[0])
	switch op {
	case "AND", "OR", "XOR", "NOT":
	default:
		return ErrorReply("ERR syntax error")
	}
	destKey := args[1]
	srcKeys := args[2:]
	if op == "NOT" && len(srcKeys) != 1 {
		return ErrorReply("ERR BITOP NOT must be called with a single source key.")
	}

	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	srcs := make([]string, len(srcKeys))
	maxLen := 0
	for i, k := range srcKeys {
		e, ok := s.getValidLocked(db, k, now)
		if !ok {
			continue
		}
		if e.kind != kindString {
			s.mu.Unlock()
			return replyWrong
		}
		srcs[i] = e.strVal
		if len(e.strVal) > maxLen {
			maxLen = len(e.strVal)
		}
	}

	if maxLen == 0 {
		if _, existed := db.data[destKey]; existed {
			delete(db.data, destKey)
			s.touchKeyLocked(db, destKey)
			s.mu.Unlock()
			s.recordAOF(ctx, []string{"DEL", destKey})
			return replyZero
		}
		s.mu.Unlock()
		return replyZero
	}

	res := make([]byte, maxLen)
	switch op {
	case "NOT":
		src := srcs[0]
		for i := 0; i < maxLen; i++ {
			res[i] = ^src[i]
		}
	case "AND":
		copy(res, srcs[0])
		for _, src := range srcs[1:] {
			for i := 0; i < maxLen; i++ {
				if i < len(src) {
					res[i] &= src[i]
				} else {
					res[i] = 0
				}
			}
		}
	case "OR":
		for _, src := range srcs {
			for i := 0; i < len(src); i++ {
				res[i] |= src[i]
			}
		}
	case "XOR":
		for _, src := range srcs {
			for i := 0; i < len(src); i++ {
				res[i] ^= src[i]
			}
		}
	}

	resStr := string(res)
	db.data[destKey] = &entry{kind: kindString, strVal: resStr}
	s.touchKeyLocked(db, destKey)
	s.mu.Unlock()

	s.recordAOF(ctx, []string{"SET", destKey, resStr})
	return IntReply(int64(maxLen))
}
