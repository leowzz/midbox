package redis

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/leo/midbox/internal/core"
)

const redisDigestKeyCap = 2000

// CaptureStateDigest implements core.StateDigestProvider for Redis.
func (s *Service) CaptureStateDigest(_ context.Context) (map[string]any, error) {
	s.mu.Lock()
	store := s.store
	s.mu.Unlock()
	if store == nil {
		return nil, fmt.Errorf("redis service is not running")
	}

	nowMs := time.Now().UnixMilli()
	keysMap := make(map[string]any)
	truncated := false

	store.mu.RLock()
	for dbIdx, db := range store.dbs {
		if len(keysMap) >= redisDigestKeyCap {
			truncated = true
			break
		}
		keyNames := make([]string, 0, len(db.data))
		for k := range db.data {
			keyNames = append(keyNames, k)
		}
		sort.Strings(keyNames)
		for _, k := range keyNames {
			e := db.data[k]
			if e == nil || (e.expireAt > 0 && nowMs >= e.expireAt) {
				continue
			}
			if len(keysMap) >= redisDigestKeyCap {
				truncated = true
				break
			}
			h := hashRedisEntry(e)
			keysMap[fmt.Sprintf("db%d:%s", dbIdx, k)] = fmt.Sprintf("%s:%s", e.kind, h)
		}
	}
	store.mu.RUnlock()

	return map[string]any{
		"keys":      keysMap,
		"truncated": truncated,
	}, nil
}

// ScanCanaries implements core.CanaryScanner across key names and values in all Redis DBs.
func (s *Service) ScanCanaries(_ context.Context, canaries []string, limit int) ([]core.CanaryHit, error) {
	s.mu.Lock()
	store := s.store
	s.mu.Unlock()
	if store == nil {
		return nil, fmt.Errorf("redis service is not running")
	}
	if limit <= 0 {
		limit = 50
	}
	if len(canaries) == 0 {
		return nil, nil
	}

	nowMs := time.Now().UnixMilli()
	lowerCanaries := make([]string, len(canaries))
	for i, c := range canaries {
		lowerCanaries[i] = strings.ToLower(c)
	}

	var hits []core.CanaryHit
	check := func(loc, text string) {
		if len(hits) >= limit || text == "" {
			return
		}
		low := strings.ToLower(text)
		for i, c := range canaries {
			if len(hits) >= limit {
				break
			}
			if strings.Contains(low, lowerCanaries[i]) {
				snip := text
				if runes := []rune(snip); len(runes) > 120 {
					snip = string(runes[:120]) + "..."
				}
				hits = append(hits, core.CanaryHit{
					Canary:   c,
					Location: loc,
					Snippet:  snip,
				})
			}
		}
	}

	store.mu.RLock()
	defer store.mu.RUnlock()
	for dbIdx, db := range store.dbs {
		if len(hits) >= limit {
			break
		}
		for k, e := range db.data {
			if len(hits) >= limit {
				break
			}
			if e == nil || (e.expireAt > 0 && nowMs >= e.expireAt) {
				continue
			}
			loc := fmt.Sprintf("redis:db%d:%s", dbIdx, k)
			check(loc, k)
			switch e.kind {
			case kindString:
				check(loc, e.strVal)
			case kindHash:
				for fk, fv := range e.hashVal {
					check(loc+"."+fk, fk+"="+fv)
				}
			case kindList:
				for _, item := range e.listVal {
					check(loc, item)
				}
			case kindSet:
				for member := range e.setVal {
					check(loc, member)
				}
			case kindZSet:
				if e.zsetVal != nil {
					for _, zi := range e.zsetVal.All() {
						check(loc, zi.Member)
					}
				}
			}
		}
	}
	return hits, nil
}

func hashRedisEntry(e *entry) string {
	h := sha256.New()
	_, _ = h.Write([]byte(e.kind))
	_, _ = h.Write([]byte{0})
	switch e.kind {
	case kindString:
		_, _ = h.Write([]byte(e.strVal))
	case kindHash:
		keys := make([]string, 0, len(e.hashVal))
		for k := range e.hashVal {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			_, _ = h.Write([]byte(k + "=" + e.hashVal[k] + "\n"))
		}
	case kindList:
		for _, v := range e.listVal {
			_, _ = h.Write([]byte(v + "\n"))
		}
	case kindSet:
		members := make([]string, 0, len(e.setVal))
		for m := range e.setVal {
			members = append(members, m)
		}
		sort.Strings(members)
		for _, m := range members {
			_, _ = h.Write([]byte(m + "\n"))
		}
	case kindZSet:
		if e.zsetVal != nil {
			for _, zi := range e.zsetVal.All() {
				_, _ = fmt.Fprintf(h, "%s:%g\n", zi.Member, zi.Score)
			}
		}
	case kindStream:
		if e.streamVal != nil {
			_, _ = fmt.Fprintf(h, "len=%d", len(e.streamVal.entries))
		}
	}
	return hex.EncodeToString(h.Sum(nil)[:8])
}
