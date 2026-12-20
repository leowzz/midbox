package redis

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"
)

// SnapshotCommands serializes all live entries across all DBs into minimal RESP commands for AOF rewrite.
func (s *Store) SnapshotCommands() [][]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshotCommandsLocked()
}

// SnapshotForRewrite atomically starts an AOF rewrite under Store.mu.RLock and captures all live
// commands at that exact boundary. Because every mutating command appends to AOF while holding
// Store.mu.Lock, no write can slip between the snapshot and the rewrite delta buffer.
func (s *Store) SnapshotForRewrite(begin func() error) ([][]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := begin(); err != nil {
		return nil, err
	}
	return s.snapshotCommandsLocked(), nil
}

// StartBackgroundRewrite initiates a non-blocking Snapshot + Delta AOF rewrite in a background goroutine.
// Returns a typed error if AOF is disabled, closed, unavailable, or a rewrite is already in progress.
func (s *Store) StartBackgroundRewrite(onDone func(error)) error {
	return s.startBackgroundRewrite("manual", onDone)
}

func (s *Store) startBackgroundRewrite(trigger string, onDone func(error)) error {
	if s.aof == nil {
		return errAOFUnavailable
	}
	beforeStats := s.aof.Stats()
	start := time.Now()
	cmds, err := s.SnapshotForRewrite(s.aof.BeginRewrite)
	if err != nil {
		return err
	}
	s.logger.Info("aof.rewrite.started", fmt.Sprintf("AOF rewrite started (%s)", trigger), map[string]any{
		"trigger":    trigger,
		"size_bytes": beforeStats.FileSize,
		"base_bytes": beforeStats.BaseSize,
	})
	go func() {
		afterBytes, completed, rerr := s.aof.finishRewriteWithStats(cmds)
		if rerr != nil {
			s.logger.Error("aof.rewrite.failed", fmt.Sprintf("AOF rewrite failed (%s): %v", trigger, rerr), map[string]any{
				"trigger": trigger,
				"err":     rerr.Error(),
			})
		} else if completed {
			s.logger.Info("aof.rewrite.completed", fmt.Sprintf("AOF rewrite completed (%s)", trigger), map[string]any{
				"trigger":      trigger,
				"before_bytes": beforeStats.FileSize,
				"after_bytes":  afterBytes,
				"duration_ms":  time.Since(start).Milliseconds(),
				"keys":         s.TotalKeys(),
			})
		}
		if onDone != nil {
			onDone(rerr)
		}
	}()
	return nil
}

// RewriteAOFSync performs a synchronous Snapshot + Delta AOF rewrite. If a background rewrite
// is already in progress, it safely awaits that rewrite's completion instead of colliding on
// the temp file; because deltas capture every write up to swap time, awaiting guarantees all
// prior writes are included in the compacted AOF.
func (s *Store) RewriteAOFSync(ctx context.Context) error {
	if s.aof == nil {
		return nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		beforeStats := s.aof.Stats()
		start := time.Now()
		cmds, err := s.SnapshotForRewrite(s.aof.BeginRewrite)
		if err == nil {
			s.logger.Info("aof.rewrite.started", "AOF rewrite started (manual)", map[string]any{
				"trigger":    "manual",
				"size_bytes": beforeStats.FileSize,
				"base_bytes": beforeStats.BaseSize,
			})
			afterBytes, completed, rerr := s.aof.finishRewriteWithStats(cmds)
			if rerr != nil {
				s.logger.Error("aof.rewrite.failed", fmt.Sprintf("AOF rewrite failed (manual): %v", rerr), map[string]any{
					"trigger": "manual",
					"err":     rerr.Error(),
				})
			} else if completed {
				s.logger.Info("aof.rewrite.completed", "AOF rewrite completed (manual)", map[string]any{
					"trigger":      "manual",
					"before_bytes": beforeStats.FileSize,
					"after_bytes":  afterBytes,
					"duration_ms":  time.Since(start).Milliseconds(),
					"keys":         s.TotalKeys(),
				})
			}
			return rerr
		}
		if errors.Is(err, errAOFClosed) {
			return nil
		}
		if !errors.Is(err, errAOFRewriteInProgress) {
			return err
		}
		waiter, werr := s.aof.currentRewriteWaiter()
		if errors.Is(werr, errAOFClosed) {
			return nil
		}
		if werr != nil {
			return werr
		}
		if waiter == nil {
			continue
		}
		select {
		case <-waiter.done:
			return waiter.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (s *Store) snapshotCommandsLocked() [][]string {
	now := time.Now().UnixMilli()
	var cmds [][]string

	for dbIdx, db := range s.dbs {
		if len(db.data) == 0 {
			continue
		}
		var dbCmds [][]string
		for k, e := range db.data {
			if e.expireAt > 0 && now >= e.expireAt {
				continue
			}
			switch e.kind {
			case kindString:
				dbCmds = append(dbCmds, []string{"SET", k, e.strVal})
			case kindHash:
				if len(e.hashVal) > 0 {
					cmd := make([]string, 0, 2+len(e.hashVal)*2)
					cmd = append(cmd, "HSET", k)
					for fk, fv := range e.hashVal {
						cmd = append(cmd, fk, fv)
					}
					dbCmds = append(dbCmds, cmd)
				}
			case kindList:
				if len(e.listVal) > 0 {
					cmd := make([]string, 0, 2+len(e.listVal))
					cmd = append(cmd, "RPUSH", k)
					cmd = append(cmd, e.listVal...)
					dbCmds = append(dbCmds, cmd)
				}
			case kindSet:
				if len(e.setVal) > 0 {
					cmd := make([]string, 0, 2+len(e.setVal))
					cmd = append(cmd, "SADD", k)
					for m := range e.setVal {
						cmd = append(cmd, m)
					}
					dbCmds = append(dbCmds, cmd)
				}
			case kindZSet:
				items := e.zsetVal.All()
				if len(items) > 0 {
					cmd := make([]string, 0, 2+len(items)*2)
					cmd = append(cmd, "ZADD", k)
					for _, it := range items {
						cmd = append(cmd, formatFloat(it.Score), it.Member)
					}
					dbCmds = append(dbCmds, cmd)
				}
			case kindStream:
				entryPrevID := make(map[streamID]streamID, len(e.streamVal.entries))
				var prev streamID
				for _, se := range e.streamVal.entries {
					cmd := make([]string, 0, 3+len(se.fields))
					cmd = append(cmd, "XADD", k, se.id.String())
					cmd = append(cmd, se.fields...)
					dbCmds = append(dbCmds, cmd)
					entryPrevID[se.id] = prev
					prev = se.id
				}
				grpNames := make([]string, 0, len(e.streamVal.groups))
				for gn := range e.streamVal.groups {
					grpNames = append(grpNames, gn)
				}
				sort.Strings(grpNames)
				for _, gn := range grpNames {
					grp := e.streamVal.groups[gn]
					if len(grp.pel) == 0 {
						dbCmds = append(dbCmds, []string{"XGROUP", "CREATE", k, grp.name, grp.lastDeliveredID.String(), "MKSTREAM"})
						continue
					}
					dbCmds = append(dbCmds, []string{"XGROUP", "CREATE", k, grp.name, "0-0", "MKSTREAM"})
					pelIDs := make([]streamID, 0, len(grp.pel))
					for id := range grp.pel {
						pelIDs = append(pelIDs, id)
					}
					sort.Slice(pelIDs, func(i, j int) bool { return pelIDs[i].Compare(pelIDs[j]) < 0 })
					for _, id := range pelIDs {
						pe := grp.pel[id]
						if pID, exists := entryPrevID[id]; exists {
							dbCmds = append(dbCmds,
								[]string{"XGROUP", "SETID", k, grp.name, pID.String()},
								[]string{"XREADGROUP", "GROUP", grp.name, pe.consumer, "COUNT", "1", "STREAMS", k, ">"},
							)
						}
					}
					dbCmds = append(dbCmds, []string{"XGROUP", "SETID", k, grp.name, grp.lastDeliveredID.String()})
				}
			}
			if e.expireAt > 0 {
				dbCmds = append(dbCmds, []string{"PEXPIREAT", k, strconv.FormatInt(e.expireAt, 10)})
			}
		}
		if len(dbCmds) > 0 {
			cmds = append(cmds, []string{"SELECT", strconv.Itoa(dbIdx)})
			cmds = append(cmds, dbCmds...)
		}
	}
	return cmds
}

// KeySummary describes one key for the unified console browser.
type KeySummary struct {
	Key    string `json:"key"`
	Type   string `json:"type"`
	TTL    int64  `json:"ttl"` // seconds; -1 no expiry
	Length int    `json:"length"`
}

// BrowseKeys returns matching keys for console inspection.
func (s *Store) BrowseKeys(dbIdx int, pattern string, limit int) ([]KeySummary, int) {
	if pattern == "" {
		pattern = "*"
	}
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now().UnixMilli()
	db := s.dbLocked(dbIdx)
	matched := make([]string, 0, len(db.data))
	for k, e := range db.data {
		if e.expireAt > 0 && now >= e.expireAt {
			continue
		}
		if globMatch(pattern, k) {
			matched = append(matched, k)
		}
	}
	sort.Strings(matched)
	total := len(matched)
	if len(matched) > limit {
		matched = matched[:limit]
	}

	out := make([]KeySummary, 0, len(matched))
	for _, k := range matched {
		e := db.data[k]
		ttl := int64(-1)
		if e.expireAt > 0 {
			rem := (e.expireAt - now + 999) / 1000
			if rem < 0 {
				rem = 0
			}
			ttl = rem
		}
		out = append(out, KeySummary{
			Key:    k,
			Type:   string(e.kind),
			TTL:    ttl,
			Length: entryLength(e),
		})
	}
	return out, total
}

// InspectKey returns full structured value details for one key.
func (s *Store) InspectKey(dbIdx int, key string) (map[string]any, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now().UnixMilli()
	e, ok := s.dbLocked(dbIdx).data[key]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		return nil, false
	}
	ttl := int64(-1)
	if e.expireAt > 0 {
		rem := (e.expireAt - now + 999) / 1000
		if rem < 0 {
			rem = 0
		}
		ttl = rem
	}
	var val any
	switch e.kind {
	case kindString:
		val = e.strVal
	case kindHash:
		cp := make(map[string]string, len(e.hashVal))
		for k, v := range e.hashVal {
			cp[k] = v
		}
		val = cp
	case kindList:
		cp := make([]string, len(e.listVal))
		copy(cp, e.listVal)
		val = cp
	case kindSet:
		members := make([]string, 0, len(e.setVal))
		for m := range e.setVal {
			members = append(members, m)
		}
		sort.Strings(members)
		val = members
	case kindZSet:
		val = e.zsetVal.All()
	case kindStream:
		items := make([]map[string]any, 0, len(e.streamVal.entries))
		for _, se := range e.streamVal.entries {
			fields := make(map[string]string, len(se.fields)/2)
			for i := 0; i+1 < len(se.fields); i += 2 {
				fields[se.fields[i]] = se.fields[i+1]
			}
			items = append(items, map[string]any{
				"id":     se.id.String(),
				"fields": fields,
			})
		}
		val = items
	}
	return map[string]any{
		"key":    key,
		"type":   string(e.kind),
		"ttl":    ttl,
		"length": entryLength(e),
		"value":  val,
	}, true
}

func entryLength(e *entry) int {
	switch e.kind {
	case kindString:
		return len(e.strVal)
	case kindHash:
		return len(e.hashVal)
	case kindList:
		return len(e.listVal)
	case kindSet:
		return len(e.setVal)
	case kindZSet:
		return e.zsetVal.Len()
	case kindStream:
		return len(e.streamVal.entries)
	default:
		return 0
	}
}
