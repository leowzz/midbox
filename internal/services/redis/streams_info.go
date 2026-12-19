package redis

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// XINFO STREAM key
// XINFO GROUPS key
// XINFO CONSUMERS key group
// XINFO HELP
func (s *Store) cmdXInfo(ctx execContext, args []string) Reply {
	if len(args) == 0 {
		return wrongArgs("xinfo")
	}
	sub := strings.ToUpper(args[0])
	switch sub {
	case "HELP":
		return ArrayReply([]Reply{
			BulkString("XINFO <subcommand> [<arg> [value] [opt] ...]. Subcommands are:"),
			BulkString("CONSUMERS <key> <groupname>"),
			BulkString("    Show consumers of <groupname>."),
			BulkString("GROUPS <key>"),
			BulkString("    Show the stream consumer groups."),
			BulkString("STREAM <key>"),
			BulkString("    Show information about the stream."),
			BulkString("HELP"),
			BulkString("    Print this help."),
		})
	case "STREAM":
		if len(args) < 2 {
			return wrongArgs("xinfo|stream")
		}
		return s.cmdXInfoStream(ctx, args[1])
	case "GROUPS":
		if len(args) != 2 {
			return wrongArgs("xinfo|groups")
		}
		return s.cmdXInfoGroups(ctx, args[1])
	case "CONSUMERS":
		if len(args) != 3 {
			return wrongArgs("xinfo|consumers")
		}
		return s.cmdXInfoConsumers(ctx, args[1], args[2])
	default:
		return ErrorReply(fmt.Sprintf("ERR unknown subcommand '%s'. Try XINFO HELP.", args[0]))
	}
}

func (s *Store) cmdXInfoStream(ctx execContext, key string) Reply {
	now := time.Now().UnixMilli()
	s.mu.RLock()
	defer s.mu.RUnlock()

	db := s.dbLocked(ctx.db)
	e, ok := db.data[key]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		return ErrorReply("ERR no such key")
	}
	if e.kind != kindStream {
		return replyWrong
	}
	st := e.streamVal

	radixKeys := int64(0)
	radixNodes := int64(1)
	if len(st.entries) > 0 {
		radixKeys = 1
		radixNodes = 2
	}

	var firstEntry, lastEntry Reply = NullBulk(), NullBulk()
	if len(st.entries) > 0 {
		firstEntry = formatStreamEntry(st.entries[0])
		lastEntry = formatStreamEntry(st.entries[len(st.entries)-1])
	}

	return ArrayReply([]Reply{
		BulkString("length"), IntReply(int64(len(st.entries))),
		BulkString("radix-tree-keys"), IntReply(radixKeys),
		BulkString("radix-tree-nodes"), IntReply(radixNodes),
		BulkString("last-generated-id"), BulkString(st.lastID.String()),
		BulkString("groups"), IntReply(int64(len(st.groups))),
		BulkString("first-entry"), firstEntry,
		BulkString("last-entry"), lastEntry,
	})
}

func (s *Store) cmdXInfoGroups(ctx execContext, key string) Reply {
	now := time.Now().UnixMilli()
	s.mu.RLock()
	defer s.mu.RUnlock()

	db := s.dbLocked(ctx.db)
	e, ok := db.data[key]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		return ErrorReply("ERR no such key")
	}
	if e.kind != kindStream {
		return replyWrong
	}
	st := e.streamVal

	names := make([]string, 0, len(st.groups))
	for name := range st.groups {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]Reply, 0, len(names))
	for _, name := range names {
		grp := st.groups[name]
		out = append(out, ArrayReply([]Reply{
			BulkString("name"), BulkString(grp.name),
			BulkString("consumers"), IntReply(int64(len(grp.consumers))),
			BulkString("pending"), IntReply(int64(len(grp.pel))),
			BulkString("last-delivered-id"), BulkString(grp.lastDeliveredID.String()),
		}))
	}
	return ArrayReply(out)
}

func (s *Store) cmdXInfoConsumers(ctx execContext, key, group string) Reply {
	now := time.Now().UnixMilli()
	s.mu.RLock()
	defer s.mu.RUnlock()

	db := s.dbLocked(ctx.db)
	e, ok := db.data[key]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		return ErrorReply("ERR no such key")
	}
	if e.kind != kindStream {
		return replyWrong
	}
	grp, exists := e.streamVal.groups[group]
	if !exists {
		return ErrorReply(fmt.Sprintf("NOGROUP No such consumer group '%s' for key name '%s'", group, key))
	}

	names := make([]string, 0, len(grp.consumers))
	for name := range grp.consumers {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]Reply, 0, len(names))
	for _, name := range names {
		ids := grp.consumers[name]
		var latestDelivery int64
		for id := range ids {
			if pe, ok := grp.pel[id]; ok && pe.deliveryTime > latestDelivery {
				latestDelivery = pe.deliveryTime
			}
		}
		var idle int64
		if latestDelivery > 0 && now > latestDelivery {
			idle = now - latestDelivery
		}
		out = append(out, ArrayReply([]Reply{
			BulkString("name"), BulkString(name),
			BulkString("pending"), IntReply(int64(len(ids))),
			BulkString("idle"), IntReply(idle),
		}))
	}
	return ArrayReply(out)
}
