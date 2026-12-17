package redis

import (
	"math/rand/v2"
)

const (
	zskiplistMaxLevel = 32
	zskiplistP        = 0.25
)

// ZItem represents a scored member inside a sorted set.
type ZItem struct {
	Member string  `json:"member"`
	Score  float64 `json:"score"`
}

type zskiplistLevel struct {
	forward *zskiplistNode
	span    int
}

type zskiplistNode struct {
	member   string
	score    float64
	backward *zskiplistNode
	level    []zskiplistLevel
}

// ZSet implements a Redis-compatible sorted set using a hash map + indexed skip list.
// Lookup by member is O(1); insert, delete, rank, and range queries are O(log N + K).
type ZSet struct {
	dict   map[string]float64
	header *zskiplistNode
	tail   *zskiplistNode
	length int
	level  int
}

func newZSet() *ZSet {
	return &ZSet{
		dict:   make(map[string]float64),
		header: newZSkipListNode(zskiplistMaxLevel, 0, ""),
		level:  1,
	}
}

func newZSkipListNode(level int, score float64, member string) *zskiplistNode {
	return &zskiplistNode{
		member: member,
		score:  score,
		level:  make([]zskiplistLevel, level),
	}
}

func randomLevel() int {
	lvl := 1
	for lvl < zskiplistMaxLevel && rand.Float64() < zskiplistP {
		lvl++
	}
	return lvl
}

func (z *ZSet) Len() int { return z.length }

func (z *ZSet) Score(member string) (float64, bool) {
	s, ok := z.dict[member]
	return s, ok
}

// Add inserts or updates a member's score. Returns (added, changed).
func (z *ZSet) Add(score float64, member string) (bool, bool) {
	if oldScore, exists := z.dict[member]; exists {
		if oldScore == score {
			return false, false
		}
		z.deleteNode(oldScore, member)
		z.insertNode(score, member)
		z.dict[member] = score
		return false, true
	}
	z.insertNode(score, member)
	z.dict[member] = score
	return true, true
}

// Remove deletes a member and reports whether it existed.
func (z *ZSet) Remove(member string) bool {
	score, exists := z.dict[member]
	if !exists {
		return false
	}
	z.deleteNode(score, member)
	delete(z.dict, member)
	return true
}

// Rank returns the 0-based ascending rank of member, or -1 if absent.
func (z *ZSet) Rank(member string) int {
	score, exists := z.dict[member]
	if !exists {
		return -1
	}
	rank := 0
	x := z.header
	for i := z.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil &&
			(x.level[i].forward.score < score ||
				(x.level[i].forward.score == score && x.level[i].forward.member <= member)) {
			rank += x.level[i].span
			x = x.level[i].forward
		}
		if x != z.header && x.member == member {
			return rank - 1
		}
	}
	return -1
}

// RangeByRank returns items in inclusive [start, stop] rank range (supports negative indices).
func (z *ZSet) RangeByRank(start, stop int, reverse bool) []ZItem {
	if z.length == 0 {
		return nil
	}
	if start < 0 {
		start = z.length + start
	}
	if stop < 0 {
		stop = z.length + stop
	}
	if start < 0 {
		start = 0
	}
	if stop >= z.length {
		stop = z.length - 1
	}
	if start > stop || start >= z.length {
		return nil
	}

	count := stop - start + 1
	out := make([]ZItem, 0, count)
	if !reverse {
		node := z.nodeByRank(start + 1)
		for i := 0; i < count && node != nil; i++ {
			out = append(out, ZItem{Member: node.member, Score: node.score})
			node = node.level[0].forward
		}
	} else {
		node := z.nodeByRank(z.length - start)
		for i := 0; i < count && node != nil; i++ {
			out = append(out, ZItem{Member: node.member, Score: node.score})
			node = node.backward
		}
	}
	return out
}

// RangeByScore returns items whose score is within the given bounds.
func (z *ZSet) RangeByScore(minScore float64, minExclusive bool, maxScore float64, maxExclusive bool, offset, count int) []ZItem {
	if z.length == 0 {
		return nil
	}
	if minScore > maxScore || (minScore == maxScore && (minExclusive || maxExclusive)) {
		return nil
	}
	if count == 0 || offset < 0 {
		return nil
	}

	x := z.header
	for i := z.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil && !meetsMin(x.level[i].forward.score, minScore, minExclusive) {
			x = x.level[i].forward
		}
	}
	x = x.level[0].forward

	var out []ZItem
	skipped := 0
	for x != nil && meetsMax(x.score, maxScore, maxExclusive) {
		if skipped < offset {
			skipped++
			x = x.level[0].forward
			continue
		}
		out = append(out, ZItem{Member: x.member, Score: x.score})
		if count >= 0 && len(out) >= count {
			break
		}
		x = x.level[0].forward
	}
	return out
}

// RevRangeByScore returns items in descending score order within [minScore, maxScore].
func (z *ZSet) RevRangeByScore(maxScore float64, maxExclusive bool, minScore float64, minExclusive bool, offset, count int) []ZItem {
	if z.length == 0 {
		return nil
	}
	if minScore > maxScore || (minScore == maxScore && (minExclusive || maxExclusive)) {
		return nil
	}
	if count == 0 || offset < 0 {
		return nil
	}

	// Find the last node whose score satisfies meetsMax.
	x := z.header
	for i := z.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil && meetsMax(x.level[i].forward.score, maxScore, maxExclusive) {
			x = x.level[i].forward
		}
	}
	if x == z.header {
		return nil
	}

	var out []ZItem
	skipped := 0
	for x != nil && meetsMin(x.score, minScore, minExclusive) {
		if skipped < offset {
			skipped++
			x = x.backward
			continue
		}
		out = append(out, ZItem{Member: x.member, Score: x.score})
		if count >= 0 && len(out) >= count {
			break
		}
		x = x.backward
	}
	return out
}

// Clone returns a deep copy of the sorted set.
func (z *ZSet) Clone() *ZSet {
	cp := newZSet()
	for node := z.header.level[0].forward; node != nil; node = node.level[0].forward {
		cp.Add(node.score, node.member)
	}
	return cp
}

// CountByScore counts members within the specified score bounds.
func (z *ZSet) CountByScore(minScore float64, minExclusive bool, maxScore float64, maxExclusive bool) int {
	return len(z.RangeByScore(minScore, minExclusive, maxScore, maxExclusive, 0, -1))
}

// All returns all members sorted ascending.
func (z *ZSet) All() []ZItem {
	return z.RangeByRank(0, -1, false)
}

func meetsMin(v, min float64, exclusive bool) bool {
	if exclusive {
		return v > min
	}
	return v >= min
}

func meetsMax(v, max float64, exclusive bool) bool {
	if exclusive {
		return v < max
	}
	return v <= max
}

func (z *ZSet) nodeByRank(rank int) *zskiplistNode {
	if rank < 1 || rank > z.length {
		return nil
	}
	traversed := 0
	x := z.header
	for i := z.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil && traversed+x.level[i].span <= rank {
			traversed += x.level[i].span
			x = x.level[i].forward
		}
		if traversed == rank {
			return x
		}
	}
	return nil
}

func (z *ZSet) insertNode(score float64, member string) *zskiplistNode {
	var update [zskiplistMaxLevel]*zskiplistNode
	var rank [zskiplistMaxLevel]int

	x := z.header
	for i := z.level - 1; i >= 0; i-- {
		if i == z.level-1 {
			rank[i] = 0
		} else {
			rank[i] = rank[i+1]
		}
		for x.level[i].forward != nil &&
			(x.level[i].forward.score < score ||
				(x.level[i].forward.score == score && x.level[i].forward.member < member)) {
			rank[i] += x.level[i].span
			x = x.level[i].forward
		}
		update[i] = x
	}

	lvl := randomLevel()
	if lvl > z.level {
		for i := z.level; i < lvl; i++ {
			rank[i] = 0
			update[i] = z.header
			update[i].level[i].span = z.length
		}
		z.level = lvl
	}

	x = newZSkipListNode(lvl, score, member)
	for i := 0; i < lvl; i++ {
		x.level[i].forward = update[i].level[i].forward
		update[i].level[i].forward = x

		x.level[i].span = update[i].level[i].span - (rank[0] - rank[i])
		update[i].level[i].span = (rank[0] - rank[i]) + 1
	}
	for i := lvl; i < z.level; i++ {
		update[i].level[i].span++
	}

	if update[0] != z.header {
		x.backward = update[0]
	}
	if x.level[0].forward != nil {
		x.level[0].forward.backward = x
	} else {
		z.tail = x
	}
	z.length++
	return x
}

func (z *ZSet) deleteNode(score float64, member string) {
	var update [zskiplistMaxLevel]*zskiplistNode
	x := z.header
	for i := z.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil &&
			(x.level[i].forward.score < score ||
				(x.level[i].forward.score == score && x.level[i].forward.member < member)) {
			x = x.level[i].forward
		}
		update[i] = x
	}
	x = x.level[0].forward
	if x == nil || x.score != score || x.member != member {
		return
	}
	for i := 0; i < z.level; i++ {
		if update[i].level[i].forward == x {
			update[i].level[i].span += x.level[i].span - 1
			update[i].level[i].forward = x.level[i].forward
		} else {
			update[i].level[i].span--
		}
	}
	if x.level[0].forward != nil {
		x.level[0].forward.backward = x.backward
	} else {
		z.tail = x.backward
	}
	for z.level > 1 && z.header.level[z.level-1].forward == nil {
		z.level--
	}
	z.length--
}
