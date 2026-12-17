package mqtt

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
)

var (
	ErrInvalidTopicFilter = errors.New("mqtt: invalid topic filter")
	ErrInvalidTopicName   = errors.New("mqtt: invalid publish topic name")
)

// ParseSharedFilter parses MQTT 5.0 shared subscription filters of the form "$share/{group}/{filter}".
// If filter is not a shared subscription, isShared is false and realFilter equals filter.
func ParseSharedFilter(filter string) (isShared bool, group string, realFilter string, err error) {
	if !strings.HasPrefix(filter, "$share/") {
		return false, "", filter, nil
	}
	rest := filter[len("$share/"):]
	idx := strings.IndexByte(rest, '/')
	if idx <= 0 || idx == len(rest)-1 {
		return false, "", "", ErrInvalidTopicFilter
	}
	group = rest[:idx]
	realFilter = rest[idx+1:]
	if strings.ContainsAny(group, "+#") {
		return false, "", "", ErrInvalidTopicFilter
	}
	return true, group, realFilter, nil
}

// ValidateTopicFilter validates an MQTT 3.1.1 / 5.0 topic filter (including $share/).
func ValidateTopicFilter(filter string) error {
	if filter == "" {
		return ErrInvalidTopicFilter
	}
	_, _, realFilter, err := ParseSharedFilter(filter)
	if err != nil {
		return err
	}
	if realFilter == "" {
		return ErrInvalidTopicFilter
	}
	levels := strings.Split(realFilter, "/")
	for i, lvl := range levels {
		if strings.ContainsRune(lvl, '#') {
			if lvl != "#" || i != len(levels)-1 {
				return ErrInvalidTopicFilter
			}
		}
		if strings.ContainsRune(lvl, '+') && lvl != "+" {
			return ErrInvalidTopicFilter
		}
	}
	return nil
}

// ValidatePublishTopic validates a publish topic name (must be non-empty and contain no wildcards).
func ValidatePublishTopic(topic string) error {
	if topic == "" || strings.ContainsAny(topic, "+#") {
		return ErrInvalidTopicName
	}
	return nil
}

// MatchTopicFilter reports whether topic matches an MQTT topic filter (supporting +, #, and $ prefix rule).
func MatchTopicFilter(filter, topic string) bool {
	if filter == "" || topic == "" {
		return false
	}
	_, _, realFilter, err := ParseSharedFilter(filter)
	if err != nil {
		return false
	}
	// MQTT §4.7.2: topics starting with '$' MUST NOT match root '#' or '+' wildcards.
	if topic[0] == '$' && (realFilter[0] == '#' || realFilter[0] == '+') {
		return false
	}
	fLevels := strings.Split(realFilter, "/")
	tLevels := strings.Split(topic, "/")

	fi, ti := 0, 0
	for fi < len(fLevels) && ti < len(tLevels) {
		fl := fLevels[fi]
		if fl == "#" {
			return true
		}
		if fl != "+" && fl != tLevels[ti] {
			return false
		}
		fi++
		ti++
	}
	if fi == len(fLevels) && ti == len(tLevels) {
		return true
	}
	// Parent-level match: "a/b/#" matches "a/b"
	if ti == len(tLevels) && fi == len(fLevels)-1 && fLevels[fi] == "#" {
		return true
	}
	return false
}

// MatchedSub represents a subscriber selected to receive a published message.
type MatchedSub struct {
	ClientID          string
	QoS               byte
	NoLocal           bool
	RetainAsPublished bool
	SubID             uint32
}

type sharedMember struct {
	clientID string
	opt      SubOption
}

type sharedGroup struct {
	members []sharedMember
	rr      atomic.Uint64
}

func (g *sharedGroup) upsert(clientID string, opt SubOption) {
	for i := range g.members {
		if g.members[i].clientID == clientID {
			g.members[i].opt = opt
			return
		}
	}
	g.members = append(g.members, sharedMember{clientID: clientID, opt: opt})
}

func (g *sharedGroup) remove(clientID string) bool {
	for i := range g.members {
		if g.members[i].clientID == clientID {
			g.members = append(g.members[:i], g.members[i+1:]...)
			return true
		}
	}
	return false
}

func (g *sharedGroup) pick(isOnline func(string) bool) (sharedMember, bool) {
	n := len(g.members)
	if n == 0 {
		return sharedMember{}, false
	}
	start := int((g.rr.Add(1) - 1) % uint64(n))
	if isOnline != nil {
		for offset := 0; offset < n; offset++ {
			m := g.members[(start+offset)%n]
			if isOnline(m.clientID) {
				return m, true
			}
		}
	}
	return g.members[start], true
}

type trieNode struct {
	children map[string]*trieNode
	subs     map[string]SubOption    // clientID -> SubOption (non-shared)
	shared   map[string]*sharedGroup // groupName -> sharedGroup
}

func newTrieNode() *trieNode {
	return &trieNode{}
}

func (n *trieNode) isEmpty() bool {
	return len(n.children) == 0 && len(n.subs) == 0 && len(n.shared) == 0
}

// TopicRouter is a concurrency-safe MQTT Topic Trie supporting +, #, $, and $share/ routing.
type TopicRouter struct {
	mu   sync.RWMutex
	root *trieNode
}

func NewTopicRouter() *TopicRouter {
	return &TopicRouter{root: newTrieNode()}
}

// Subscribe registers or updates clientID's subscription on filter.
func (r *TopicRouter) Subscribe(clientID string, opt SubOption) error {
	if err := ValidateTopicFilter(opt.Filter); err != nil {
		return err
	}
	isShared, group, realFilter, err := ParseSharedFilter(opt.Filter)
	if err != nil {
		return err
	}
	levels := strings.Split(realFilter, "/")

	r.mu.Lock()
	defer r.mu.Unlock()

	cur := r.root
	for _, lvl := range levels {
		if cur.children == nil {
			cur.children = make(map[string]*trieNode, 4)
		}
		next := cur.children[lvl]
		if next == nil {
			next = newTrieNode()
			cur.children[lvl] = next
		}
		cur = next
	}

	if isShared {
		if cur.shared == nil {
			cur.shared = make(map[string]*sharedGroup, 2)
		}
		sg := cur.shared[group]
		if sg == nil {
			sg = &sharedGroup{}
			cur.shared[group] = sg
		}
		sg.upsert(clientID, opt)
	} else {
		if cur.subs == nil {
			cur.subs = make(map[string]SubOption, 2)
		}
		cur.subs[clientID] = opt
	}
	return nil
}

// Unsubscribe removes clientID's subscription on filter and prunes empty trie branches.
// Returns true if a subscription existed and was removed.
func (r *TopicRouter) Unsubscribe(clientID, filter string) bool {
	isShared, group, realFilter, err := ParseSharedFilter(filter)
	if err != nil {
		return false
	}
	levels := strings.Split(realFilter, "/")

	r.mu.Lock()
	defer r.mu.Unlock()

	path := make([]*trieNode, 0, len(levels)+1)
	path = append(path, r.root)
	cur := r.root
	for _, lvl := range levels {
		if cur.children == nil {
			return false
		}
		next := cur.children[lvl]
		if next == nil {
			return false
		}
		path = append(path, next)
		cur = next
	}

	removed := false
	if isShared {
		if sg := cur.shared[group]; sg != nil {
			removed = sg.remove(clientID)
			if len(sg.members) == 0 {
				delete(cur.shared, group)
			}
		}
	} else {
		if _, ok := cur.subs[clientID]; ok {
			delete(cur.subs, clientID)
			removed = true
		}
	}
	if !removed {
		return false
	}

	// Prune empty nodes back up to root.
	for i := len(levels) - 1; i >= 0; i-- {
		child := path[i+1]
		if child.isEmpty() {
			delete(path[i].children, levels[i])
		} else {
			break
		}
	}
	return true
}

// Match returns deduplicated subscribers matching topic.
// For shared subscriptions ($share/{group}/{filter}), one subscriber per matched group is chosen via round-robin.
func (r *TopicRouter) Match(topic string, isOnline func(string) bool) []MatchedSub {
	if topic == "" {
		return nil
	}
	levels := strings.Split(topic, "/")
	isSystem := topic[0] == '$'

	r.mu.RLock()
	defer r.mu.RUnlock()

	var matched map[string]MatchedSub
	add := func(clientID string, opt SubOption) {
		if matched == nil {
			matched = make(map[string]MatchedSub, 4)
		}
		if existing, ok := matched[clientID]; ok {
			if opt.QoS > existing.QoS {
				existing.QoS = opt.QoS
			}
			if opt.RetainAsPublished {
				existing.RetainAsPublished = true
			}
			if !opt.NoLocal {
				existing.NoLocal = false
			}
			if existing.SubID == 0 && opt.SubID != 0 {
				existing.SubID = opt.SubID
			}
			matched[clientID] = existing
			return
		}
		matched[clientID] = MatchedSub{
			ClientID:          clientID,
			QoS:               opt.QoS,
			NoLocal:           opt.NoLocal,
			RetainAsPublished: opt.RetainAsPublished,
			SubID:             opt.SubID,
		}
	}

	collectNode := func(n *trieNode) {
		for cid, opt := range n.subs {
			add(cid, opt)
		}
		for _, sg := range n.shared {
			if m, ok := sg.pick(isOnline); ok {
				add(m.clientID, m.opt)
			}
		}
	}

	var walk func(node *trieNode, depth int)
	walk = func(node *trieNode, depth int) {
		if node == nil {
			return
		}
		// Check '#' wildcard child at current level (also matches parent level when depth == len(levels)).
		if !(depth == 0 && isSystem) {
			if hashNode := node.children["#"]; hashNode != nil {
				collectNode(hashNode)
			}
		}

		if depth == len(levels) {
			collectNode(node)
			return
		}

		lvl := levels[depth]
		// Exact segment match
		if exact := node.children[lvl]; exact != nil {
			walk(exact, depth+1)
		}
		// Single-level '+' wildcard match (blocked at depth 0 for '$'-prefixed topics)
		if !(depth == 0 && isSystem) {
			if plus := node.children["+"]; plus != nil {
				walk(plus, depth+1)
			}
		}
	}

	walk(r.root, 0)
	if len(matched) == 0 {
		return nil
	}
	res := make([]MatchedSub, 0, len(matched))
	for _, m := range matched {
		res = append(res, m)
	}
	return res
}

// SubscriberCount returns the number of unique subscribers currently matching topic (without advancing RR state).
func (r *TopicRouter) SubscriberCount(topic string) int {
	if topic == "" {
		return 0
	}
	levels := strings.Split(topic, "/")
	isSystem := topic[0] == '$'

	r.mu.RLock()
	defer r.mu.RUnlock()

	seen := make(map[string]struct{})
	collect := func(n *trieNode) {
		for cid := range n.subs {
			seen[cid] = struct{}{}
		}
		for _, sg := range n.shared {
			for _, m := range sg.members {
				seen[m.clientID] = struct{}{}
			}
		}
	}

	var walk func(node *trieNode, depth int)
	walk = func(node *trieNode, depth int) {
		if node == nil {
			return
		}
		if !(depth == 0 && isSystem) {
			if hashNode := node.children["#"]; hashNode != nil {
				collect(hashNode)
			}
		}
		if depth == len(levels) {
			collect(node)
			return
		}
		if exact := node.children[levels[depth]]; exact != nil {
			walk(exact, depth+1)
		}
		if !(depth == 0 && isSystem) {
			if plus := node.children["+"]; plus != nil {
				walk(plus, depth+1)
			}
		}
	}
	walk(r.root, 0)
	return len(seen)
}
