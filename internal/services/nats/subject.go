package nats

import (
	"errors"
	"sort"
	"sync"
	"sync/atomic"
)

var (
	ErrInvalidSubject    = errors.New("nats: invalid subject")
	ErrInvalidQueueGroup = errors.New("nats: invalid queue group")
	ErrInvalidSID        = errors.New("nats: invalid subscription id")
)

func hasWhitespace(s string) bool {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case ' ', '\t', '\r', '\n':
			return true
		}
	}
	return false
}

// ValidatePublishSubject checks whether subject is a valid NATS publish subject (no wildcards, no empty tokens).
func ValidatePublishSubject(subject string) error {
	if subject == "" || hasWhitespace(subject) {
		return ErrInvalidSubject
	}
	start := 0
	for i := 0; i <= len(subject); i++ {
		if i == len(subject) || subject[i] == '.' {
			if i == start {
				return ErrInvalidSubject
			}
			tok := subject[start:i]
			for j := 0; j < len(tok); j++ {
				if tok[j] == '*' || tok[j] == '>' {
					return ErrInvalidSubject
				}
			}
			start = i + 1
		}
	}
	return nil
}

// ValidateSubscribeSubject checks whether subject is a valid NATS subscription subject
// (supports '*' single-token wildcard and '>' trailing wildcard).
func ValidateSubscribeSubject(subject string) error {
	if subject == "" || hasWhitespace(subject) {
		return ErrInvalidSubject
	}
	start := 0
	for i := 0; i <= len(subject); i++ {
		if i == len(subject) || subject[i] == '.' {
			if i == start {
				return ErrInvalidSubject
			}
			tok := subject[start:i]
			for j := 0; j < len(tok); j++ {
				switch tok[j] {
				case '*':
					if len(tok) != 1 {
						return ErrInvalidSubject
					}
				case '>':
					if len(tok) != 1 || i != len(subject) {
						return ErrInvalidSubject
					}
				}
			}
			start = i + 1
		}
	}
	return nil
}

// ValidateQueueGroup checks whether a queue group name is valid.
func ValidateQueueGroup(queue string) error {
	if queue == "" || hasWhitespace(queue) {
		return ErrInvalidQueueGroup
	}
	return nil
}

// ValidateSID checks whether a subscription ID is valid.
func ValidateSID(sid string) error {
	if sid == "" || hasWhitespace(sid) {
		return ErrInvalidSID
	}
	return nil
}

// MatchSubject reports whether a concrete NATS subject matches a pattern containing '*' and '>'.
// Zero-allocation implementation following Core NATS subject matching semantics:
//   - '*' matches exactly one non-empty dot-separated token.
//   - '>' must be the final token and matches one or more remaining tokens.
func MatchSubject(pattern, subject string) bool {
	if pattern == "" || subject == "" {
		return false
	}
	pi, si := 0, 0
	plen, slen := len(pattern), len(subject)
	for {
		pEnd := pi
		for pEnd < plen && pattern[pEnd] != '.' {
			pEnd++
		}
		pTok := pattern[pi:pEnd]
		pHasMore := pEnd < plen

		if pTok == ">" {
			if pHasMore || si >= slen {
				return false
			}
			// Ensure remaining subject has no empty tokens.
			if subject[si] == '.' || subject[slen-1] == '.' {
				return false
			}
			return true
		}

		sEnd := si
		for sEnd < slen && subject[sEnd] != '.' {
			sEnd++
		}
		sTok := subject[si:sEnd]
		sHasMore := sEnd < slen

		if pTok == "" || sTok == "" {
			return false
		}
		if pTok != "*" && pTok != sTok {
			return false
		}
		if !pHasMore && !sHasMore {
			return true
		}
		if pHasMore != sHasMore {
			return false
		}
		pi = pEnd + 1
		si = sEnd + 1
	}
}

// Subscription represents an active NATS client or internal subscription registered in SubjectRouter.
type Subscription struct {
	ID         uint64
	ClientID   uint64 // 0 for internal inspector subscriptions
	ClientName string
	SID        string
	Subject    string
	QueueGroup string

	mu          sync.Mutex
	maxMsgs     int64 // 0 = unlimited
	delivered   int64
	removed     bool
	removedFlag atomic.Bool

	client    *clientConn
	onDeliver func(subject, replyTo string, rawHeaders, payload []byte)
}

// IsRemoved reports whether the subscription has been removed or exhausted its max_msgs.
func (s *Subscription) IsRemoved() bool {
	return s.removedFlag.Load()
}

// TryClaimDelivery atomically checks auto-unsubscribe limits and increments the delivered count.
// Returns allow=true if the message should be delivered, and autoUnsub=true if the subscription
// has reached max_msgs and should be removed from the router.
func (s *Subscription) TryClaimDelivery() (allow bool, autoUnsub bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.removed {
		return false, false
	}
	if s.maxMsgs > 0 && s.delivered >= s.maxMsgs {
		s.removed = true
		s.removedFlag.Store(true)
		return false, true
	}
	s.delivered++
	if s.maxMsgs > 0 && s.delivered >= s.maxMsgs {
		s.removed = true
		s.removedFlag.Store(true)
		return true, true
	}
	return true, false
}

// SetMaxMsgs applies UNSUB <sid> <max_msgs>. Returns true if the subscription should be removed immediately.
func (s *Subscription) SetMaxMsgs(max int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.removed {
		return true
	}
	if max <= 0 || s.delivered >= max {
		s.removed = true
		s.removedFlag.Store(true)
		return true
	}
	s.maxMsgs = max
	return false
}

// MarkRemoved marks the subscription inactive.
func (s *Subscription) MarkRemoved() {
	s.mu.Lock()
	s.removed = true
	s.removedFlag.Store(true)
	s.mu.Unlock()
}

// Stats returns a consistent snapshot of delivered count and max_msgs.
func (s *Subscription) Stats() (delivered int64, maxMsgs int64) {
	s.mu.Lock()
	delivered = s.delivered
	maxMsgs = s.maxMsgs
	s.mu.Unlock()
	return delivered, maxMsgs
}

// SubscriptionView is the JSON-friendly representation returned by Inspector.
type SubscriptionView struct {
	Subject        string `json:"subject"`
	QueueGroup     string `json:"queue_group"`
	SID            string `json:"sid"`
	ClientID       uint64 `json:"client_id"`
	ClientName     string `json:"client_name"`
	DeliveredCount int64  `json:"delivered_count"`
	MaxMsgs        int64  `json:"max_msgs,omitempty"`
}

type trieNode struct {
	children map[string]*trieNode
	subs     []*Subscription            // non-queue subscriptions (stable insertion order)
	queues   map[string][]*Subscription // queueGroup -> members (stable insertion order)
}

func newTrieNode() *trieNode {
	return &trieNode{}
}

func (n *trieNode) isEmpty() bool {
	return len(n.children) == 0 && len(n.subs) == 0 && len(n.queues) == 0
}

// SubjectRouter is a concurrency-safe NATS Subject Trie supporting '*', '>', and Queue Groups.
type SubjectRouter struct {
	mu      sync.RWMutex
	root    *trieNode
	queueRR map[string]*atomic.Uint64
	allSubs map[uint64]*Subscription
	nextID  atomic.Uint64
}

func NewSubjectRouter() *SubjectRouter {
	return &SubjectRouter{
		root:    newTrieNode(),
		queueRR: make(map[string]*atomic.Uint64),
		allSubs: make(map[uint64]*Subscription),
	}
}

func splitSubjectTokens(subject string, buf []string) []string {
	tokens := buf[:0]
	start := 0
	for i := 0; i <= len(subject); i++ {
		if i == len(subject) || subject[i] == '.' {
			tokens = append(tokens, subject[start:i])
			start = i + 1
		}
	}
	return tokens
}

// Subscribe inserts a subscription into the trie.
func (r *SubjectRouter) Subscribe(sub *Subscription) error {
	if err := ValidateSubscribeSubject(sub.Subject); err != nil {
		return err
	}
	if sub.QueueGroup != "" {
		if err := ValidateQueueGroup(sub.QueueGroup); err != nil {
			return err
		}
	}
	if sub.ID == 0 {
		sub.ID = r.nextID.Add(1)
	}

	var stackBuf [16]string
	tokens := splitSubjectTokens(sub.Subject, stackBuf[:])

	r.mu.Lock()
	defer r.mu.Unlock()

	cur := r.root
	for _, tok := range tokens {
		if cur.children == nil {
			cur.children = make(map[string]*trieNode, 4)
		}
		next := cur.children[tok]
		if next == nil {
			next = newTrieNode()
			cur.children[tok] = next
		}
		cur = next
	}

	if sub.QueueGroup != "" {
		if cur.queues == nil {
			cur.queues = make(map[string][]*Subscription, 2)
		}
		cur.queues[sub.QueueGroup] = append(cur.queues[sub.QueueGroup], sub)
		if _, ok := r.queueRR[sub.QueueGroup]; !ok {
			r.queueRR[sub.QueueGroup] = &atomic.Uint64{}
		}
	} else {
		cur.subs = append(cur.subs, sub)
	}
	r.allSubs[sub.ID] = sub
	return nil
}

// Unsubscribe removes a subscription from the trie and prunes empty branches.
func (r *SubjectRouter) Unsubscribe(sub *Subscription) bool {
	if sub == nil {
		return false
	}
	sub.MarkRemoved()

	var stackBuf [16]string
	tokens := splitSubjectTokens(sub.Subject, stackBuf[:])

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.allSubs[sub.ID]; !exists {
		return false
	}
	delete(r.allSubs, sub.ID)

	path := make([]*trieNode, 0, len(tokens)+1)
	path = append(path, r.root)
	cur := r.root
	for _, tok := range tokens {
		if cur.children == nil {
			return false
		}
		next := cur.children[tok]
		if next == nil {
			return false
		}
		path = append(path, next)
		cur = next
	}

	removed := false
	if sub.QueueGroup != "" {
		members := cur.queues[sub.QueueGroup]
		for i, m := range members {
			if m == sub {
				members = append(members[:i], members[i+1:]...)
				removed = true
				break
			}
		}
		if len(members) == 0 {
			delete(cur.queues, sub.QueueGroup)
		} else {
			cur.queues[sub.QueueGroup] = members
		}
	} else {
		for i, m := range cur.subs {
			if m == sub {
				cur.subs = append(cur.subs[:i], cur.subs[i+1:]...)
				removed = true
				break
			}
		}
	}

	if !removed {
		return false
	}

	for i := len(tokens) - 1; i >= 0; i-- {
		if path[i+1].isEmpty() {
			delete(path[i].children, tokens[i])
		} else {
			break
		}
	}
	return true
}

type queueCandidates struct {
	rr      *atomic.Uint64
	members []*Subscription
}

func (r *SubjectRouter) collectCandidates(subject string, excludeClientID uint64) ([]*Subscription, map[string]*queueCandidates) {
	if subject == "" {
		return nil, nil
	}
	var stackBuf [16]string
	tokens := splitSubjectTokens(subject, stackBuf[:])
	if len(tokens) == 0 {
		return nil, nil
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	var nonQueue []*Subscription
	var qGroups map[string]*queueCandidates

	collect := func(n *trieNode) {
		for _, sub := range n.subs {
			if sub.IsRemoved() || (excludeClientID != 0 && sub.ClientID == excludeClientID) {
				continue
			}
			nonQueue = append(nonQueue, sub)
		}
		for qName, members := range n.queues {
			for _, sub := range members {
				if sub.IsRemoved() || (excludeClientID != 0 && sub.ClientID == excludeClientID) {
					continue
				}
				if qGroups == nil {
					qGroups = make(map[string]*queueCandidates, 2)
				}
				qc := qGroups[qName]
				if qc == nil {
					qc = &queueCandidates{rr: r.queueRR[qName]}
					qGroups[qName] = qc
				}
				qc.members = append(qc.members, sub)
			}
		}
	}

	var walk func(node *trieNode, depth int)
	walk = func(node *trieNode, depth int) {
		if node == nil {
			return
		}
		if depth == len(tokens) {
			collect(node)
			return
		}
		// '>' matches 1 or more remaining tokens (depth < len(tokens)).
		if gt := node.children[">"]; gt != nil {
			collect(gt)
		}
		tok := tokens[depth]
		if exact := node.children[tok]; exact != nil {
			walk(exact, depth+1)
		}
		if star := node.children["*"]; star != nil {
			walk(star, depth+1)
		}
	}

	walk(r.root, 0)
	return nonQueue, qGroups
}

// Match returns all matching subscriptions for a published subject.
// Non-queue subscribers all receive the message; for each matched queue group, exactly one
// eligible subscriber is selected via round-robin.
// If excludeClientID != 0, subscriptions owned by that client are excluded (echo: false).
func (r *SubjectRouter) Match(subject string, excludeClientID uint64) []*Subscription {
	out, qGroups := r.collectCandidates(subject, excludeClientID)
	for _, qc := range qGroups {
		if len(qc.members) == 0 {
			continue
		}
		if len(qc.members) == 1 {
			out = append(out, qc.members[0])
			continue
		}
		var idx int
		if qc.rr != nil {
			idx = int((qc.rr.Add(1) - 1) % uint64(len(qc.members)))
		}
		out = append(out, qc.members[idx])
	}
	return out
}

// MatchAndClaim finds matching subscriptions and atomically claims delivery slots.
// For queue groups, if the round-robin candidate concurrently hit max_msgs, it falls back
// to the next eligible live worker in the same group so messages are never silently dropped.
func (r *SubjectRouter) MatchAndClaim(subject string, excludeClientID uint64) (claimed []*Subscription, autoUnsubs []*Subscription) {
	nonQueue, qGroups := r.collectCandidates(subject, excludeClientID)

	for _, sub := range nonQueue {
		allow, autoUnsub := sub.TryClaimDelivery()
		if allow {
			claimed = append(claimed, sub)
		}
		if autoUnsub {
			autoUnsubs = append(autoUnsubs, sub)
		}
	}

	for _, qc := range qGroups {
		n := len(qc.members)
		if n == 0 {
			continue
		}
		start := 0
		if n > 1 && qc.rr != nil {
			start = int((qc.rr.Add(1) - 1) % uint64(n))
		}
		for offset := 0; offset < n; offset++ {
			cand := qc.members[(start+offset)%n]
			allow, autoUnsub := cand.TryClaimDelivery()
			if autoUnsub {
				autoUnsubs = append(autoUnsubs, cand)
			}
			if allow {
				claimed = append(claimed, cand)
				break
			}
		}
	}

	return claimed, autoUnsubs
}

// Count returns total active subscriptions (excluding internal inspector subs).
func (r *SubjectRouter) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := 0
	for _, sub := range r.allSubs {
		if sub.ClientID != 0 {
			n++
		}
	}
	return n
}

// Snapshot returns all active client subscriptions sorted by subject, queue group, client ID, and SID.
func (r *SubjectRouter) Snapshot() []SubscriptionView {
	r.mu.RLock()
	subs := make([]*Subscription, 0, len(r.allSubs))
	for _, sub := range r.allSubs {
		if sub.ClientID == 0 {
			continue
		}
		subs = append(subs, sub)
	}
	r.mu.RUnlock()

	views := make([]SubscriptionView, 0, len(subs))
	for _, sub := range subs {
		delivered, maxMsgs := sub.Stats()
		clientName := sub.ClientName
		if sub.client != nil {
			clientName = sub.client.displayName()
		}
		views = append(views, SubscriptionView{
			Subject:        sub.Subject,
			QueueGroup:     sub.QueueGroup,
			SID:            sub.SID,
			ClientID:       sub.ClientID,
			ClientName:     clientName,
			DeliveredCount: delivered,
			MaxMsgs:        maxMsgs,
		})
	}
	sort.Slice(views, func(i, j int) bool {
		if views[i].Subject != views[j].Subject {
			return views[i].Subject < views[j].Subject
		}
		if views[i].QueueGroup != views[j].QueueGroup {
			return views[i].QueueGroup < views[j].QueueGroup
		}
		if views[i].ClientID != views[j].ClientID {
			return views[i].ClientID < views[j].ClientID
		}
		return views[i].SID < views[j].SID
	})
	return views
}

// SubscriberCount returns the number of client subscriptions matching subject (without advancing RR state).
func (r *SubjectRouter) SubscriberCount(subject string) int {
	if subject == "" {
		return 0
	}
	var stackBuf [16]string
	tokens := splitSubjectTokens(subject, stackBuf[:])

	r.mu.RLock()
	defer r.mu.RUnlock()

	count := 0
	collect := func(n *trieNode) {
		for _, sub := range n.subs {
			if sub.ClientID != 0 {
				count++
			}
		}
		for _, members := range n.queues {
			for _, sub := range members {
				if sub.ClientID != 0 {
					count++
				}
			}
		}
	}

	var walk func(node *trieNode, depth int)
	walk = func(node *trieNode, depth int) {
		if node == nil {
			return
		}
		if depth == len(tokens) {
			collect(node)
			return
		}
		if gt := node.children[">"]; gt != nil {
			collect(gt)
		}
		if exact := node.children[tokens[depth]]; exact != nil {
			walk(exact, depth+1)
		}
		if star := node.children["*"]; star != nil {
			walk(star, depth+1)
		}
	}
	walk(r.root, 0)
	return count
}
