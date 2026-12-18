package kafka

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

type CommittedOffset struct {
	Offset      int64     `json:"offset"`
	Metadata    string    `json:"metadata,omitempty"`
	CommittedAt time.Time `json:"committed_at"`
}

type GroupMember struct {
	MemberID         string
	GroupInstanceID  *string
	ClientID         string
	ClientHost       string
	ProtocolMetadata []byte
	Protocols        map[string][]byte
	Assignment       []byte
	SessionTimeoutMs int32
	LastHeartbeat    time.Time
}

type ConsumerGroup struct {
	GroupID      string
	State        string // "Empty", "PreparingRebalance", "CompletingRebalance", "Stable"
	ProtocolType string
	ProtocolName string
	GenerationID int32
	LeaderID     string
	Members      map[string]*GroupMember
	Offsets      map[string]map[int32]*CommittedOffset // topic -> partition -> offset
	syncCh       chan struct{}
}

type persistedOffsets struct {
	Groups map[string]map[string]map[int32]*CommittedOffset `json:"groups"`
}

// GroupCoordinator manages Kafka consumer group membership, rebalancing, and committed offsets.
type GroupCoordinator struct {
	mu          sync.Mutex
	offsetsPath string
	groups      map[string]*ConsumerGroup
	logger      *core.ServiceLogger
	memberSeq   atomic.Uint64
}

func newGroupCoordinator(dataDir string) (*GroupCoordinator, error) {
	gc := &GroupCoordinator{
		offsetsPath: filepath.Join(dataDir, "offsets.json"),
		groups:      make(map[string]*ConsumerGroup),
	}
	if err := gc.loadOffsets(); err != nil {
		return nil, err
	}
	return gc, nil
}

func (gc *GroupCoordinator) loadOffsets() error {
	raw, err := os.ReadFile(gc.offsetsPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	var po persistedOffsets
	if err := json.Unmarshal(raw, &po); err != nil {
		return fmt.Errorf("parse kafka offsets.json: %w", err)
	}
	for gid, topics := range po.Groups {
		g := gc.getOrCreateGroupLocked(gid)
		for topic, parts := range topics {
			if g.Offsets[topic] == nil {
				g.Offsets[topic] = make(map[int32]*CommittedOffset)
			}
			for part, co := range parts {
				if co != nil {
					cp := *co
					g.Offsets[topic][part] = &cp
				}
			}
		}
	}
	return nil
}

func (gc *GroupCoordinator) saveOffsetsLocked() error {
	po := persistedOffsets{
		Groups: make(map[string]map[string]map[int32]*CommittedOffset, len(gc.groups)),
	}
	for gid, g := range gc.groups {
		if len(g.Offsets) == 0 {
			continue
		}
		po.Groups[gid] = g.Offsets
	}
	return atomicWriteJSON(gc.offsetsPath, po)
}

func (gc *GroupCoordinator) getOrCreateGroupLocked(groupID string) *ConsumerGroup {
	g, ok := gc.groups[groupID]
	if !ok {
		g = &ConsumerGroup{
			GroupID: groupID,
			State:   "Empty",
			Members: make(map[string]*GroupMember),
			Offsets: make(map[string]map[int32]*CommittedOffset),
			syncCh:  make(chan struct{}),
		}
		gc.groups[groupID] = g
	}
	return g
}

type JoinProtocol struct {
	Name     string
	Metadata []byte
}

type JoinGroupResult struct {
	ErrorCode    int16
	GenerationID int32
	ProtocolType string
	ProtocolName string
	LeaderID     string
	MemberID     string
	Members      []*GroupMember
}

func (gc *GroupCoordinator) JoinGroup(
	groupID, memberID string,
	groupInstanceID *string,
	clientID, clientHost, protocolType string,
	sessionTimeoutMs int32,
	protocols []JoinProtocol,
) JoinGroupResult {
	if groupID == "" {
		return JoinGroupResult{ErrorCode: ErrInvalidGroupID}
	}
	gc.mu.Lock()

	g := gc.getOrCreateGroupLocked(groupID)
	if sessionTimeoutMs <= 0 {
		sessionTimeoutMs = 30000
	}
	if memberID == "" {
		prefix := clientID
		if prefix == "" {
			prefix = "consumer"
		}
		memberID = fmt.Sprintf("%s-%d", prefix, gc.memberSeq.Add(1))
	}

	protoMap := make(map[string][]byte, len(protocols))
	var firstProtoName string
	var firstProtoMeta []byte
	for i, p := range protocols {
		protoMap[p.Name] = p.Metadata
		if i == 0 {
			firstProtoName = p.Name
			firstProtoMeta = p.Metadata
		}
	}

	_, existed := g.Members[memberID]
	g.Members[memberID] = &GroupMember{
		MemberID:         memberID,
		GroupInstanceID:  groupInstanceID,
		ClientID:         clientID,
		ClientHost:       clientHost,
		ProtocolMetadata: firstProtoMeta,
		Protocols:        protoMap,
		SessionTimeoutMs: sessionTimeoutMs,
		LastHeartbeat:    time.Now(),
	}

	if g.ProtocolType == "" && protocolType != "" {
		g.ProtocolType = protocolType
	}
	if g.ProtocolName == "" && firstProtoName != "" {
		g.ProtocolName = firstProtoName
	} else if g.ProtocolName != "" {
		if _, ok := protoMap[g.ProtocolName]; !ok && firstProtoName != "" {
			g.ProtocolName = firstProtoName
		}
	}

	if g.LeaderID == "" {
		g.LeaderID = memberID
	} else if _, ok := g.Members[g.LeaderID]; !ok {
		g.LeaderID = memberID
	}

	// Advance generation whenever membership changes or group was empty/rebalancing.
	rebalanced := false
	if !existed || g.State != "CompletingRebalance" {
		g.GenerationID++
		g.State = "CompletingRebalance"
		// Reset sync notification channel for new generation.
		g.syncCh = make(chan struct{})
		rebalanced = true
	}

	var members []*GroupMember
	if memberID == g.LeaderID {
		members = make([]*GroupMember, 0, len(g.Members))
		for _, m := range g.Members {
			cp := *m
			if meta, ok := m.Protocols[g.ProtocolName]; ok {
				cp.ProtocolMetadata = meta
			}
			members = append(members, &cp)
		}
		sort.Slice(members, func(i, j int) bool { return members[i].MemberID < members[j].MemberID })
	}

	memberCount := len(g.Members)
	res := JoinGroupResult{
		ErrorCode:    ErrNone,
		GenerationID: g.GenerationID,
		ProtocolType: g.ProtocolType,
		ProtocolName: g.ProtocolName,
		LeaderID:     g.LeaderID,
		MemberID:     memberID,
		Members:      members,
	}
	gc.mu.Unlock()

	if rebalanced {
		gc.logger.Info("group.rebalance", fmt.Sprintf("consumer group %q rebalanced to generation %d (%d members)", groupID, res.GenerationID, memberCount), map[string]any{
			"group_id":   groupID,
			"generation": int(res.GenerationID),
			"members":    memberCount,
		})
	}
	return res
}

// syncWaitTimeout controls how long a follower SyncGroup waits for the leader's assignments.
// Configurable in tests to avoid slow timeout tests.
var syncWaitTimeout = 10 * time.Second

func (gc *GroupCoordinator) SyncGroup(
	groupID string,
	generationID int32,
	memberID string,
	assignments map[string][]byte,
	stopCh <-chan struct{},
) (int16, string, string, []byte) {
	gc.mu.Lock()
	g, ok := gc.groups[groupID]
	if !ok {
		gc.mu.Unlock()
		return ErrUnknownMemberID, "", "", nil
	}
	m, ok := g.Members[memberID]
	if !ok {
		gc.mu.Unlock()
		return ErrUnknownMemberID, "", "", nil
	}
	if generationID != g.GenerationID {
		gc.mu.Unlock()
		return ErrIllegalGeneration, "", "", nil
	}
	m.LastHeartbeat = time.Now()

	if memberID == g.LeaderID && len(assignments) > 0 {
		for mid, data := range assignments {
			if target, exists := g.Members[mid]; exists {
				cp := make([]byte, len(data))
				copy(cp, data)
				target.Assignment = cp
			}
		}
		g.State = "Stable"
		select {
		case <-g.syncCh:
		default:
			close(g.syncCh)
		}
		assign := m.Assignment
		pt, pn := g.ProtocolType, g.ProtocolName
		gc.mu.Unlock()
		return ErrNone, pt, pn, assign
	}

	// Follower: if leader hasn't synced yet, wait for leader sync, timeout, or broker Stop.
	if g.State != "Stable" && memberID != g.LeaderID {
		ch := g.syncCh
		gc.mu.Unlock()
		timer := time.NewTimer(syncWaitTimeout)
		select {
		case <-ch:
		case <-stopCh:
		case <-timer.C:
		}
		timer.Stop()

		gc.mu.Lock()
		g, ok = gc.groups[groupID]
		if !ok {
			gc.mu.Unlock()
			return ErrUnknownMemberID, "", "", nil
		}
		m, ok = g.Members[memberID]
		if !ok {
			gc.mu.Unlock()
			return ErrUnknownMemberID, "", "", nil
		}
		if g.State != "Stable" || g.GenerationID != generationID {
			gc.mu.Unlock()
			return ErrRebalanceInProgress, "", "", nil
		}
	} else if memberID == g.LeaderID {
		g.State = "Stable"
		select {
		case <-g.syncCh:
		default:
			close(g.syncCh)
		}
	}

	assign := m.Assignment
	pt, pn := g.ProtocolType, g.ProtocolName
	gc.mu.Unlock()
	return ErrNone, pt, pn, assign
}

func (gc *GroupCoordinator) Heartbeat(groupID string, generationID int32, memberID string) int16 {
	gc.mu.Lock()
	defer gc.mu.Unlock()
	g, ok := gc.groups[groupID]
	if !ok {
		return ErrUnknownMemberID
	}
	m, ok := g.Members[memberID]
	if !ok {
		return ErrUnknownMemberID
	}
	if generationID != g.GenerationID {
		return ErrRebalanceInProgress
	}
	m.LastHeartbeat = time.Now()
	return ErrNone
}

func (gc *GroupCoordinator) LeaveGroup(groupID string, memberIDs []string) (int16, map[string]int16) {
	gc.mu.Lock()
	res := make(map[string]int16, len(memberIDs))
	g, ok := gc.groups[groupID]
	if !ok {
		gc.mu.Unlock()
		for _, mid := range memberIDs {
			res[mid] = ErrUnknownMemberID
		}
		return ErrNone, res
	}
	removed := false
	for _, mid := range memberIDs {
		if _, exists := g.Members[mid]; exists {
			delete(g.Members, mid)
			res[mid] = ErrNone
			removed = true
			if g.LeaderID == mid {
				g.LeaderID = ""
			}
		} else {
			res[mid] = ErrUnknownMemberID
		}
	}
	var rebalanced bool
	var gen int32
	var memberCount int
	if removed {
		if len(g.Members) == 0 {
			g.State = "Empty"
			g.LeaderID = ""
		} else {
			for mid := range g.Members {
				if g.LeaderID == "" {
					g.LeaderID = mid
				}
				break
			}
			g.GenerationID++
			g.State = "PreparingRebalance"
			rebalanced = true
			gen = g.GenerationID
			memberCount = len(g.Members)
		}
	}
	gc.mu.Unlock()

	if rebalanced {
		gc.logger.Info("group.rebalance", fmt.Sprintf("consumer group %q rebalanced to generation %d (%d members)", groupID, gen, memberCount), map[string]any{
			"group_id":   groupID,
			"generation": int(gen),
			"members":    memberCount,
		})
	}
	return ErrNone, res
}

func (gc *GroupCoordinator) CommitOffset(groupID, topic string, partition int32, offset int64, metadata string) int16 {
	if groupID == "" {
		return ErrInvalidGroupID
	}
	gc.mu.Lock()
	defer gc.mu.Unlock()
	g := gc.getOrCreateGroupLocked(groupID)
	if g.Offsets[topic] == nil {
		g.Offsets[topic] = make(map[int32]*CommittedOffset)
	}
	g.Offsets[topic][partition] = &CommittedOffset{
		Offset:      offset,
		Metadata:    metadata,
		CommittedAt: time.Now().UTC(),
	}
	_ = gc.saveOffsetsLocked()
	return ErrNone
}

func (gc *GroupCoordinator) FetchOffset(groupID, topic string, partition int32) (int64, string, bool) {
	gc.mu.Lock()
	defer gc.mu.Unlock()
	g, ok := gc.groups[groupID]
	if !ok {
		return -1, "", false
	}
	if parts, ok := g.Offsets[topic]; ok {
		if co, ok := parts[partition]; ok && co != nil {
			return co.Offset, co.Metadata, true
		}
	}
	return -1, "", false
}

// FetchAllOffsets returns all committed offsets for a group (topic -> partition -> CommittedOffset).
func (gc *GroupCoordinator) FetchAllOffsets(groupID string) map[string]map[int32]CommittedOffset {
	gc.mu.Lock()
	defer gc.mu.Unlock()
	out := make(map[string]map[int32]CommittedOffset)
	g, ok := gc.groups[groupID]
	if !ok {
		return out
	}
	for topic, parts := range g.Offsets {
		out[topic] = make(map[int32]CommittedOffset, len(parts))
		for p, co := range parts {
			if co != nil {
				out[topic][p] = *co
			}
		}
	}
	return out
}

type GroupSnapshot struct {
	GroupID      string
	State        string
	ProtocolType string
	ProtocolName string
	GenerationID int32
	LeaderID     string
	Members      []GroupMember
	Offsets      map[string]map[int32]CommittedOffset
}

func (gc *GroupCoordinator) DescribeGroups(groupIDs []string) []GroupSnapshot {
	gc.mu.Lock()
	defer gc.mu.Unlock()

	if groupIDs == nil {
		groupIDs = make([]string, 0, len(gc.groups))
		for gid := range gc.groups {
			groupIDs = append(groupIDs, gid)
		}
		sort.Strings(groupIDs)
	}

	out := make([]GroupSnapshot, 0, len(groupIDs))
	for _, gid := range groupIDs {
		g, ok := gc.groups[gid]
		if !ok {
			out = append(out, GroupSnapshot{
				GroupID: gid,
				State:   "Dead",
			})
			continue
		}
		snap := GroupSnapshot{
			GroupID:      g.GroupID,
			State:        g.State,
			ProtocolType: g.ProtocolType,
			ProtocolName: g.ProtocolName,
			GenerationID: g.GenerationID,
			LeaderID:     g.LeaderID,
			Members:      make([]GroupMember, 0, len(g.Members)),
			Offsets:      make(map[string]map[int32]CommittedOffset, len(g.Offsets)),
		}
		for _, m := range g.Members {
			snap.Members = append(snap.Members, *m)
		}
		sort.Slice(snap.Members, func(i, j int) bool { return snap.Members[i].MemberID < snap.Members[j].MemberID })
		for topic, parts := range g.Offsets {
			snap.Offsets[topic] = make(map[int32]CommittedOffset, len(parts))
			for p, co := range parts {
				if co != nil {
					snap.Offsets[topic][p] = *co
				}
			}
		}
		out = append(out, snap)
	}
	return out
}

func (gc *GroupCoordinator) GroupCount() int {
	gc.mu.Lock()
	defer gc.mu.Unlock()
	return len(gc.groups)
}

// DeleteGroups removes empty/dead consumer groups and persists updated offsets.json.
func (gc *GroupCoordinator) DeleteGroups(groupIDs []string) []int16 {
	gc.mu.Lock()
	defer gc.mu.Unlock()

	results := make([]int16, len(groupIDs))
	dirty := false
	for i, gid := range groupIDs {
		if gid == "" {
			results[i] = ErrInvalidGroupID
			continue
		}
		g, ok := gc.groups[gid]
		if !ok {
			results[i] = ErrGroupIDNotFound
			continue
		}
		if len(g.Members) > 0 || (g.State != "Empty" && g.State != "Dead") {
			results[i] = ErrNonEmptyGroup
			continue
		}
		delete(gc.groups, gid)
		results[i] = ErrNone
		dirty = true
	}
	if dirty {
		_ = gc.saveOffsetsLocked()
	}
	return results
}

func (gc *GroupCoordinator) ReapExpired() {
	type expiredEv struct {
		groupID  string
		memberID string
	}
	type rebalanceEv struct {
		groupID    string
		generation int32
		members    int
	}
	var expired []expiredEv
	var rebalances []rebalanceEv

	gc.mu.Lock()
	now := time.Now()
	for _, g := range gc.groups {
		removed := false
		for mid, m := range g.Members {
			timeout := time.Duration(m.SessionTimeoutMs) * time.Millisecond
			if timeout < 10*time.Second {
				timeout = 10 * time.Second
			}
			if now.Sub(m.LastHeartbeat) > timeout {
				delete(g.Members, mid)
				removed = true
				expired = append(expired, expiredEv{groupID: g.GroupID, memberID: mid})
				if g.LeaderID == mid {
					g.LeaderID = ""
				}
			}
		}
		if removed {
			if len(g.Members) == 0 {
				g.State = "Empty"
				g.LeaderID = ""
			} else {
				for mid := range g.Members {
					if g.LeaderID == "" {
						g.LeaderID = mid
					}
					break
				}
				g.GenerationID++
				g.State = "PreparingRebalance"
				rebalances = append(rebalances, rebalanceEv{
					groupID:    g.GroupID,
					generation: g.GenerationID,
					members:    len(g.Members),
				})
			}
		}
	}
	gc.mu.Unlock()

	for _, ev := range expired {
		gc.logger.Warn("group.member_expired", fmt.Sprintf("consumer group %q member %q expired", ev.groupID, ev.memberID), map[string]any{
			"group_id":  ev.groupID,
			"member_id": ev.memberID,
		})
	}
	for _, ev := range rebalances {
		gc.logger.Info("group.rebalance", fmt.Sprintf("consumer group %q rebalanced to generation %d (%d members)", ev.groupID, ev.generation, ev.members), map[string]any{
			"group_id":   ev.groupID,
			"generation": int(ev.generation),
			"members":    ev.members,
		})
	}
}
