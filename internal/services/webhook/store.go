package webhook

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/leo/midbox/internal/core"
)

const (
	maxBodyPreviewLen  = 240
	maxStoredRespBytes = 64 * 1024
)

type storedRecord struct {
	detail  RequestDetail
	rawBody []byte
}

type waiter struct {
	id     uint64
	filter WaitFilter
	ch     chan RequestDetail
}

type webhookStore struct {
	mu          sync.RWMutex
	dataDir     string
	bodiesDir   string
	indexPath   string
	rulesPath   string
	targetsPath string
	persist     bool
	maxRequests int
	logger      *core.ServiceLogger

	order        []string // oldest -> newest
	records      map[string]*storedRecord
	rules        []*Rule
	targets      []*Target
	storageBytes int64
	idSeq        atomic.Uint64

	waitMu    sync.Mutex
	waiterSeq atomic.Uint64
	waiters   map[uint64]*waiter
}

func newWebhookStore(dataDir string, maxRequests int, persist bool, logger *core.ServiceLogger) (*webhookStore, error) {
	st := &webhookStore{
		dataDir:     dataDir,
		persist:     persist && strings.TrimSpace(dataDir) != "",
		maxRequests: clampInt(maxRequests, 10, 50000),
		logger:      logger,
		records:     make(map[string]*storedRecord),
		waiters:     make(map[uint64]*waiter),
	}
	if st.persist {
		if err := st.initPersistence(); err != nil {
			return nil, err
		}
	}
	return st, nil
}

func (st *webhookStore) Close() error {
	st.waitMu.Lock()
	for id, w := range st.waiters {
		delete(st.waiters, id)
		close(w.ch)
	}
	st.waitMu.Unlock()
	return nil
}

func (st *webhookStore) nextID(prefix string) string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	seq := st.idSeq.Add(1)
	return fmt.Sprintf("%s-%d-%d-%s", prefix, time.Now().UTC().UnixMilli(), seq, hex.EncodeToString(b[:]))
}

// MatchAndConsumeRule finds the first enabled matching rule and increments its hit count.
// It returns a snapshot copy of the rule and the 1-based hit number for this request.
func (st *webhookStore) MatchAndConsumeRule(method, reqPath string) (*Rule, int64) {
	st.mu.Lock()
	defer st.mu.Unlock()
	for _, r := range st.rules {
		if MatchRule(*r, method, reqPath) {
			r.Hits++
			cp := cloneRule(*r)
			if st.persist {
				_ = st.saveRulesLocked()
			}
			return &cp, cp.Hits
		}
	}
	return nil, 0
}

// AddRequest stores a newly captured HTTP request, persists it, evicts oldest entries,
// and wakes any blocking wait subscribers matching this request.
func (st *webhookStore) AddRequest(detail RequestDetail, rawBody []byte) (RequestDetail, error) {
	if detail.ID == "" {
		detail.ID = st.nextID("wh")
	}
	if detail.ReceivedAt.IsZero() {
		detail.ReceivedAt = time.Now().UTC()
	}
	bodyCopy := make([]byte, len(rawBody))
	copy(bodyCopy, rawBody)

	populateBodyViews(&detail, bodyCopy)

	st.mu.Lock()
	// Persist the raw body before mutating memory or evicting old records so a
	// disk-full / I/O failure never leaves in-memory state diverged from disk.
	if st.persist {
		if err := st.writeBodyFile(detail.ID, bodyCopy); err != nil {
			st.mu.Unlock()
			return RequestDetail{}, err
		}
	}

	var evicted []string
	st.records[detail.ID] = &storedRecord{
		detail:  cloneDetail(detail),
		rawBody: bodyCopy,
	}
	st.order = append(st.order, detail.ID)
	st.storageBytes += int64(len(bodyCopy)) + int64(len(detail.ResponseBody))

	for len(st.order) > st.maxRequests {
		oldID := st.order[0]
		st.order = st.order[1:]
		if rec, ok := st.records[oldID]; ok {
			st.storageBytes -= int64(len(rec.rawBody)) + int64(len(rec.detail.ResponseBody))
			delete(st.records, oldID)
			evicted = append(evicted, oldID)
		}
	}
	if st.storageBytes < 0 {
		st.storageBytes = 0
	}

	if st.persist {
		if len(evicted) > 0 {
			for _, oldID := range evicted {
				st.removeBodyFile(oldID)
			}
			_ = st.rewriteIndexLocked()
		} else {
			_ = st.appendIndexRecordLocked(detail)
		}
	}
	stored := cloneDetail(detail)
	st.mu.Unlock()

	st.notifyWaiters(stored)
	return stored, nil
}

// ListRequests returns newest-first request summaries matching the filter.
func (st *webhookStore) ListRequests(f ListFilter) ([]RequestSummary, int, int) {
	st.mu.RLock()
	defer st.mu.RUnlock()

	total := len(st.order)
	limit := clampInt(f.Limit, 1, 1000)
	if f.Limit <= 0 {
		limit = 50
	}
	offset := f.Offset
	if offset < 0 {
		offset = 0
	}

	var matchedList []RequestSummary
	for i := len(st.order) - 1; i >= 0; i-- {
		rec := st.records[st.order[i]]
		if rec == nil {
			continue
		}
		if matchesListFilter(rec.detail, f) {
			sum := rec.detail.RequestSummary
			if mapped, ok := st.matchTargetByPathLocked(sum.Path); ok {
				sum.MatchedTargetID = mapped.ID
				sum.MatchedTargetName = mapped.Name
			}
			matchedList = append(matchedList, sum)
		}
	}
	matched := len(matchedList)
	if offset >= matched {
		return []RequestSummary{}, total, matched
	}
	end := offset + limit
	if end > matched {
		end = matched
	}
	out := make([]RequestSummary, end-offset)
	copy(out, matchedList[offset:end])
	return out, total, matched
}

// GetRequest returns the full captured request detail and raw body bytes.
func (st *webhookStore) GetRequest(id string) (RequestDetail, []byte, error) {
	st.mu.RLock()
	defer st.mu.RUnlock()
	rec, ok := st.records[id]
	if !ok {
		return RequestDetail{}, nil, fmt.Errorf("webhook request %q not found", id)
	}
	body := make([]byte, len(rec.rawBody))
	copy(body, rec.rawBody)
	d := cloneDetail(rec.detail)
	if mapped, ok := st.matchTargetByPathLocked(d.Path); ok {
		d.MatchedTargetID = mapped.ID
		d.MatchedTargetName = mapped.Name
	}
	d.ResolvedTarget = st.resolveTargetLocked(d)
	return d, body, nil
}

// AppendReplay records a replay execution onto an existing captured request.
func (st *webhookStore) AppendReplay(id string, replay ReplayRecord) (RequestDetail, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	rec, ok := st.records[id]
	if !ok {
		return RequestDetail{}, fmt.Errorf("webhook request %q not found", id)
	}
	if replay.ID == "" {
		replay.ID = st.nextID("rep")
	}
	if replay.ReplayedAt.IsZero() {
		replay.ReplayedAt = time.Now().UTC()
	}
	rec.detail.Replays = append([]ReplayRecord{replay}, rec.detail.Replays...)
	if len(rec.detail.Replays) > 50 {
		rec.detail.Replays = rec.detail.Replays[:50]
	}
	rec.detail.ReplayCount = len(rec.detail.Replays)
	if st.persist {
		_ = st.rewriteIndexLocked()
	}
	d := cloneDetail(rec.detail)
	if mapped, ok := st.matchTargetByPathLocked(d.Path); ok {
		d.MatchedTargetID = mapped.ID
		d.MatchedTargetName = mapped.Name
	}
	d.ResolvedTarget = st.resolveTargetLocked(d)
	return d, nil
}

// DeleteRequest removes a single captured request.
func (st *webhookStore) DeleteRequest(id string) (bool, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	rec, ok := st.records[id]
	if !ok {
		return false, nil
	}
	st.storageBytes -= int64(len(rec.rawBody)) + int64(len(rec.detail.ResponseBody))
	if st.storageBytes < 0 {
		st.storageBytes = 0
	}
	delete(st.records, id)
	for i, oid := range st.order {
		if oid == id {
			st.order = append(st.order[:i], st.order[i+1:]...)
			break
		}
	}
	if st.persist {
		st.removeBodyFile(id)
		_ = st.rewriteIndexLocked()
	}
	return true, nil
}

// ClearRequests removes all captured requests (rules are preserved).
func (st *webhookStore) ClearRequests() (int, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	count := len(st.order)
	ids := append([]string(nil), st.order...)
	st.order = nil
	st.records = make(map[string]*storedRecord)
	st.storageBytes = 0
	if st.persist {
		for _, id := range ids {
			st.removeBodyFile(id)
		}
		_ = st.rewriteIndexLocked()
	}
	return count, nil
}

// ListRules returns a copy of all configured rules in priority order.
func (st *webhookStore) ListRules() []Rule {
	st.mu.RLock()
	defer st.mu.RUnlock()
	out := make([]Rule, 0, len(st.rules))
	for _, r := range st.rules {
		out = append(out, cloneRule(*r))
	}
	return out
}

// SaveRule inserts a new rule or updates an existing rule by ID.
func (st *webhookStore) SaveRule(r Rule) (Rule, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	now := time.Now().UTC()
	r = NormalizeRule(r)
	if r.ID != "" {
		for i, existing := range st.rules {
			if existing.ID == r.ID {
				r.CreatedAt = existing.CreatedAt
				r.Hits = existing.Hits
				r.UpdatedAt = now
				cp := cloneRule(r)
				st.rules[i] = &cp
				if st.persist {
					if err := st.saveRulesLocked(); err != nil {
						return Rule{}, err
					}
				}
				return cloneRule(cp), nil
			}
		}
	}
	if r.ID == "" {
		r.ID = st.nextID("rule")
	}
	r.CreatedAt = now
	r.UpdatedAt = now
	cp := cloneRule(r)
	st.rules = append(st.rules, &cp)
	if st.persist {
		if err := st.saveRulesLocked(); err != nil {
			return Rule{}, err
		}
	}
	return cloneRule(cp), nil
}

// DeleteRule removes a rule by ID.
func (st *webhookStore) DeleteRule(id string) (bool, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	for i, existing := range st.rules {
		if existing.ID == id {
			st.rules = append(st.rules[:i], st.rules[i+1:]...)
			if st.persist {
				if err := st.saveRulesLocked(); err != nil {
					return false, err
				}
			}
			return true, nil
		}
	}
	return false, nil
}

// ResetRuleHits resets the hit counter of one rule (or all rules when id is empty).
func (st *webhookStore) ResetRuleHits(id string) (int, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	reset := 0
	for _, r := range st.rules {
		if id == "" || r.ID == id {
			r.Hits = 0
			reset++
		}
	}
	if reset > 0 && st.persist {
		if err := st.saveRulesLocked(); err != nil {
			return 0, err
		}
	}
	return reset, nil
}

// Stats returns request count, rule count, target count, and estimated storage bytes.
func (st *webhookStore) Stats() (totalRequests, totalRules, totalTargets int, storageBytes int64) {
	st.mu.RLock()
	defer st.mu.RUnlock()
	return len(st.order), len(st.rules), len(st.targets), st.storageBytes
}

// Wait blocks until a matching webhook request arrives or ctx expires.
// When SinceID is specified and a newer matching request already exists in store, it returns immediately.
func (st *webhookStore) Wait(ctx context.Context, filter WaitFilter) (RequestDetail, error) {
	// Register waiter BEFORE checking existing records so no request is missed in between.
	w := &waiter{
		id:     st.waiterSeq.Add(1),
		filter: filter,
		ch:     make(chan RequestDetail, 1),
	}
	st.waitMu.Lock()
	st.waiters[w.id] = w
	st.waitMu.Unlock()

	defer func() {
		st.waitMu.Lock()
		delete(st.waiters, w.id)
		st.waitMu.Unlock()
	}()

	if filter.SinceID != "" {
		if existing, ok := st.findMatchingSince(filter); ok {
			return existing, nil
		}
	}

	select {
	case req, ok := <-w.ch:
		if !ok {
			return RequestDetail{}, fmt.Errorf("webhook store closed")
		}
		return req, nil
	case <-ctx.Done():
		return RequestDetail{}, ctx.Err()
	}
}

func (st *webhookStore) findMatchingSince(f WaitFilter) (RequestDetail, bool) {
	st.mu.RLock()
	defer st.mu.RUnlock()
	startIdx := 0
	for i, id := range st.order {
		if id == f.SinceID {
			startIdx = i + 1
			break
		}
	}
	for i := startIdx; i < len(st.order); i++ {
		if rec := st.records[st.order[i]]; rec != nil && matchesWaitFilter(rec.detail, f) {
			return cloneDetail(rec.detail), true
		}
	}
	return RequestDetail{}, false
}

func (st *webhookStore) notifyWaiters(detail RequestDetail) {
	st.waitMu.Lock()
	defer st.waitMu.Unlock()
	for id, w := range st.waiters {
		if matchesWaitFilter(detail, w.filter) {
			select {
			case w.ch <- cloneDetail(detail):
			default:
			}
			delete(st.waiters, id)
		}
	}
}

func matchesListFilter(d RequestDetail, f ListFilter) bool {
	if f.Method != "" && !strings.EqualFold(d.Method, strings.TrimSpace(f.Method)) {
		return false
	}
	if f.StatusCode > 0 && d.StatusCode != f.StatusCode {
		return false
	}
	if f.RuleID != "" && d.RuleID != f.RuleID {
		return false
	}
	if f.Path != "" {
		p := strings.TrimSpace(f.Path)
		if strings.ContainsAny(p, "*?") {
			if !wildcardMatch(p, d.Path) {
				return false
			}
		} else if !strings.HasPrefix(d.Path, p) {
			return false
		}
	}
	if q := strings.ToLower(strings.TrimSpace(f.Query)); q != "" {
		if !matchesSearchText(d, q) {
			return false
		}
	}
	return true
}

func matchesWaitFilter(d RequestDetail, f WaitFilter) bool {
	return matchesListFilter(d, ListFilter{
		Query:  f.Query,
		Method: f.Method,
		Path:   f.Path,
	})
}

func matchesSearchText(d RequestDetail, q string) bool {
	if strings.Contains(strings.ToLower(d.ID), q) ||
		strings.Contains(strings.ToLower(d.Method), q) ||
		strings.Contains(strings.ToLower(d.Path), q) ||
		strings.Contains(strings.ToLower(d.RawQuery), q) ||
		strings.Contains(strings.ToLower(d.RuleName), q) ||
		strings.Contains(strings.ToLower(d.BodyPreview), q) ||
		strings.Contains(strings.ToLower(d.BodyText), q) {
		return true
	}
	for k, vals := range d.Headers {
		if strings.Contains(strings.ToLower(k), q) {
			return true
		}
		for _, v := range vals {
			if strings.Contains(strings.ToLower(v), q) {
				return true
			}
		}
	}
	return false
}

func populateBodyViews(d *RequestDetail, raw []byte) {
	d.BodySize = int64(len(raw))
	if len(raw) == 0 {
		d.BodyText = ""
		d.BodyJSON = ""
		d.BodyPreview = ""
		d.IsBinary = false
		return
	}
	isText := isLikelyText(d.ContentType, raw)
	d.IsBinary = !isText
	if isText {
		text := string(raw)
		d.BodyText = text
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') && json.Valid(trimmed) {
			var pretty bytes.Buffer
			if err := json.Indent(&pretty, trimmed, "", "  "); err == nil {
				d.BodyJSON = pretty.String()
			}
		}
		preview := strings.Join(strings.Fields(text), " ")
		if len(preview) > maxBodyPreviewLen {
			preview = preview[:maxBodyPreviewLen] + "..."
		}
		d.BodyPreview = preview
	} else {
		d.BodyBase64 = base64.StdEncoding.EncodeToString(raw)
		d.BodyPreview = fmt.Sprintf("<binary %d bytes>", len(raw))
	}
}

func isLikelyText(contentType string, data []byte) bool {
	ct := strings.ToLower(contentType)
	if strings.Contains(ct, "json") ||
		strings.Contains(ct, "xml") ||
		strings.Contains(ct, "text/") ||
		strings.Contains(ct, "form-urlencoded") ||
		strings.Contains(ct, "javascript") ||
		strings.Contains(ct, "yaml") {
		return true
	}
	if !utf8.Valid(data) {
		return false
	}
	sample := data
	if len(sample) > 512 {
		sample = sample[:512]
	}
	for _, b := range sample {
		if b == 0 {
			return false
		}
	}
	return true
}

func cloneRule(r Rule) Rule {
	r.Headers = cloneStringMap(r.Headers)
	return r
}

func cloneDetail(d RequestDetail) RequestDetail {
	d.Query = cloneStringSliceMap(d.Query)
	d.Headers = cloneStringSliceMap(d.Headers)
	d.ResponseHeaders = cloneStringSliceMap(d.ResponseHeaders)
	if d.Signature != nil {
		cp := *d.Signature
		d.Signature = &cp
	}
	if d.ResolvedTarget != nil {
		cp := *d.ResolvedTarget
		d.ResolvedTarget = &cp
	}
	if len(d.Replays) > 0 {
		cp := make([]ReplayRecord, len(d.Replays))
		for i, rep := range d.Replays {
			rep.ResponseHeaders = cloneStringSliceMap(rep.ResponseHeaders)
			cp[i] = rep
		}
		d.Replays = cp
	}
	return d
}
