package nats

import (
	"sort"
	"strings"
	"time"
)

type jsDedupEntry struct {
	Seq uint64    `json:"seq"`
	Ts  time.Time `json:"ts"`
}

type jsStream struct {
	cfg        StreamConfig
	created    time.Time
	firstSeq   uint64
	lastSeq    uint64
	lastMsgID  string
	totalBytes uint64

	msgs      []*jsMessage
	bySeq     map[uint64]*jsMessage
	bySubject map[string][]uint64
	deleted   map[uint64]struct{}
	dedup     map[string]jsDedupEntry
	consumers map[string]*jsConsumer
}

func newJSStream(cfg StreamConfig, created time.Time) *jsStream {
	return &jsStream{
		cfg:       cfg,
		created:   created,
		bySeq:     make(map[uint64]*jsMessage),
		bySubject: make(map[string][]uint64),
		deleted:   make(map[uint64]struct{}),
		dedup:     make(map[string]jsDedupEntry),
		consumers: make(map[string]*jsConsumer),
	}
}

func (s *jsStream) lastSubjectSeqLocked(subject string) uint64 {
	seqs := s.bySubject[subject]
	if len(seqs) == 0 {
		return 0
	}
	return seqs[len(seqs)-1]
}

func (s *jsStream) duplicateWindow() time.Duration {
	if s.cfg.Duplicates > 0 {
		return s.cfg.Duplicates
	}
	if s.cfg.MaxAge > 0 && s.cfg.MaxAge < jsDefaultDuplicateWindow {
		return s.cfg.MaxAge
	}
	return jsDefaultDuplicateWindow
}

func (s *jsStream) pruneDedupLocked(now time.Time) {
	if len(s.dedup) == 0 {
		return
	}
	cutoff := now.Add(-s.duplicateWindow())
	for id, entry := range s.dedup {
		if entry.Ts.Before(cutoff) {
			delete(s.dedup, id)
		}
	}
}

func (s *jsStream) expireOldLocked(now time.Time) bool {
	if len(s.msgs) == 0 {
		return false
	}
	changed := false
	var ageCutoff time.Time
	if s.cfg.MaxAge > 0 {
		ageCutoff = now.Add(-s.cfg.MaxAge)
	}

	var toDelete []uint64
	for _, m := range s.msgs {
		expired := false
		if !ageCutoff.IsZero() && m.Timestamp.Before(ageCutoff) {
			expired = true
		}
		if !m.ExpiresAt.IsZero() && !now.Before(m.ExpiresAt) {
			expired = true
		}
		if expired {
			toDelete = append(toDelete, m.Seq)
		}
	}
	for _, seq := range toDelete {
		if s.deleteSeqLocked(seq) {
			changed = true
		}
	}
	return changed
}

func (s *jsStream) enforceLimitsLocked(subject string) {
	if s.cfg.MaxMsgsPerSubject > 0 {
		for int64(len(s.bySubject[subject])) > s.cfg.MaxMsgsPerSubject {
			oldest := s.bySubject[subject][0]
			s.deleteSeqLocked(oldest)
		}
	}
	if s.cfg.Discard != "new" {
		if s.cfg.MaxMsgs > 0 {
			for int64(len(s.msgs)) > s.cfg.MaxMsgs {
				s.deleteSeqLocked(s.msgs[0].Seq)
			}
		}
		if s.cfg.MaxBytes > 0 {
			for len(s.msgs) > 0 && int64(s.totalBytes) > s.cfg.MaxBytes {
				s.deleteSeqLocked(s.msgs[0].Seq)
			}
		}
	}
}

func (s *jsStream) deleteSeqLocked(seq uint64) bool {
	msg, ok := s.bySeq[seq]
	if !ok {
		return false
	}
	delete(s.bySeq, seq)
	if s.totalBytes >= msg.sizeBytes() {
		s.totalBytes -= msg.sizeBytes()
	} else {
		s.totalBytes = 0
	}

	if seqs := s.bySubject[msg.Subject]; len(seqs) > 0 {
		idx := sort.Search(len(seqs), func(i int) bool { return seqs[i] >= seq })
		if idx < len(seqs) && seqs[idx] == seq {
			seqs = append(seqs[:idx], seqs[idx+1:]...)
			if len(seqs) == 0 {
				delete(s.bySubject, msg.Subject)
			} else {
				s.bySubject[msg.Subject] = seqs
			}
		}
	}

	idx := sort.Search(len(s.msgs), func(i int) bool { return s.msgs[i].Seq >= seq })
	if idx < len(s.msgs) && s.msgs[idx].Seq == seq {
		s.msgs = append(s.msgs[:idx], s.msgs[idx+1:]...)
	}

	s.deleted[seq] = struct{}{}
	s.recomputeFirstSeqLocked()
	return true
}

func (s *jsStream) recomputeFirstSeqLocked() {
	if len(s.msgs) == 0 {
		if s.lastSeq > 0 {
			s.firstSeq = s.lastSeq + 1
		}
		clear(s.deleted)
		return
	}
	s.firstSeq = s.msgs[0].Seq
	for dseq := range s.deleted {
		if dseq < s.firstSeq {
			delete(s.deleted, dseq)
		}
	}
}

func (s *jsStream) purgeAllLocked() uint64 {
	purged := uint64(len(s.msgs))
	s.msgs = nil
	s.bySeq = make(map[uint64]*jsMessage)
	s.bySubject = make(map[string][]uint64)
	s.totalBytes = 0
	clear(s.deleted)
	if s.lastSeq > 0 {
		s.firstSeq = s.lastSeq + 1
	}
	return purged
}

func (s *jsStream) purgeSubjectLocked(subject string) uint64 {
	seqs := append([]uint64(nil), s.bySubject[subject]...)
	var purged uint64
	for _, seq := range seqs {
		if s.deleteSeqLocked(seq) {
			purged++
		}
	}
	return purged
}

func (s *jsStream) hasConsumerInterestLocked(subject string) bool {
	for _, c := range s.consumers {
		if c.matchesSubject(subject) {
			return true
		}
	}
	return false
}

func (s *jsStream) getBySeqLocked(seq uint64) *jsMessage {
	return s.bySeq[seq]
}

func (s *jsStream) getLastBySubjLocked(pattern string) *jsMessage {
	if !strings.ContainsAny(pattern, "*>") {
		seqs := s.bySubject[pattern]
		if len(seqs) == 0 {
			return nil
		}
		return s.bySeq[seqs[len(seqs)-1]]
	}
	for i := len(s.msgs) - 1; i >= 0; i-- {
		if MatchSubject(pattern, s.msgs[i].Subject) {
			return s.msgs[i]
		}
	}
	return nil
}

func (s *jsStream) getNextBySubjLocked(pattern string, startSeq uint64) *jsMessage {
	if startSeq < s.firstSeq {
		startSeq = s.firstSeq
	}
	idx := sort.Search(len(s.msgs), func(i int) bool { return s.msgs[i].Seq >= startSeq })
	for i := idx; i < len(s.msgs); i++ {
		if pattern == "" || MatchSubject(pattern, s.msgs[i].Subject) {
			return s.msgs[i]
		}
	}
	return nil
}

func (s *jsStream) stateLocked(subjectsFilter string, deletedDetails bool) StreamState {
	st := StreamState{
		Msgs:        uint64(len(s.msgs)),
		Bytes:       s.totalBytes,
		FirstSeq:    s.firstSeq,
		LastSeq:     s.lastSeq,
		NumSubjects: len(s.bySubject),
		NumDeleted:  len(s.deleted),
		Consumers:   len(s.consumers),
	}
	if len(s.msgs) > 0 {
		st.FirstTime = s.msgs[0].Timestamp
		st.LastTime = s.msgs[len(s.msgs)-1].Timestamp
	}
	if subjectsFilter != "" {
		filtered := make(map[string]uint64)
		for subj, seqs := range s.bySubject {
			if subjectsFilter == ">" || MatchSubject(subjectsFilter, subj) {
				filtered[subj] = uint64(len(seqs))
			}
		}
		if len(filtered) > 0 {
			st.Subjects = filtered
		}
	}
	if deletedDetails && len(s.deleted) > 0 {
		del := make([]uint64, 0, len(s.deleted))
		for seq := range s.deleted {
			del = append(del, seq)
		}
		sort.Slice(del, func(i, j int) bool { return del[i] < del[j] })
		st.Deleted = del
	}
	return st
}
