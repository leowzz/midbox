package smtp

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func buildSearchBody(textBody, htmlBody string) string {
	var parts []string
	if strings.TrimSpace(textBody) != "" {
		parts = append(parts, textBody)
	}
	if stripped := stripHTML(htmlBody); stripped != "" {
		parts = append(parts, stripped)
	}
	combined := strings.ToLower(strings.Join(parts, "\n"))
	if len(combined) > maxSearchBodyLen {
		combined = combined[:maxSearchBodyLen]
	}
	return combined
}

func buildIndexRecord(id, envFrom string, envTo []string, remoteAddr, helo string, raw []byte, receivedAt time.Time) *indexRecord {
	parsed, _ := ParseMIME(raw, receivedAt, false)
	from := parsed.From
	if from == "" {
		from = envFrom
	}
	to := parsed.To
	if len(to) == 0 && len(envTo) > 0 {
		to = append([]string(nil), envTo...)
	}
	if to == nil {
		to = []string{}
	}
	envToCopy := append([]string(nil), envTo...)
	if envToCopy == nil {
		envToCopy = []string{}
	}
	atts := parsed.Attachments
	if atts == nil {
		atts = []AttachmentMeta{}
	}
	otps := parsed.OTPCodes
	if otps == nil {
		otps = []string{}
	}

	summary := MessageSummary{
		ID:              id,
		EnvelopeFrom:    envFrom,
		EnvelopeTo:      envToCopy,
		From:            from,
		To:              to,
		Cc:              parsed.Cc,
		Subject:         parsed.Subject,
		Snippet:         parsed.Snippet,
		Date:            parsed.Date,
		ReceivedAt:      receivedAt,
		MessageID:       parsed.MessageID,
		Size:            len(raw),
		Read:            false,
		HasHTML:         parsed.HTMLBody != "",
		HasText:         parsed.TextBody != "",
		AttachmentCount: len(atts),
		Attachments:     atts,
		OTPCodes:        otps,
		OTPCode:         parsed.OTPCode,
		RemoteAddr:      remoteAddr,
		Helo:            helo,
	}
	return &indexRecord{
		Summary:    summary,
		SearchBody: buildSearchBody(parsed.TextBody, parsed.HTMLBody),
	}
}

// List searches and paginates messages, newest first.
func (s *messageStore) List(query string, limit, offset int) (items []MessageSummary, total int, unread int, matched int) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	if offset < 0 {
		offset = 0
	}
	q := strings.ToLower(strings.TrimSpace(query))

	s.mu.RLock()
	defer s.mu.RUnlock()

	total = len(s.records)
	var allMatched []*indexRecord
	for i := len(s.records) - 1; i >= 0; i-- {
		rec := s.records[i]
		if !rec.Summary.Read {
			unread++
		}
		if q == "" || matchesQuery(rec, q) {
			allMatched = append(allMatched, rec)
		}
	}

	matched = len(allMatched)
	if offset >= matched {
		return []MessageSummary{}, total, unread, matched
	}
	end := min(offset+limit, matched)
	items = make([]MessageSummary, 0, end-offset)
	for _, rec := range allMatched[offset:end] {
		items = append(items, cloneSummary(rec.Summary))
	}
	return items, total, unread, matched
}

func matchesQuery(rec *indexRecord, q string) bool {
	sm := &rec.Summary
	if strings.Contains(strings.ToLower(sm.Subject), q) ||
		strings.Contains(strings.ToLower(sm.From), q) ||
		strings.Contains(strings.ToLower(sm.EnvelopeFrom), q) ||
		strings.Contains(strings.ToLower(sm.Snippet), q) ||
		strings.Contains(strings.ToLower(sm.MessageID), q) {
		return true
	}
	for _, addr := range sm.To {
		if strings.Contains(strings.ToLower(addr), q) {
			return true
		}
	}
	for _, addr := range sm.Cc {
		if strings.Contains(strings.ToLower(addr), q) {
			return true
		}
	}
	for _, addr := range sm.EnvelopeTo {
		if strings.Contains(strings.ToLower(addr), q) {
			return true
		}
	}
	for _, code := range sm.OTPCodes {
		if strings.Contains(code, q) {
			return true
		}
	}
	if rec.SearchBody != "" && strings.Contains(rec.SearchBody, q) {
		return true
	}
	return false
}

// Get returns the full parsed message and raw .eml content.
func (s *messageStore) Get(id string) (*MessageDetail, error) {
	if !validMessageID(id) {
		return nil, ErrNotFound
	}
	s.mu.RLock()
	rec, ok := s.byID[id]
	if !ok {
		s.mu.RUnlock()
		return nil, ErrNotFound
	}
	sm := cloneSummary(rec.Summary)
	var raw []byte
	var err error
	if s.persist {
		emlPath := filepath.Join(s.messagesDir, id+".eml")
		s.mu.RUnlock()
		raw, err = os.ReadFile(emlPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, ErrNotFound
			}
			return nil, fmt.Errorf("read eml %s: %w", id, err)
		}
	} else {
		mem := s.memRaw[id]
		raw = make([]byte, len(mem))
		copy(raw, mem)
		s.mu.RUnlock()
	}

	parsed, _ := ParseMIME(raw, sm.ReceivedAt, false)
	from := parsed.From
	if from == "" {
		from = sm.From
	}
	to := parsed.To
	if len(to) == 0 {
		to = sm.To
	}

	return &MessageDetail{
		ID:           sm.ID,
		EnvelopeFrom: sm.EnvelopeFrom,
		EnvelopeTo:   sm.EnvelopeTo,
		From:         from,
		To:           to,
		Cc:           parsed.Cc,
		Subject:      parsed.Subject,
		Date:         parsed.Date,
		ReceivedAt:   sm.ReceivedAt,
		MessageID:    parsed.MessageID,
		Size:         len(raw),
		Read:         sm.Read,
		RemoteAddr:   sm.RemoteAddr,
		Helo:         sm.Helo,
		Headers:      parsed.Headers,
		TextBody:     parsed.TextBody,
		HTMLBody:     parsed.HTMLBody,
		Attachments:  parsed.Attachments,
		OTPCodes:     parsed.OTPCodes,
		OTPCode:      parsed.OTPCode,
		Raw:          string(raw),
	}, nil
}

// GetAttachment extracts and returns the decoded attachment payload at index.
func (s *messageStore) GetAttachment(id string, index int) (*AttachmentData, error) {
	if !validMessageID(id) {
		return nil, ErrNotFound
	}
	s.mu.RLock()
	rec, ok := s.byID[id]
	if !ok {
		s.mu.RUnlock()
		return nil, ErrNotFound
	}
	receivedAt := rec.Summary.ReceivedAt
	var raw []byte
	var err error
	if s.persist {
		emlPath := filepath.Join(s.messagesDir, id+".eml")
		s.mu.RUnlock()
		raw, err = os.ReadFile(emlPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, ErrNotFound
			}
			return nil, fmt.Errorf("read eml %s: %w", id, err)
		}
	} else {
		mem := s.memRaw[id]
		raw = make([]byte, len(mem))
		copy(raw, mem)
		s.mu.RUnlock()
	}

	_, atts := ParseMIME(raw, receivedAt, true)
	if index < 0 || index >= len(atts) {
		return nil, ErrAttachmentNotFound
	}
	att := atts[index]
	return &att, nil
}

func cloneSummary(in MessageSummary) MessageSummary {
	out := in
	if in.EnvelopeTo != nil {
		out.EnvelopeTo = append([]string(nil), in.EnvelopeTo...)
	} else {
		out.EnvelopeTo = []string{}
	}
	if in.To != nil {
		out.To = append([]string(nil), in.To...)
	} else {
		out.To = []string{}
	}
	if in.Cc != nil {
		out.Cc = append([]string(nil), in.Cc...)
	}
	if in.Attachments != nil {
		out.Attachments = append([]AttachmentMeta(nil), in.Attachments...)
	} else {
		out.Attachments = []AttachmentMeta{}
	}
	if in.OTPCodes != nil {
		out.OTPCodes = append([]string(nil), in.OTPCodes...)
	} else {
		out.OTPCodes = []string{}
	}
	return out
}
