package nats

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/leo/midbox/internal/fsutil"
)

type persistedJSMeta struct {
	Version int                    `json:"version"`
	Streams []*persistedStreamMeta `json:"streams"`
}

type persistedStreamMeta struct {
	Config    StreamConfig              `json:"config"`
	Created   time.Time                 `json:"created"`
	FirstSeq  uint64                    `json:"first_seq"`
	LastSeq   uint64                    `json:"last_seq"`
	LastMsgID string                    `json:"last_msg_id,omitempty"`
	Deleted   []uint64                  `json:"deleted,omitempty"`
	Dedup     map[string]jsDedupEntry   `json:"dedup,omitempty"`
	Consumers []*persistedConsumerState `json:"consumers,omitempty"`
}

type persistedConsumerState struct {
	Name      string         `json:"name"`
	Config    ConsumerConfig `json:"config"`
	Created   time.Time      `json:"created"`
	NextSeq   uint64         `json:"next_seq"`
	Delivered SequenceInfo   `json:"delivered"`
	AckFloor  SequenceInfo   `json:"ack_floor"`
}

type persistedStreamMsg struct {
	Seq        uint64    `json:"seq"`
	Subject    string    `json:"subject"`
	HeadersB64 string    `json:"hdrs_b64,omitempty"`
	PayloadB64 string    `json:"data_b64,omitempty"`
	Timestamp  time.Time `json:"ts"`
	ExpiresAt  time.Time `json:"exp,omitempty"`
}

func (js *JetStream) jsDir() string {
	if js.dataDir == "" {
		return ""
	}
	return filepath.Join(js.dataDir, "jetstream")
}

func (js *JetStream) metaPath() string {
	return filepath.Join(js.jsDir(), "meta.json")
}

func (js *JetStream) streamFilePath(name string) string {
	return filepath.Join(js.jsDir(), "streams", hex.EncodeToString([]byte(name))+".jsonl")
}

func (js *JetStream) markDirtyMeta() {
	if js.dataDir == "" {
		return
	}
	js.dirtyMeta.Store(true)
	js.signalDirty()
}

func (js *JetStream) markDirtyStream(name string) {
	if js.dataDir == "" {
		return
	}
	js.dirtyMeta.Store(true)
	js.dirtyMu.Lock()
	js.dirtyStreams[name] = struct{}{}
	js.dirtyMu.Unlock()
	js.signalDirty()
}

func (js *JetStream) signalDirty() {
	select {
	case js.notifyCh <- struct{}{}:
	default:
	}
}

// Load restores persisted JetStream streams, messages, and durable consumers from disk.
func (js *JetStream) Load() error {
	if js.dataDir == "" {
		return nil
	}
	fsutil.RemoveStaleTempFiles(js.jsDir(), []string{".js-"}, []string{".tmp"})
	fsutil.RemoveStaleTempFiles(filepath.Join(js.jsDir(), "streams"), []string{".js-"}, []string{".tmp"})
	raw, err := os.ReadFile(js.metaPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	var meta persistedJSMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return err
	}

	now := time.Now().UTC()
	js.mu.Lock()
	defer js.mu.Unlock()

	for _, sm := range meta.Streams {
		if sm == nil || sm.Config.Name == "" || sm.Config.Storage == "memory" {
			continue
		}
		s := newJSStream(sm.Config, sm.Created)
		s.firstSeq = sm.FirstSeq
		s.lastSeq = sm.LastSeq
		s.lastMsgID = sm.LastMsgID
		for _, dseq := range sm.Deleted {
			s.deleted[dseq] = struct{}{}
		}
		for id, entry := range sm.Dedup {
			s.dedup[id] = entry
		}
		s.pruneDedupLocked(now)

		if err := js.loadStreamMsgsLocked(s); err != nil {
			return err
		}
		s.expireOldLocked(now)
		s.recomputeFirstSeqLocked()

		for _, cm := range sm.Consumers {
			if cm == nil || cm.Name == "" {
				continue
			}
			c := restoreJSConsumer(s, cm)
			s.consumers[c.name] = c
		}
		js.streams[s.cfg.Name] = s
	}

	js.recalcStorageBytesLocked()
	return nil
}

func (js *JetStream) loadStreamMsgsLocked(s *jsStream) error {
	f, err := os.Open(js.streamFilePath(s.cfg.Name))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer f.Close()

	br := bufio.NewReaderSize(f, 64*1024)
	for {
		line, err := br.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var rec persistedStreamMsg
			if uErr := json.Unmarshal(trimmed, &rec); uErr == nil && rec.Seq > 0 {
				var hdrs, data []byte
				if rec.HeadersB64 != "" {
					hdrs, _ = base64.StdEncoding.DecodeString(rec.HeadersB64)
				}
				if rec.PayloadB64 != "" {
					data, _ = base64.StdEncoding.DecodeString(rec.PayloadB64)
				}
				msg := &jsMessage{
					Seq:        rec.Seq,
					Subject:    rec.Subject,
					RawHeaders: hdrs,
					Payload:    data,
					Timestamp:  rec.Timestamp,
					ExpiresAt:  rec.ExpiresAt,
				}
				s.msgs = append(s.msgs, msg)
				s.bySeq[msg.Seq] = msg
				s.bySubject[msg.Subject] = append(s.bySubject[msg.Subject], msg.Seq)
				s.totalBytes += msg.sizeBytes()
				if msg.Seq > s.lastSeq {
					s.lastSeq = msg.Seq
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
	}
	sort.Slice(s.msgs, func(i, j int) bool { return s.msgs[i].Seq < s.msgs[j].Seq })
	for subj, seqs := range s.bySubject {
		sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
		s.bySubject[subj] = seqs
	}
	return nil
}

// Flush atomically persists dirty JetStream metadata and file-backed stream logs to disk.
func (js *JetStream) Flush(force bool) error {
	if !js.Enabled() || js.dataDir == "" {
		return nil
	}
	js.persistMu.Lock()
	defer js.persistMu.Unlock()

	dirtyMeta := js.dirtyMeta.Swap(false)
	js.dirtyMu.Lock()
	var streamsToWrite []string
	for name := range js.dirtyStreams {
		streamsToWrite = append(streamsToWrite, name)
	}
	clear(js.dirtyStreams)
	js.dirtyMu.Unlock()

	if !force && !dirtyMeta && len(streamsToWrite) == 0 {
		return nil
	}

	restoreDirty := func(failedStreams []string) {
		js.dirtyMeta.Store(true)
		if len(failedStreams) > 0 {
			js.dirtyMu.Lock()
			for _, name := range failedStreams {
				js.dirtyStreams[name] = struct{}{}
			}
			js.dirtyMu.Unlock()
		}
	}

	streamsDir := filepath.Join(js.jsDir(), "streams")
	if err := os.MkdirAll(streamsDir, 0o755); err != nil {
		restoreDirty(streamsToWrite)
		return err
	}

	type streamSnapshot struct {
		name string
		msgs []persistedStreamMsg
	}

	js.mu.RLock()
	if force {
		for name, s := range js.streams {
			if s.cfg.Storage != "memory" {
				streamsToWrite = append(streamsToWrite, name)
			}
		}
	}

	metaSnap := js.buildMetaSnapshotLocked()
	var msgSnaps []streamSnapshot
	var deletedFiles []string
	seen := make(map[string]struct{}, len(streamsToWrite))
	for _, name := range streamsToWrite {
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		s, ok := js.streams[name]
		if !ok || s.cfg.Storage == "memory" {
			deletedFiles = append(deletedFiles, js.streamFilePath(name))
			continue
		}
		recs := make([]persistedStreamMsg, len(s.msgs))
		for i, m := range s.msgs {
			recs[i] = persistedStreamMsg{
				Seq:       m.Seq,
				Subject:   m.Subject,
				Timestamp: m.Timestamp,
				ExpiresAt: m.ExpiresAt,
			}
			if len(m.RawHeaders) > 0 {
				recs[i].HeadersB64 = base64.StdEncoding.EncodeToString(m.RawHeaders)
			}
			if len(m.Payload) > 0 {
				recs[i].PayloadB64 = base64.StdEncoding.EncodeToString(m.Payload)
			}
		}
		msgSnaps = append(msgSnaps, streamSnapshot{name: name, msgs: recs})
	}
	js.mu.RUnlock()

	// Write stream data files BEFORE committing meta.json, and remove deleted
	// stream files AFTER meta.json commits so a crash never resurrects an empty
	// stream or references an unwritten stream file.
	for i, snap := range msgSnaps {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		for j := range snap.msgs {
			if err := enc.Encode(&snap.msgs[j]); err != nil {
				rem := make([]string, 0, len(msgSnaps)-i)
				for _, s := range msgSnaps[i:] {
					rem = append(rem, s.name)
				}
				restoreDirty(rem)
				return err
			}
		}
		if err := atomicWriteFile(js.streamFilePath(snap.name), buf.Bytes()); err != nil {
			rem := make([]string, 0, len(msgSnaps)-i)
			for _, s := range msgSnaps[i:] {
				rem = append(rem, s.name)
			}
			restoreDirty(rem)
			return err
		}
	}

	metaBytes, err := json.MarshalIndent(metaSnap, "", "  ")
	if err != nil {
		restoreDirty(nil)
		return err
	}
	if err := atomicWriteFile(js.metaPath(), metaBytes); err != nil {
		restoreDirty(nil)
		return err
	}

	for _, p := range deletedFiles {
		_ = os.Remove(p)
	}
	if len(deletedFiles) > 0 {
		_ = fsutil.SyncDir(streamsDir)
	}

	js.mu.RLock()
	js.recalcStorageBytesLocked()
	js.mu.RUnlock()
	return nil
}

func (js *JetStream) buildMetaSnapshotLocked() persistedJSMeta {
	names := make([]string, 0, len(js.streams))
	for name, s := range js.streams {
		if s.cfg.Storage != "memory" {
			names = append(names, name)
		}
	}
	sort.Strings(names)

	meta := persistedJSMeta{Version: 1, Streams: make([]*persistedStreamMeta, 0, len(names))}
	for _, name := range names {
		s := js.streams[name]
		del := make([]uint64, 0, len(s.deleted))
		for dseq := range s.deleted {
			del = append(del, dseq)
		}
		sort.Slice(del, func(i, j int) bool { return del[i] < del[j] })

		dedupCopy := make(map[string]jsDedupEntry, len(s.dedup))
		for k, v := range s.dedup {
			dedupCopy[k] = v
		}

		var consumers []*persistedConsumerState
		cNames := make([]string, 0, len(s.consumers))
		for cname, c := range s.consumers {
			if c.cfg.Durable != "" {
				cNames = append(cNames, cname)
			}
		}
		sort.Strings(cNames)
		for _, cname := range cNames {
			c := s.consumers[cname]
			consumers = append(consumers, &persistedConsumerState{
				Name:      c.name,
				Config:    c.cfg,
				Created:   c.created,
				NextSeq:   c.nextSeq,
				Delivered: c.delivered,
				AckFloor:  c.ackFloor,
			})
		}

		meta.Streams = append(meta.Streams, &persistedStreamMeta{
			Config:    s.cfg,
			Created:   s.created,
			FirstSeq:  s.firstSeq,
			LastSeq:   s.lastSeq,
			LastMsgID: s.lastMsgID,
			Deleted:   del,
			Dedup:     dedupCopy,
			Consumers: consumers,
		})
	}
	return meta
}

func (js *JetStream) recalcStorageBytesLocked() {
	var total int64
	if info, err := os.Stat(js.metaPath()); err == nil {
		total += info.Size()
	}
	for name, s := range js.streams {
		if s.cfg.Storage != "memory" {
			if info, err := os.Stat(js.streamFilePath(name)); err == nil {
				total += info.Size()
			}
		}
	}
	js.storageBytes.Store(total)
}

func atomicWriteFile(path string, data []byte) error {
	return fsutil.AtomicWriteFile(path, data, 0o644)
}
