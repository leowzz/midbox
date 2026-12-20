package home

import (
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
)

const (
	checkpointFile = "checkpoint.json"
	stagingFile    = ".midbox-home-checkpoint.tmp"
)

var errCheckpoint = errors.New("invalid or incompatible telemetry checkpoint")

type checkpoint struct {
	Version          int      `json:"version"`
	Target           string   `json:"target"`
	Owner            string   `json:"owner"`
	Source           string   `json:"source"`
	RetentionMinutes int      `json:"retentionMinutes"`
	At               int64    `json:"at"`
	Series           []Series `json:"series"`
	Checksum         string   `json:"checksum,omitempty"`
}

// Detect accidental corruption, including changes to otherwise valid numbers.
// The directory and its owner must be trusted; a checksum is not a signature.
func (cp checkpoint) checksum() (string, error) {
	cp.Checksum = ""
	data, err := json.Marshal(cp)
	if err != nil {
		return "", errCheckpoint
	}
	return fmt.Sprintf("%x", sha256.Sum256(data)), nil
}

func lockStateDir(path string) (*os.Root, *os.File, error) {
	badDir := errors.New("expected a private telemetry directory")
	info, err := os.Lstat(path)
	if err != nil || !filepath.IsAbs(path) || !info.IsDir() ||
		(runtime.GOOS != "windows" && info.Mode().Perm() != 0700) {
		return nil, nil, badDir
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, nil, badDir
	}
	opened, err := root.Stat(".")
	if err != nil || !os.SameFile(info, opened) {
		_ = root.Close()
		return nil, nil, badDir
	}
	lock, err := lockDirectory(root)
	if err != nil {
		_ = root.Close()
		return nil, nil, errors.New("cannot exclusively lock telemetry directory")
	}
	return root, lock, nil
}

// All paths are fixed single components below the locked directory. Never
// follow a stale link, truncate an existing file or open a FIFO for reading.
func privateFile(root *os.Root, name string) (os.FileInfo, error) {
	fi, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil || !fi.Mode().IsRegular() || fi.Size() > maxCheckpointBytes ||
		(runtime.GOOS != "windows" && fi.Mode().Perm()&0077 != 0) {
		return nil, errCheckpoint
	}
	return fi, nil
}

func (s *store) restore() error {
	// A mismatched or damaged checkpoint must leave the directory intact.
	if err := s.restoreCheckpoint(); err != nil {
		return err
	}
	tmp, err := privateFile(s.root, stagingFile)
	if err != nil || (tmp != nil && s.root.Remove(stagingFile) != nil) {
		return errors.New("cannot clean incomplete telemetry checkpoint")
	}
	return nil
}

func (s *store) restoreCheckpoint() error {
	fi, err := privateFile(s.root, checkpointFile)
	if err != nil || fi == nil {
		return err
	}
	f, err := s.root.Open(checkpointFile)
	if err != nil {
		return errCheckpoint
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(fi, opened) {
		return errCheckpoint
	}
	data, err := io.ReadAll(io.LimitReader(f, maxCheckpointBytes+1))
	if err != nil || int64(len(data)) != fi.Size() {
		return errCheckpoint
	}
	var cp checkpoint
	if json.Unmarshal(data, &cp, json.RejectUnknownMembers(true)) != nil ||
		cp.Version != 1 || cp.Target != s.cfg.Target || cp.Owner != s.cfg.Owner ||
		cp.Source != s.cfg.Source || cp.RetentionMinutes < 1 || cp.RetentionMinutes > 240 ||
		cp.At <= 0 || cp.At > s.latest || len(cp.Series) != len(s.series) {
		return errCheckpoint
	}
	hash, err := cp.checksum()
	if err != nil || hash != cp.Checksum {
		return errCheckpoint
	}
	seen := make(map[string]bool)
	for _, row := range cp.Series {
		i, ok := s.pos[row.Name]
		if !ok || seen[row.Name] || row.Unit != s.series[i].Unit || !cp.validSeries(row) {
			return errCheckpoint
		}
		seen[row.Name] = true
		s.series[i] = row
	}
	s.checkpointAt, s.checkpointBytes, s.restored = cp.At, fi.Size(), true
	s.dirty = cp.RetentionMinutes != s.cfg.RetentionMinutes
	// A wider new retention policy must not revive already expired samples.
	s.expire(s.latest, min(cp.RetentionMinutes, s.cfg.RetentionMinutes))
	return nil
}

func (cp checkpoint) validSeries(row Series) bool {
	if row.Buckets == nil || len(row.Buckets) > cp.RetentionMinutes {
		return false
	}
	if len(row.Buckets) == 0 {
		return row.LastAcceptedAt == 0
	}
	prev := minuteStart(cp.At) - int64(cp.RetentionMinutes)*60
	for _, b := range row.Buckets {
		if b.Minute <= prev || b.Minute%60 != 0 || b.Count == 0 || b.Count > 1<<48 ||
			!boundedGauge(b.Min) || !boundedGauge(b.Max) || !boundedGauge(b.Last) || !boundedGauge(b.Mean) ||
			b.Last < b.Min || b.Last > b.Max || b.Mean < b.Min || b.Mean > b.Max ||
			(b.Count == 1 && b.Min != b.Max) {
			return false
		}
		prev = b.Minute
	}
	return row.LastAcceptedAt > 0 && row.LastAcceptedAt <= cp.At && minuteStart(row.LastAcceptedAt) == prev
}

func (s *store) persist(cp checkpoint) (int64, error) {
	hash, err := cp.checksum()
	if err != nil {
		return 0, err
	}
	cp.Checksum = hash
	data, err := json.Marshal(cp)
	if err != nil || len(data) > maxCheckpointBytes {
		return 0, errCheckpoint
	}
	if _, err := privateFile(s.root, checkpointFile); err != nil {
		return 0, err
	}
	f, err := s.root.OpenFile(stagingFile, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return 0, err
	}
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = s.root.Rename(stagingFile, checkpointFile)
	}
	if err != nil {
		_ = s.root.Remove(stagingFile)
		return 0, err
	}
	return int64(len(data)), syncDirectory(s.lock)
}
