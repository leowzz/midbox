package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type partialMeta struct {
	Engine       string    `json:"engine"`
	MajorVersion string    `json:"major_version"`
	FullVersion  string    `json:"full_version,omitempty"`
	Platform     string    `json:"platform"`
	URL          string    `json:"url"`
	ArchiveExt   string    `json:"archive_ext,omitempty"`
	TotalBytes   int64     `json:"total_bytes"`
	ETag         string    `json:"etag,omitempty"`
	LastModified string    `json:"last_modified,omitempty"`
	UpdatedAt    time.Time `json:"updated_at"`
}

func partialArchivePath(parentDir, platform, ext string) string {
	if ext == "" {
		ext = ".tar.gz"
	}
	return filepath.Join(parentDir, ".partial-"+platform+ext)
}

func partialMetaPath(parentDir, platform string) string {
	return filepath.Join(parentDir, ".partial-"+platform+".meta.json")
}

// InspectPartial checks whether an incomplete resumable download exists on disk
// for the requested engine/version in the manager's default cache directory.
func (m *Manager) InspectPartial(engine, version string) (*PartialInfo, error) {
	return m.inspectPartialInCache(m.cacheDir, engine, version, "")
}

// InspectPartialWithURL checks whether an incomplete resumable download matching
// the resolved download URL (including optional customURL override) exists on disk.
func (m *Manager) InspectPartialWithURL(engine, version, customURL string) (*PartialInfo, error) {
	return m.inspectPartialInCache(m.cacheDir, engine, version, customURL)
}

func (m *Manager) inspectPartialInCache(cacheDir, engine, version, customURL string) (*PartialInfo, error) {
	eng, err := validateEngine(engine)
	if err != nil {
		return nil, err
	}
	major, fullVersion, downloadURL, err := m.resolveEngineDownloadURL(eng, customURL, version)
	if err != nil {
		return nil, err
	}
	parentDir := filepath.Join(cacheDir, eng, major)
	metaPath := partialMetaPath(parentDir, m.platformDirName())

	meta, err := readPartialMeta(metaPath)
	if err != nil || meta == nil || meta.URL != downloadURL {
		return nil, nil
	}
	ext := meta.ArchiveExt
	if ext == "" {
		ext = archiveExtOrDefault(downloadURL)
	}
	partPath := partialArchivePath(parentDir, m.platformDirName(), ext)
	fi, err := os.Stat(partPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	if fi.IsDir() || fi.Size() <= 0 {
		return nil, nil
	}
	if meta.FullVersion == "" {
		meta.FullVersion = fullVersion
	}
	pct := computePercent(fi.Size(), meta.TotalBytes)
	return &PartialInfo{
		Engine:          eng,
		MajorVersion:    major,
		FullVersion:     meta.FullVersion,
		Platform:        m.platformDirName(),
		URL:             meta.URL,
		DownloadedBytes: fi.Size(),
		TotalBytes:      meta.TotalBytes,
		Percent:         pct,
		Resumable:       true,
		UpdatedAt:       meta.UpdatedAt,
	}, nil
}

// DiscardPartial deletes any incomplete partial download files for the engine/version.
func (m *Manager) DiscardPartial(engine, version string) error {
	return m.discardPartialInCache(m.cacheDir, engine, version)
}

func (m *Manager) discardPartialInCache(cacheDir, engine, version string) error {
	eng, err := validateEngine(engine)
	if err != nil {
		return err
	}
	major, _, _, err := m.resolveEngineDownloadURL(eng, "", version)
	if err != nil {
		return err
	}
	lockKey := fmt.Sprintf("%s|%s|%s|%s", cacheDir, eng, major, m.platformDirName())
	lk := m.targetLock(lockKey)
	lk.Lock()
	defer lk.Unlock()

	parentDir := filepath.Join(cacheDir, eng, major)
	removePartialFiles(parentDir, m.platformDirName())
	return nil
}

func removePartialFiles(parentDir, platform string) {
	prefix := ".partial-" + platform + "."
	entries, err := os.ReadDir(parentDir)
	if err != nil {
		_ = os.Remove(partialMetaPath(parentDir, platform))
		return
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), prefix) {
			_ = os.RemoveAll(filepath.Join(parentDir, entry.Name()))
		}
	}
}

func readPartialMeta(path string) (*partialMeta, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var meta partialMeta
	if err := json.Unmarshal(data, &meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

func writePartialMeta(path string, meta partialMeta) {
	meta.UpdatedAt = time.Now().UTC()
	data, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return
	}
	_ = os.WriteFile(path, data, 0o644)
}

func (m *Manager) downloadFileResumable(
	ctx context.Context,
	parentDir, eng, major, fullVersion, downloadURL string,
	onProgress func(ProgressEvent),
) (string, error) {
	platform := m.platformDirName()
	archiveExt := archiveExtOrDefault(downloadURL)
	partPath := partialArchivePath(parentDir, platform, archiveExt)
	metaPath := partialMetaPath(parentDir, platform)

	emit := func(ev ProgressEvent) {
		if onProgress == nil {
			return
		}
		ev.Engine = eng
		ev.Version = major
		ev.FullVersion = fullVersion
		ev.URL = downloadURL
		ev.UpdatedAt = time.Now().UTC()
		ev.Percent = computePercent(ev.DownloadedBytes, ev.TotalBytes)
		onProgress(ev)
	}

	var existingSize int64
	var existingMeta *partialMeta
	if fi, err := os.Stat(partPath); err == nil && !fi.IsDir() && fi.Size() > 0 {
		if meta, err := readPartialMeta(metaPath); err == nil && meta != nil && meta.URL == downloadURL {
			existingSize = fi.Size()
			existingMeta = meta
		} else {
			removePartialFiles(parentDir, platform)
		}
	}

	// If a complete archive is already sitting on disk from a prior interrupted extraction, reuse it.
	if existingMeta != nil && existingMeta.TotalBytes > 0 && existingSize == existingMeta.TotalBytes {
		emit(ProgressEvent{
			Phase:           PhaseDownloading,
			DownloadedBytes: existingSize,
			TotalBytes:      existingMeta.TotalBytes,
			Resumed:         true,
			CanResume:       true,
		})
		return partPath, nil
	}
	// Guard against corrupted partial file larger than recorded total.
	if existingMeta != nil && existingMeta.TotalBytes > 0 && existingSize > existingMeta.TotalBytes {
		removePartialFiles(parentDir, platform)
		existingSize = 0
		existingMeta = nil
	}

	for attempt := 0; attempt < 2; attempt++ {
		emit(ProgressEvent{
			Phase:           PhaseConnecting,
			DownloadedBytes: existingSize,
			TotalBytes:      partialTotal(existingMeta),
			Resumed:         existingSize > 0,
			CanResume:       existingSize > 0,
		})

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, downloadURL, nil)
		if err != nil {
			return "", fmt.Errorf("build download request: %w", err)
		}
		req.Header.Set("User-Agent", "midbox-runtime-manager/1.0")
		if strings.EqualFold(req.URL.Host, "ghcr.io") {
			// Anonymous public token required by ghcr.io for Homebrew Core bottle blobs.
			req.Header.Set("Authorization", "Bearer QQ==")
		}
		if existingSize > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", existingSize))
			if existingMeta != nil {
				if etag := strings.TrimSpace(existingMeta.ETag); etag != "" && !strings.HasPrefix(etag, "W/") {
					req.Header.Set("If-Range", etag)
				} else if lm := strings.TrimSpace(existingMeta.LastModified); lm != "" {
					req.Header.Set("If-Range", lm)
				}
			}
		}

		resp, err := m.httpClient.Do(req)
		if err != nil {
			return "", fmt.Errorf("download %s: %w", downloadURL, err)
		}

		if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable && existingSize > 0 {
			totalFromRange := parseContentRangeTotal(resp.Header.Get("Content-Range"))
			resp.Body.Close()
			if totalFromRange > 0 && existingSize == totalFromRange {
				emit(ProgressEvent{
					Phase:           PhaseDownloading,
					DownloadedBytes: existingSize,
					TotalBytes:      totalFromRange,
					Resumed:         true,
					CanResume:       true,
				})
				return partPath, nil
			}
			// Stale offset; discard partial file and retry cleanly from byte 0.
			removePartialFiles(parentDir, platform)
			existingSize = 0
			existingMeta = nil
			continue
		}

		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
			resp.Body.Close()
			return "", fmt.Errorf("download %s failed with HTTP %d", downloadURL, resp.StatusCode)
		}

		var (
			startOffset int64
			totalBytes  int64
			resumed     bool
			canResume   bool
			openFlags   int
		)

		if resp.StatusCode == http.StatusPartialContent && existingSize > 0 {
			rangeStart, rangeTotal, ok := parseContentRange(resp.Header.Get("Content-Range"))
			if ok && rangeStart == existingSize {
				startOffset = existingSize
				if rangeTotal > 0 {
					totalBytes = rangeTotal
				} else if resp.ContentLength > 0 {
					totalBytes = existingSize + resp.ContentLength
				} else {
					totalBytes = partialTotal(existingMeta)
				}
				resumed = true
				canResume = true
				openFlags = os.O_WRONLY | os.O_CREATE
			} else {
				// Unexpected Content-Range; fall back to clean download from 0.
				resp.Body.Close()
				removePartialFiles(parentDir, platform)
				existingSize = 0
				existingMeta = nil
				continue
			}
		} else {
			startOffset = 0
			totalBytes = resp.ContentLength
			resumed = false
			canResume = strings.Contains(strings.ToLower(resp.Header.Get("Accept-Ranges")), "bytes")
			openFlags = os.O_WRONLY | os.O_CREATE | os.O_TRUNC
		}

		meta := partialMeta{
			Engine:       eng,
			MajorVersion: major,
			FullVersion:  fullVersion,
			Platform:     platform,
			URL:          downloadURL,
			ArchiveExt:   archiveExt,
			TotalBytes:   totalBytes,
			ETag:         strings.TrimSpace(resp.Header.Get("ETag")),
			LastModified: strings.TrimSpace(resp.Header.Get("Last-Modified")),
		}
		writePartialMeta(metaPath, meta)

		file, err := os.OpenFile(partPath, openFlags, 0o644)
		if err != nil {
			resp.Body.Close()
			return "", fmt.Errorf("open partial download file: %w", err)
		}
		if startOffset > 0 {
			if _, err := file.Seek(startOffset, io.SeekStart); err != nil {
				file.Close()
				resp.Body.Close()
				return "", fmt.Errorf("seek partial download file: %w", err)
			}
		}

		emit(ProgressEvent{
			Phase:           PhaseDownloading,
			DownloadedBytes: startOffset,
			TotalBytes:      totalBytes,
			Resumed:         resumed,
			CanResume:       canResume,
		})

		reader := newSpeedProgressReader(resp.Body, startOffset, totalBytes, resumed, canResume, emit)
		_, copyErr := io.Copy(file, reader)
		closeErr := file.Close()
		resp.Body.Close()

		// Persist updated timestamp so partial metadata reflects latest progress.
		writePartialMeta(metaPath, meta)

		if copyErr != nil {
			return "", fmt.Errorf("read download stream from %s: %w", downloadURL, copyErr)
		}
		if closeErr != nil {
			return "", fmt.Errorf("close downloaded archive: %w", closeErr)
		}

		finalDownloaded := reader.downloaded
		finalTotal := totalBytes
		if finalTotal <= 0 {
			finalTotal = finalDownloaded
		}
		emit(ProgressEvent{
			Phase:            PhaseDownloading,
			DownloadedBytes:  finalDownloaded,
			TotalBytes:       finalTotal,
			SpeedBytesPerSec: reader.currentSpeed(),
			ETASeconds:       0,
			Resumed:          resumed,
			CanResume:        canResume,
		})
		return partPath, nil
	}

	return "", fmt.Errorf("download %s failed after range reset", downloadURL)
}

func partialTotal(meta *partialMeta) int64 {
	if meta == nil {
		return 0
	}
	return meta.TotalBytes
}

func computePercent(downloaded, total int64) float64 {
	if total <= 0 || downloaded <= 0 {
		return 0
	}
	pct := float64(downloaded) * 100 / float64(total)
	if pct > 100 {
		pct = 100
	}
	return math.Round(pct*10) / 10
}

// parseContentRange parses "bytes <start>-<end>/<total|*>".
func parseContentRange(header string) (start int64, total int64, ok bool) {
	trimmed := strings.TrimSpace(header)
	if !strings.HasPrefix(strings.ToLower(trimmed), "bytes ") {
		return 0, 0, false
	}
	spec := strings.TrimSpace(trimmed[len("bytes "):])
	parts := strings.SplitN(spec, "/", 2)
	if len(parts) != 2 {
		return 0, 0, false
	}
	bounds := strings.SplitN(strings.TrimSpace(parts[0]), "-", 2)
	if len(bounds) != 2 {
		return 0, 0, false
	}
	s, err := strconv.ParseInt(strings.TrimSpace(bounds[0]), 10, 64)
	if err != nil || s < 0 {
		return 0, 0, false
	}
	totalStr := strings.TrimSpace(parts[1])
	if totalStr != "*" {
		t, err := strconv.ParseInt(totalStr, 10, 64)
		if err != nil || t <= 0 {
			return 0, 0, false
		}
		total = t
	}
	return s, total, true
}

// parseContentRangeTotal parses "bytes */<total>".
func parseContentRangeTotal(header string) int64 {
	trimmed := strings.TrimSpace(header)
	idx := strings.LastIndexByte(trimmed, '/')
	if idx < 0 || idx+1 >= len(trimmed) {
		return 0
	}
	val, err := strconv.ParseInt(strings.TrimSpace(trimmed[idx+1:]), 10, 64)
	if err != nil || val <= 0 {
		return 0
	}
	return val
}

type speedSample struct {
	at    time.Time
	bytes int64
}

type speedProgressReader struct {
	r          io.Reader
	downloaded int64
	total      int64
	resumed    bool
	canResume  bool
	emit       func(ProgressEvent)
	lastEmit   time.Time
	samples    []speedSample
	speedEMA   float64
}

func newSpeedProgressReader(
	r io.Reader,
	startOffset, total int64,
	resumed, canResume bool,
	emit func(ProgressEvent),
) *speedProgressReader {
	now := time.Now()
	return &speedProgressReader{
		r:          r,
		downloaded: startOffset,
		total:      total,
		resumed:    resumed,
		canResume:  canResume,
		emit:       emit,
		lastEmit:   now,
		samples:    []speedSample{{at: now, bytes: startOffset}},
	}
}

func (p *speedProgressReader) Read(buf []byte) (int, error) {
	n, err := p.r.Read(buf)
	if n > 0 {
		p.downloaded += int64(n)
		now := time.Now()
		if now.Sub(p.lastEmit) >= 150*time.Millisecond || (p.total > 0 && p.downloaded >= p.total) {
			p.recordSample(now)
			speed := p.currentSpeed()
			var eta int64
			if p.total > p.downloaded && speed > 0 {
				eta = int64(math.Ceil(float64(p.total-p.downloaded) / speed))
			}
			p.lastEmit = now
			p.emit(ProgressEvent{
				Phase:            PhaseDownloading,
				DownloadedBytes:  p.downloaded,
				TotalBytes:       p.total,
				SpeedBytesPerSec: math.Round(speed),
				ETASeconds:       eta,
				Resumed:          p.resumed,
				CanResume:        p.canResume,
			})
		}
	}
	return n, err
}

func (p *speedProgressReader) recordSample(now time.Time) {
	p.samples = append(p.samples, speedSample{at: now, bytes: p.downloaded})
	cutoff := now.Add(-2 * time.Second)
	trim := 0
	for trim < len(p.samples)-1 && p.samples[trim].at.Before(cutoff) {
		trim++
	}
	if trim > 0 {
		p.samples = p.samples[trim:]
	}
	if len(p.samples) >= 2 {
		first := p.samples[0]
		last := p.samples[len(p.samples)-1]
		dt := last.at.Sub(first.at).Seconds()
		if dt > 0.05 {
			inst := float64(last.bytes-first.bytes) / dt
			if p.speedEMA == 0 {
				p.speedEMA = inst
			} else {
				p.speedEMA = 0.45*inst + 0.55*p.speedEMA
			}
		}
	}
}

func (p *speedProgressReader) currentSpeed() float64 {
	if p.speedEMA > 0 {
		return p.speedEMA
	}
	if len(p.samples) >= 2 {
		first := p.samples[0]
		last := p.samples[len(p.samples)-1]
		dt := last.at.Sub(first.at).Seconds()
		if dt > 0 {
			return float64(last.bytes-first.bytes) / dt
		}
	}
	return 0
}
