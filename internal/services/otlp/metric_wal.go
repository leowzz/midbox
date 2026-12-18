package otlp

import (
	"bufio"
	"bytes"
	"encoding/json"
	"math"
	"sort"
	"strconv"
)

type walMetricSeries struct {
	RecordType         string         `json:"_t"`
	ID                 uint32         `json:"id"`
	Name               string         `json:"name"`
	Description        string         `json:"description,omitempty"`
	Unit               string         `json:"unit,omitempty"`
	Type               string         `json:"type"`
	Service            string         `json:"service"`
	ScopeName          string         `json:"scope_name,omitempty"`
	Attributes         map[string]any `json:"attributes,omitempty"`
	ResourceAttributes map[string]any `json:"resource_attributes,omitempty"`
}

func (ws walMetricSeries) toMetricRecordTemplate() MetricRecord {
	return MetricRecord{
		Name:               ws.Name,
		Description:        ws.Description,
		Unit:               ws.Unit,
		Type:               ws.Type,
		Service:            ws.Service,
		ScopeName:          ws.ScopeName,
		Attributes:         ws.Attributes,
		ResourceAttributes: ws.ResourceAttributes,
	}
}

type walMetricPoint struct {
	RecordType     string    `json:"_t"`
	SeriesID       uint32    `json:"s"`
	TimeUnixNano   int64     `json:"t"`
	Value          float64   `json:"v"`
	Count          uint64    `json:"c,omitempty"`
	Sum            float64   `json:"sum,omitempty"`
	BucketCounts   []uint64  `json:"bc,omitempty"`
	ExplicitBounds []float64 `json:"eb,omitempty"`
}

func safeWALFloat(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return v
}

func appendMetricSeriesWALLine(dst []byte, meta *metricSeriesMeta) ([]byte, error) {
	b, err := json.Marshal(walMetricSeries{
		RecordType:         "s",
		ID:                 meta.ID,
		Name:               meta.Name,
		Description:        meta.Description,
		Unit:               meta.Unit,
		Type:               meta.Type,
		Service:            meta.Service,
		ScopeName:          meta.ScopeName,
		Attributes:         meta.Attributes,
		ResourceAttributes: meta.ResourceAttributes,
	})
	if err != nil {
		return dst, err
	}
	dst = append(dst, b...)
	dst = append(dst, '\n')
	return dst, nil
}

func appendMetricPointWALLine(dst []byte, pt metricPoint) ([]byte, error) {
	if pt.hist != nil {
		b, err := json.Marshal(walMetricPoint{
			RecordType:     "p",
			SeriesID:       pt.meta.ID,
			TimeUnixNano:   pt.timeUnixNano,
			Value:          safeWALFloat(pt.value),
			Count:          pt.hist.count,
			Sum:            safeWALFloat(pt.hist.sum),
			BucketCounts:   pt.hist.bucketCounts,
			ExplicitBounds: pt.hist.explicitBounds,
		})
		if err != nil {
			return dst, err
		}
		dst = append(dst, b...)
		dst = append(dst, '\n')
		return dst, nil
	}

	dst = append(dst, `{"_t":"p","s":`...)
	dst = strconv.AppendUint(dst, uint64(pt.meta.ID), 10)
	dst = append(dst, `,"t":`...)
	dst = strconv.AppendInt(dst, pt.timeUnixNano, 10)
	dst = append(dst, `,"v":`...)
	dst = strconv.AppendFloat(dst, safeWALFloat(pt.value), 'g', -1, 64)
	dst = append(dst, "}\n"...)
	return dst, nil
}

// parseCompactMetricPointFast decodes standard gauge/sum compact WAL lines
// `{"_t":"p","s":<uint>,"t":<int>,"v":<float>}` without reflection or allocations.
// Returns ok=false for histograms or non-canonical JSON so caller falls back to json.Unmarshal.
func parseCompactMetricPointFast(line []byte) (seriesID uint32, ts int64, val float64, ok bool) {
	const prefix = `{"_t":"p","s":`
	if !bytes.HasPrefix(line, []byte(prefix)) || len(line) < len(prefix)+12 || line[len(line)-1] != '}' {
		return 0, 0, 0, false
	}
	rest := line[len(prefix) : len(line)-1]
	tSep := bytes.Index(rest, []byte(`,"t":`))
	if tSep <= 0 {
		return 0, 0, 0, false
	}
	sid, err := strconv.ParseUint(string(rest[:tSep]), 10, 32)
	if err != nil || sid == 0 {
		return 0, 0, 0, false
	}
	rest = rest[tSep+5:]
	vSep := bytes.Index(rest, []byte(`,"v":`))
	if vSep <= 0 {
		return 0, 0, 0, false
	}
	tsVal, err := strconv.ParseInt(string(rest[:vSep]), 10, 64)
	if err != nil {
		return 0, 0, 0, false
	}
	valBytes := rest[vSep+5:]
	if len(valBytes) == 0 || bytes.IndexByte(valBytes, ',') >= 0 {
		return 0, 0, 0, false
	}
	fVal, err := strconv.ParseFloat(string(valBytes), 64)
	if err != nil {
		return 0, 0, 0, false
	}
	return uint32(sid), tsVal, fVal, true
}

func (s *Store) loadMetricsWALLocked(path string, cutoff, nowNs int64) (expiredMetrics int, legacyDetected bool, err error) {
	fileSeries := make(map[uint32]walMetricSeries)
	fileMeta := make(map[uint32]*metricSeriesMeta)
	var maxFileSeriesID uint32

	pushCompactPoint := func(fileID uint32, ts int64, val float64, hist *metricHistogram) {
		ws, exists := fileSeries[fileID]
		if !exists {
			return
		}
		if ts <= 0 {
			ts = nowNs
		}
		if cutoff > 0 && ts < cutoff {
			expiredMetrics++
			return
		}
		var meta *metricSeriesMeta
		if cached := fileMeta[fileID]; cached != nil && cached.refCount > 0 {
			cached.refCount++
			meta = cached
		} else {
			meta = s.internSeriesWithIDLocked(ws.toMetricRecordTemplate(), fileID)
			fileMeta[fileID] = meta
		}
		s.pushMetricPointLocked(metricPoint{
			meta:         meta,
			hist:         hist,
			timeUnixNano: ts,
			value:        val,
		})
	}

	err = s.loadJSONL(path, func(line []byte) {
		if sid, ts, val, ok := parseCompactMetricPointFast(line); ok {
			s.metricsWAL.lines++
			pushCompactPoint(sid, ts, val, nil)
			return
		}

		if bytes.Contains(line, []byte(`"_t"`)) {
			var hdr struct {
				RecordType string `json:"_t"`
			}
			if uerr := json.Unmarshal(line, &hdr); uerr == nil {
				switch hdr.RecordType {
				case "s":
					var ws walMetricSeries
					if uerr := json.Unmarshal(line, &ws); uerr == nil && ws.ID > 0 && ws.Name != "" {
						s.metricsWAL.lines++
						if ws.ID > maxFileSeriesID {
							maxFileSeriesID = ws.ID
						}
						fileSeries[ws.ID] = ws
						delete(fileMeta, ws.ID)
					}
					return
				case "p":
					var wp walMetricPoint
					if uerr := json.Unmarshal(line, &wp); uerr == nil && wp.SeriesID > 0 {
						s.metricsWAL.lines++
						var hist *metricHistogram
						if wp.Count != 0 || wp.Sum != 0 || len(wp.BucketCounts) > 0 || len(wp.ExplicitBounds) > 0 {
							hist = &metricHistogram{
								count:          wp.Count,
								sum:            wp.Sum,
								bucketCounts:   wp.BucketCounts,
								explicitBounds: wp.ExplicitBounds,
							}
						}
						pushCompactPoint(wp.SeriesID, wp.TimeUnixNano, wp.Value, hist)
					}
					return
				}
			}
		}

		// Legacy flat MetricRecord JSONL line.
		var m MetricRecord
		if uerr := json.Unmarshal(line, &m); uerr == nil && m.Name != "" {
			s.metricsWAL.lines++
			legacyDetected = true
			normalizeMetricTimestamp(&m, nowNs)
			if cutoff > 0 && m.TimeUnixNano < cutoff {
				expiredMetrics++
				return
			}
			s.addMetricMem(m)
		}
	})
	if err != nil {
		return expiredMetrics, legacyDetected, err
	}

	if maxFileSeriesID > s.nextSeriesID {
		s.nextSeriesID = maxFileSeriesID
	}
	s.metricsWrittenSeries = make(map[uint32]struct{}, len(s.seriesByID))
	for fileID, meta := range fileMeta {
		if meta != nil && meta.refCount > 0 && meta.ID == fileID && s.seriesByID[fileID] == meta {
			s.metricsWrittenSeries[fileID] = struct{}{}
		}
	}
	return expiredMetrics, legacyDetected, nil
}

func (s *Store) newMetricsWALCompactor() walCompactor[metricPoint] {
	compactedSeries := make(map[uint32]struct{})
	lineBuf := make([]byte, 0, 256)

	writeSeriesDef := func(bw *bufio.Writer, meta *metricSeriesMeta) (int, int64, error) {
		var err error
		lineBuf, err = appendMetricSeriesWALLine(lineBuf[:0], meta)
		if err != nil {
			return 0, 0, nil
		}
		n, err := bw.Write(lineBuf)
		if err != nil {
			return 0, 0, err
		}
		return 1, int64(n), nil
	}

	writePoint := func(bw *bufio.Writer, pt metricPoint) (int, int64, error) {
		var err error
		lineBuf, err = appendMetricPointWALLine(lineBuf[:0], pt)
		if err != nil {
			return 0, 0, nil
		}
		n, err := bw.Write(lineBuf)
		if err != nil {
			return 0, 0, err
		}
		return 1, int64(n), nil
	}

	return walCompactor[metricPoint]{
		writeSnapshot: func(bw *bufio.Writer, snapshot []metricPoint) (int, int64, error) {
			if len(snapshot) == 0 {
				return 0, 0, nil
			}
			// Emit all unique series definitions once at the top of the compacted WAL.
			uniqueMetas := make([]*metricSeriesMeta, 0, 64)
			for _, pt := range snapshot {
				if pt.meta == nil {
					continue
				}
				if _, seen := compactedSeries[pt.meta.ID]; !seen {
					compactedSeries[pt.meta.ID] = struct{}{}
					uniqueMetas = append(uniqueMetas, pt.meta)
				}
			}
			sort.Slice(uniqueMetas, func(i, j int) bool {
				return uniqueMetas[i].ID < uniqueMetas[j].ID
			})

			lines := 0
			var totalBytes int64
			for _, meta := range uniqueMetas {
				l, n, err := writeSeriesDef(bw, meta)
				if err != nil {
					return lines, totalBytes, err
				}
				lines += l
				totalBytes += n
			}
			for _, pt := range snapshot {
				if pt.meta == nil {
					continue
				}
				l, n, err := writePoint(bw, pt)
				if err != nil {
					return lines, totalBytes, err
				}
				lines += l
				totalBytes += n
			}
			return lines, totalBytes, nil
		},
		writeDelta: func(bw *bufio.Writer, delta []metricPoint) (int, int64, error) {
			lines := 0
			var totalBytes int64
			for _, pt := range delta {
				if pt.meta == nil {
					continue
				}
				if _, seen := compactedSeries[pt.meta.ID]; !seen {
					l, n, err := writeSeriesDef(bw, pt.meta)
					if err != nil {
						return lines, totalBytes, err
					}
					if l > 0 {
						compactedSeries[pt.meta.ID] = struct{}{}
					}
					lines += l
					totalBytes += n
				}
				l, n, err := writePoint(bw, pt)
				if err != nil {
					return lines, totalBytes, err
				}
				lines += l
				totalBytes += n
			}
			return lines, totalBytes, nil
		},
		onCommitLocked: func() {
			// Keep only series that are still live in memory so metricsWrittenSeries stays bounded.
			for id := range compactedSeries {
				if _, live := s.seriesByID[id]; !live {
					delete(compactedSeries, id)
				}
			}
			s.metricsWrittenSeries = compactedSeries
		},
	}
}
