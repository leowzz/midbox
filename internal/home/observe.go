package home

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"math"
	"net/http"
	"time"
)

var errObserve = errors.New("unable to verify home status for the configured target")

// Observe refuses proxy settings, redirects, mixed targets, arbitrary
// metadata and unexpected response shapes. Only a bounded Status may reach
// an agent. This verifies identity fields, not operational readiness.
func Observe(ctx context.Context, c ObserverConfig) (Status, error) {
	if !validObserver(c) {
		return Status{}, errConfig
	}
	secret, err := token(c.ReadTokenFile)
	if err != nil {
		return Status{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+c.ReadAddr+"/v1/status", nil)
	if err != nil {
		return Status{}, errObserve
	}
	req.Header.Set("Authorization", "Bearer "+secret)
	client := http.Client{
		Transport:     &http.Transport{DisableKeepAlives: true, DisableCompression: true, MaxResponseHeaderBytes: 8192},
		Timeout:       4 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		return Status{}, errObserve
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "application/json" {
		return Status{}, errObserve
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxCheckpointBytes+1))
	var status Status
	if err != nil || len(body) > maxCheckpointBytes || json.Unmarshal(body, &status, json.RejectUnknownMembers(true)) != nil ||
		!validStatus(status, c.Target, time.Now().Unix()) {
		return Status{}, errObserve
	}
	return status, nil
}

func validStatus(s Status, target string, now int64) bool {
	if s.Version != 1 || s.Target != target || !identity.MatchString(s.Owner) || !identity.MatchString(s.Source) ||
		s.SampledAt > now+5 || s.SampledAt < now-30 || s.StartedAt <= 0 || s.StartedAt > s.SampledAt ||
		s.CheckpointAt < 0 || s.CheckpointAt > s.SampledAt+1 || s.CheckpointBytes < 0 || s.CheckpointBytes > maxCheckpointBytes ||
		s.CheckpointMaxBytes != maxCheckpointBytes || len(s.Series) == 0 || len(s.Series) > 12 ||
		len(s.RejectedRequests) != len(reasons) || !validLimits(s.RetentionMinutes, s.MaxBodyBytes, s.MaxBatchPoints, s.RequestsPerSecond, s.MaxInflight, s.CheckpointSeconds) {
		return false
	}
	for _, key := range reasons {
		if _, ok := s.RejectedRequests[key]; !ok {
			return false
		}
	}
	seen := map[string]bool{}
	var last int64
	for _, series := range s.Series {
		if !metricName.MatchString(series.Name) || !metricUnit.MatchString(series.Unit) || seen[series.Name] ||
			len(series.Buckets) > s.RetentionMinutes || series.LastAcceptedAt < 0 || series.LastAcceptedAt > s.SampledAt+1 {
			return false
		}
		seen[series.Name] = true
		last = max(last, series.LastAcceptedAt)
		var prev int64
		for _, b := range series.Buckets {
			if b.Minute <= prev || b.Minute%60 != 0 || b.Minute < 60*(s.SampledAt/60-int64(s.RetentionMinutes)+1) ||
				b.Count == 0 || b.Min > b.Max || math.Abs(b.Min) > 1e15 || math.Abs(b.Max) > 1e15 ||
				b.Last < b.Min || b.Last > b.Max || math.Abs(b.Mean) > 1e15 {
				return false
			}
			prev = b.Minute
		}
		if series.LastAcceptedAt/60*60 != prev {
			return false
		}
	}
	return last == s.LastAcceptedAt
}
