package nacos

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	"github.com/leo/midbox/internal/core"
)

const nacosDigestKeyCap = 2000

// CaptureStateDigest implements core.StateDigestProvider so `midbox diff` reports
// exact config-level, namespace-level, and persistent-service-level diffs across
// global world snapshots.
func (s *Service) CaptureStateDigest(_ context.Context) (map[string]any, error) {
	s.mu.Lock()
	store := s.store
	s.mu.Unlock()
	if store == nil {
		return nil, fmt.Errorf("nacos service is not running")
	}

	keysMap := make(map[string]any)
	truncated := false

	store.mu.RLock()
	defer store.mu.RUnlock()

	// 1. Custom namespaces
	nsIDs := make([]string, 0, len(store.namespaces))
	for id := range store.namespaces {
		if id != PublicNamespaceID {
			nsIDs = append(nsIDs, id)
		}
	}
	sort.Strings(nsIDs)
	for _, id := range nsIDs {
		if len(keysMap) >= nacosDigestKeyCap {
			truncated = true
			break
		}
		ns := store.namespaces[id]
		keysMap["namespace:"+id] = hashStrings(ns.ShowName, ns.Desc)
	}

	// 2. Hosted config files
	cfgKeys := make([]ConfigKey, 0, len(store.configs))
	for k := range store.configs {
		cfgKeys = append(cfgKeys, k)
	}
	sort.Slice(cfgKeys, func(i, j int) bool { return cfgKeys[i].String() < cfgKeys[j].String() })
	for _, k := range cfgKeys {
		if len(keysMap) >= nacosDigestKeyCap {
			truncated = true
			break
		}
		item := store.configs[k]
		keysMap["config:"+k.String()] = fmt.Sprintf("%s:%s", item.Type, item.MD5)
	}

	// 3. Persistent naming services & non-ephemeral instances
	svcKeys := make([]ServiceKey, 0, len(store.services))
	for k := range store.services {
		svcKeys = append(svcKeys, k)
	}
	sort.Slice(svcKeys, func(i, j int) bool { return svcKeys[i].String() < svcKeys[j].String() })
	for _, k := range svcKeys {
		if len(keysMap) >= nacosDigestKeyCap {
			truncated = true
			break
		}
		svc := store.services[k]
		var parts []string
		for instKey, inst := range svc.Instances {
			if inst.Ephemeral {
				continue
			}
			parts = append(parts, fmt.Sprintf("%s=%v/%v/%g", instKey, inst.Healthy, inst.Enabled, inst.Weight))
		}
		if len(parts) == 0 && len(svc.Metadata) == 0 && svc.ProtectThreshold == 0 {
			continue
		}
		sort.Strings(parts)
		keysMap["service:"+k.String()] = hashStrings(append([]string{fmt.Sprintf("pt=%g", svc.ProtectThreshold)}, parts...)...)
	}

	return map[string]any{
		"keys":      keysMap,
		"truncated": truncated,
	}, nil
}

// ScanCanaries implements core.CanaryScanner across all hosted Nacos configs,
// namespaces, and naming service/instance metadata.
func (s *Service) ScanCanaries(_ context.Context, canaries []string, limit int) ([]core.CanaryHit, error) {
	s.mu.Lock()
	store := s.store
	s.mu.Unlock()
	if store == nil {
		return nil, fmt.Errorf("nacos service is not running")
	}
	if limit <= 0 {
		limit = 50
	}
	if len(canaries) == 0 {
		return nil, nil
	}

	lowerCanaries := make([]string, len(canaries))
	for i, c := range canaries {
		lowerCanaries[i] = strings.ToLower(c)
	}

	var hits []core.CanaryHit
	check := func(loc, text string) {
		if len(hits) >= limit || text == "" {
			return
		}
		low := strings.ToLower(text)
		for i, c := range canaries {
			if len(hits) >= limit {
				break
			}
			if idx := strings.Index(low, lowerCanaries[i]); idx >= 0 {
				snip := text
				if runes := []rune(snip); len(runes) > 120 {
					snip = string(runes[:120]) + "..."
				}
				snip = strings.ReplaceAll(strings.ReplaceAll(snip, "\r", " "), "\n", " ")
				hits = append(hits, core.CanaryHit{
					Canary:   c,
					Location: loc,
					Snippet:  snip,
				})
			}
		}
	}

	store.mu.RLock()
	defer store.mu.RUnlock()

	for k, item := range store.configs {
		if len(hits) >= limit {
			break
		}
		loc := "nacos:config:" + k.String()
		check(loc, item.DataID)
		check(loc, item.Content)
		check(loc+":desc", item.Desc)
		check(loc+":tags", item.Tags)
	}

	for k, svc := range store.services {
		if len(hits) >= limit {
			break
		}
		loc := "nacos:service:" + k.String()
		for mk, mv := range svc.Metadata {
			check(loc+":meta."+mk, mk+"="+mv)
		}
		for _, inst := range svc.Instances {
			if len(hits) >= limit {
				break
			}
			for mk, mv := range inst.Metadata {
				check(loc+":"+inst.InstanceID+"."+mk, mk+"="+mv)
			}
		}
	}

	return hits, nil
}

func hashStrings(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		_, _ = h.Write([]byte(p))
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil)[:8])
}
