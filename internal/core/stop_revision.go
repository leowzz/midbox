package core

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"sort"
)

var ErrStopScopeChanged = errors.New("workspace or active services changed; review the list again")

// StopRevision identifies an observed set of running or starting instances.
// Counters and other live metrics must not invalidate a confirmation.
func StopRevision(project, generation string, services []ServiceSnapshot) string {
	var active []string
	for _, s := range services {
		if s.State != StateStarting && s.State != StateRunning {
			continue
		}
		active = append(active, fmt.Sprintf("%q/%s/%q", s.Meta.Type, s.State, s.instanceID))
	}
	sort.Strings(active)
	key := fmt.Sprintf("%q/%q/%q", project, generation, active)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(key)))
}
