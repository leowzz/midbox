package scenario

import (
	"errors"
	"regexp"
	"slices"
	"sort"
)

type Plan struct {
	Spec        Spec     `json:"spec"`
	Fingerprint string   `json:"fingerprint"`
	Target      string   `json:"target"`
	Supported   bool     `json:"supported"`
	Gaps        []string `json:"gaps"`
	Gates       []Gate   `json:"gates"`
}

type Gate struct {
	Service  string   `json:"service"`
	Status   string   `json:"status"`
	Required []string `json:"required"`
}

var capability = regexp.MustCompile(`^[a-z][a-z0-9_]{0,39}\.[a-z][a-z0-9_]{0,63}$`)

// PlanFor performs no I/O. Supported describes the local test only. A home
// review is deliberately fail-closed; it cannot grant deployment approval.
func PlanFor(s Spec, target string) (Plan, error) {
	if target != "local" && target != "home" {
		return Plan{}, errors.New("target must be local or home")
	}
	if err := validateShape(s); err != nil {
		return Plan{}, err
	}
	p := Plan{Spec: s, Target: target, Fingerprint: Fingerprint(s), Gaps: []string{}, Gates: []Gate{}}
	required := Default().Requires
	for role, needs := range required {
		for _, n := range needs {
			if !slices.Contains(s.Requires[role], n) {
				p.Gaps = append(p.Gaps, "missing "+role+":"+n)
			}
		}
	}
	for role, needs := range s.Requires {
		seen := map[string]bool{}
		for _, n := range needs {
			if seen[n] {
				return Plan{}, errors.New("duplicate capability in dependency role")
			}
			seen[n] = true
			if !slices.Contains(required[role], n) {
				p.Gaps = append(p.Gaps, "unsupported "+role+":"+n)
			}
		}
	}
	sort.Strings(p.Gaps)
	p.Supported = len(p.Gaps) == 0
	if target == "home" {
		p.Gates = HomeRequirements()
	}
	return p, nil
}

// HomeRequirements returns a fresh copy of the operating requirements. These
// are policy, independent of any example run or local receiver configuration.
func HomeRequirements() []Gate {
	return []Gate{
		{"telemetry", "unverified", []string{"access_control", "retention_and_quota", "redaction", "drop_alerts", "restart"}},
		{"cache", "unverified", []string{"authentication", "resource_limits", "cold_rebuild"}},
		{"callback", "blocked", []string{"persist_before_ack", "idempotent_delivery", "retry_budget", "audited_replay"}},
		{"data", "blocked", []string{"native_identity", "durable_writes", "offsite_backup", "restore_drill", "recovery_objectives"}},
	}
}
