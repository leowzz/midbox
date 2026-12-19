// Package scenario reproduces a lost notification acknowledgement in an
// isolated test fixture. It never loads a workspace or activates a namespace.
package scenario

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"
)

const (
	Name     = "export-notify-retry"
	MaxBytes = 32 << 10
)

// Version identifies compatible embedded implementations. Release builds may
// stamp it with an exact version and revision using -ldflags '-X ...'.
var Version = "midbox-embedded/v1"

type Spec struct {
	Version  int                 `json:"version"`
	Name     string              `json:"name"`
	Requires map[string][]string `json:"requires"`
	Fixture  string              `json:"fixture"`
	Test     string              `json:"test"`
	Expect   Counts              `json:"expect"`
	Limits   Limits              `json:"limits"`
}

type Limits struct {
	TTL             string `json:"ttl"`
	ExternalNetwork string `json:"externalNetwork"`
}

type Counts struct {
	CallbackAttempts int `json:"callbackAttempts"`
	CompletedJobs    int `json:"completedJobs"`
	CapturedEmails   int `json:"capturedEmails"`
}

type Check struct {
	Name      string        `json:"name"`
	Expected  Counts        `json:"expected"`
	Actual    Counts        `json:"actual"`
	Passed    bool          `json:"passed"`
	Events    []Event       `json:"events"`
	Ownership []Observation `json:"ownership"`
}

// Observation captures the cumulative evidence for one expected synthetic
// event after a delivery. Totals alone cannot distinguish a misdirected email.
type Observation struct {
	AfterAttempt int    `json:"afterAttempt"`
	ID           string `json:"id"`
	Completed    bool   `json:"completed"`
	Emails       int    `json:"emails"`
}

type Event struct {
	ID    string `json:"id"`
	Step  string `json:"step"`
	Count int    `json:"count"`
}

type Report struct {
	ID            string    `json:"id"`
	Spec          Spec      `json:"spec"`
	Fingerprint   string    `json:"fingerprint"`
	Source        string    `json:"source"`
	Strategy      string    `json:"strategy"`
	Engine        string    `json:"engine"`
	EngineVersion string    `json:"engineVersion"`
	StartedAt     time.Time `json:"startedAt"`
	DurationMS    int64     `json:"durationMs"`
	Passed        bool      `json:"passed"`
	Checks        []Check   `json:"checks"`
	Unverified    []string  `json:"unverified"`
}

func Default() Spec {
	return Spec{
		Version: 1, Name: Name, Test: "export_notification_retry", Fixture: "synthetic/export-complete-v1",
		Requires: map[string][]string{"events": {"http.same_event_redelivery"}, "mail": {"smtp.capture"}, "dedupe": {"kv.conditional_insert"}},
		Expect:   Counts{CallbackAttempts: 2, CompletedJobs: 1, CapturedEmails: 1},
		Limits:   Limits{TTL: "20m", ExternalNetwork: "deny"},
	}
}

var slug = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)

func validateShape(s Spec) error {
	def := Default()
	if s.Version != 1 || !slug.MatchString(s.Name) {
		return errors.New("expected scenario version 1 and a short lowercase slug")
	}
	if s.Test != def.Test || s.Fixture != def.Fixture {
		return errors.New("unsupported test or synthetic fixture")
	}
	if s.Expect != def.Expect {
		return errors.New("retry requires two attempts, one completed job and one captured email")
	}
	ttl, err := time.ParseDuration(s.Limits.TTL)
	if err != nil || ttl <= 0 || ttl > 20*time.Minute || s.Limits.ExternalNetwork != "deny" {
		return errors.New("limits require a positive TTL up to 20m and externalNetwork=deny")
	}
	if len(s.Requires) == 0 || len(s.Requires) > 16 {
		return errors.New("expected 1 to 16 dependency roles")
	}
	for role, needs := range s.Requires {
		if !slug.MatchString(role) || len(needs) == 0 || len(needs) > 16 {
			return errors.New("invalid dependency role or requirement count")
		}
		for _, n := range needs {
			if !capability.MatchString(n) {
				return errors.New("invalid capability name")
			}
		}
	}
	return nil
}

// Validate checks both the document and the supported behavior. Planning can
// still explain missing capabilities on a well-formed, unsupported document.
func Validate(s Spec) error {
	p, err := PlanFor(s, "local")
	if err != nil {
		return err
	}
	if !p.Supported {
		return fmt.Errorf("unsupported requirements: %v", p.Gaps)
	}
	return nil
}

// Decode checks the wire format. Call PlanFor or Validate before execution.
func Decode(r io.Reader) (Spec, error) {
	var s Spec
	if err := decode(r, &s); err != nil {
		return Spec{}, err
	}
	return s, validateShape(s)
}

func decode(r io.Reader, dst any) error {
	b, err := io.ReadAll(io.LimitReader(r, MaxBytes+1))
	if err != nil {
		return err
	}
	if len(b) > MaxBytes {
		return errors.New("scenario input exceeds 32 KiB")
	}
	// A reviewed document must have a single interpretation, including
	// nested capabilities and evidence. Reject duplicate and mis-cased keys.
	if err = jsonv2.Unmarshal(b, dst, jsonv2.RejectUnknownMembers(true)); err != nil {
		return fmt.Errorf("invalid scenario JSON: %w", err)
	}
	return nil
}

// Fingerprint covers the versioned inputs and assertions, never the strategy
// being compared. It identifies equivalent inputs, not the author of a file.
func Fingerprint(s Spec) string {
	b, _ := json.Marshal(s)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func NewReport(s Spec, source, strategy, engine, engineVersion string) Report {
	var id [16]byte
	rand.Read(id[:])
	return Report{ID: hex.EncodeToString(id[:]), Spec: s, Fingerprint: Fingerprint(s), Source: source,
		Strategy: strategy, Engine: engine, EngineVersion: engineVersion, StartedAt: time.Now().UTC(),
		Unverified: unverified()}
}
