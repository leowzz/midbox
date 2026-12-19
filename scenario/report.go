package scenario

import (
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
)

func DecodeReport(r io.Reader) (Report, error) {
	var report Report
	if err := decode(r, &report); err != nil {
		return Report{}, err
	}
	return report, ValidateReport(report)
}

var (
	runID      = regexp.MustCompile(`^[0-9a-f]{32}$`)
	buildLabel = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/+:-]{0,126}$`)
)

// ValidateReport checks internal consistency, not authenticity. Never execute
// code, paths, or event payloads from a report. Callers must also check that
// the original engine and handler are available before replaying.
func ValidateReport(r Report) error {
	if err := Validate(r.Spec); err != nil {
		return err
	}
	if r.Fingerprint != Fingerprint(r.Spec) {
		return errors.New("scenario fingerprint mismatch")
	}
	if !runID.MatchString(r.ID) || r.StartedAt.IsZero() || r.DurationMS < 0 || !buildLabel.MatchString(r.EngineVersion) {
		return errors.New("invalid run metadata")
	}
	switch r.Source {
	case "reference":
		if r.Strategy != "always" && r.Strategy != "dedupe" {
			return errors.New("unknown reference strategy")
		}
	case "application":
		if r.Strategy != "custom" {
			return errors.New("invalid application strategy")
		}
	default:
		return errors.New("unknown handler source")
	}
	if r.Engine != "redis" && r.Engine != "embedded" {
		return errors.New("unknown engine")
	}
	if !slices.Equal(r.Unverified, unverified()) {
		return errors.New("unexpected verification scope")
	}
	if len(r.Checks) != 2 || r.Checks[0].Name != "retry" || r.Checks[1].Name != "control" {
		return errors.New("expected retry and control checks")
	}
	for _, check := range r.Checks {
		if err := validateCheck(check, r.Source, r.Strategy); err != nil {
			return fmt.Errorf("%s: %w", check.Name, err)
		}
	}
	if r.Passed != (r.Checks[0].Passed && r.Checks[1].Passed) {
		return errors.New("inconsistent verdict")
	}
	return nil
}

func unverified() []string {
	return []string{"external_delivery", "crash_recovery", "concurrent_transactions", "durable_storage"}
}

func validateCheck(c Check, source, strategy string) error {
	retry := c.Name == "retry"
	expect := Counts{2, 2, 2}
	ids := [2]string{"E17", "E18"}
	if retry {
		expect = Default().Expect
		ids[1] = "E17"
	}
	if c.Expected != expect {
		return errors.New("unexpected assertion")
	}
	var got Counts
	events := c.Events
	ownership := c.Ownership
	for i, id := range ids {
		if len(events) < 3 || events[0] != (Event{id, "callback", 1}) {
			return errors.New("missing callback")
		}
		record, mail := events[1], events[2]
		if record.ID != id || record.Step != "completed" || record.Count < 0 || record.Count > 1 ||
			mail.ID != id || mail.Step != "email" || mail.Count < 0 || mail.Count > 10 {
			return errors.New("invalid event evidence")
		}
		if source == "reference" {
			written, notified := 1, 1
			if retry && i == 1 {
				written = 0
			}
			if strategy == "dedupe" && written == 0 {
				notified = 0
			}
			if record.Count != written || mail.Count != notified {
				return errors.New("inconsistent reference evidence")
			}
		}
		got.CallbackAttempts++
		got.CompletedJobs += record.Count
		got.CapturedEmails += mail.Count
		// Count only allowlisted IDs. A custom application can create an
		// unrelated key or recipient, which must remain a failed assertion.
		n := 1
		if id == "E18" {
			n = 2
		}
		var records, emails int
		for _, key := range ids[:n] {
			if len(ownership) == 0 {
				return errors.New("missing event ownership")
			}
			obs := ownership[0]
			ownership = ownership[1:]
			if obs.AfterAttempt != i+1 || obs.ID != key || obs.Emails < 0 || obs.Emails > 10 {
				return errors.New("invalid ownership evidence")
			}
			if obs.Completed {
				records++
			}
			emails += obs.Emails
			if source == "reference" {
				want := 1
				if retry && i == 1 && strategy == "always" {
					want = 2
				}
				if !obs.Completed || obs.Emails != want {
					return errors.New("inconsistent reference ownership")
				}
			}
		}
		if records > got.CompletedJobs || emails > got.CapturedEmails {
			return errors.New("ownership exceeds engine totals")
		}
		events = events[3:]
		if retry && i == 0 {
			if len(events) == 0 || events[0] != (Event{id, "response_lost", 1}) {
				return errors.New("expected lost acknowledgement")
			}
			events = events[1:]
		}
	}
	if len(events) != 0 || len(ownership) != 0 || got != c.Actual || c.Passed != c.matches() {
		return errors.New("counts do not match evidence")
	}
	return nil
}
