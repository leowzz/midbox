package scenario

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestStrictDocumentAndPlan(t *testing.T) {
	s := Default()
	b, _ := json.Marshal(s)
	parsed, err := Decode(bytes.NewReader(b))
	if err != nil || Fingerprint(parsed) != Fingerprint(s) {
		t.Fatal(err)
	}
	for _, bad := range []string{
		string(b) + "{}", strings.Repeat(" ", MaxBytes) + string(b),
		strings.Replace(string(b), `"version":1`, `"version":2,"version":1`, 1),
		strings.Replace(string(b), `"version":1`, `"Version":1`, 1),
		strings.Replace(string(b), `"ttl":`, `"ttl":"3h","ttl":`, 1),
		strings.Replace(string(b), `"version":1`, `"version":1,"command":"echo"`, 1),
		strings.Replace(string(b), "deny", "allow", 1),
		strings.Replace(string(b), "20m", "21m", 1),
		strings.Replace(string(b), "export_notification_retry", "another_entry", 1),
	} {
		if _, err := Decode(strings.NewReader(bad)); err == nil {
			t.Fatal("accepted invalid input")
		}
	}
	p, err := PlanFor(s, "home")
	if err != nil || !p.Supported || len(p.Gates) != 4 {
		t.Fatal(p, err)
	}
	for _, g := range p.Gates {
		if g.Status != "blocked" && g.Status != "unverified" {
			t.Fatal("unexpected approval", g)
		}
	}
	s.Requires["dedupe"] = []string{"db.transaction"}
	p, err = PlanFor(s, "local")
	if err != nil || p.Supported || len(p.Gaps) != 2 || Validate(s) == nil || p.Fingerprint == Fingerprint(Default()) {
		t.Fatal(p, err)
	}
}

func TestReferenceEvidenceValidation(t *testing.T) {
	for _, strategy := range []string{"always", "dedupe"} {
		report, err := Run(context.Background(), Default(), Options{Strategy: strategy})
		if err != nil {
			t.Fatal(err)
		}
		data, _ := json.Marshal(report)
		if _, err = DecodeReport(bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		for _, change := range []func(*Report){
			func(r *Report) { r.Spec.Name = "other" },
			func(r *Report) { r.Checks[0].Passed = !r.Checks[0].Passed },
			func(r *Report) { r.Checks[0].Events = nil },
			func(r *Report) { r.Checks[1].Events[3].ID = "E17" },
			func(r *Report) { r.Unverified = nil },
			func(r *Report) { r.Engine = "unknown" },
			func(r *Report) { r.Source = "application" },
			func(r *Report) { r.Passed = !r.Passed },
			func(r *Report) { r.Checks[0].Actual.CapturedEmails = 77 },
		} {
			var copy Report
			if err := json.Unmarshal(data, &copy); err != nil {
				t.Fatal(err)
			}
			change(&copy)
			if ValidateReport(copy) == nil {
				t.Error("accepted inconsistent report")
			}
		}
	}
}
