package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/leo/midbox/scenario"
)

func runScenarioJSON(t *testing.T, want int, args ...string) []byte {
	t.Helper()
	var out, stderr bytes.Buffer
	got := runCLI(append(args, "--json"), ioStreams{in: strings.NewReader(""), out: &out, err: &stderr})
	if got != want {
		t.Fatalf("%v: exit=%d, want=%d, stderr=%s stdout=%s", args, got, want, stderr.String(), out.String())
	}
	if want == exitOK && stderr.Len() != 0 {
		t.Fatalf("%v: unexpected error: %s", args, stderr.String())
	}
	if want != exitOK {
		var failure struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(stderr.Bytes(), &failure) != nil || failure.Error == "" {
			t.Fatalf("%v: invalid JSON error: %s", args, stderr.String())
		}
	}
	if out.Len() > 0 && !json.Valid(out.Bytes()) {
		t.Fatalf("%v: invalid JSON output: %s", args, out.String())
	}
	return out.Bytes()
}

func TestScenarioPlanAndDescribe(t *testing.T) {
	dir := t.TempDir()
	specPath := filepath.Join(dir, "example.json")
	t.Setenv("MIDBOX_CONFIG", filepath.Join(dir, "missing.json"))
	t.Setenv("MIDBOX_ADDR", "127.0.0.1:1")
	var discovery struct {
		Spec       scenario.Spec  `json:"spec"`
		MCPDefault []scenarioTool `json:"mcpDefault"`
		MCPWithRun []scenarioTool `json:"mcpWithRun"`
	}
	if err := json.Unmarshal(runScenarioJSON(t, 0, "describe", "scenario"), &discovery); err != nil {
		t.Fatal(err)
	}
	if discovery.Spec.Name != scenario.Name || len(discovery.MCPDefault) != 1 || len(discovery.MCPWithRun) != 3 {
		t.Fatalf("incomplete discovery: %#v", discovery)
	}
	var plan scenario.Plan
	if err := json.Unmarshal(runScenarioJSON(t, 0, "plan", "--target", "home", scenario.Name, "--out", specPath), &plan); err != nil {
		t.Fatal(err)
	}
	if plan.Target != "home" || !plan.Supported || len(plan.Gates) != 4 || plan.Fingerprint != scenario.Fingerprint(discovery.Spec) {
		t.Fatalf("unexpected home plan: %+v", plan)
	}
	for _, gate := range plan.Gates {
		if gate.Status != "unverified" && gate.Status != "blocked" {
			t.Fatalf("home gate claimed readiness: %+v", gate)
		}
	}
	spec, err := os.ReadFile(specPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := scenario.Decode(bytes.NewReader(spec)); err != nil {
		t.Fatal(err)
	}
	runScenarioJSON(t, 1, "plan", "--out", specPath)
	if got, err := os.ReadFile(specPath); err != nil || !bytes.Equal(got, spec) {
		t.Fatalf("--out changed an existing file: %v", err)
	}
	if err := json.Unmarshal(runScenarioJSON(t, 0, "plan", specPath), &plan); err != nil || plan.Target != "local" || len(plan.Gates) != 0 {
		t.Fatalf("unexpected local plan: %+v, %v", plan, err)
	}
}

func TestScenarioReplayComparison(t *testing.T) {
	dir := t.TempDir()
	specPath := filepath.Join(dir, "spec.json")
	beforePath := filepath.Join(dir, "before.json")
	afterPath := filepath.Join(dir, "after.json")
	runScenarioJSON(t, 0, "plan", "--out", specPath)
	before, err := scenario.DecodeReport(bytes.NewReader(runScenarioJSON(t, 3, "run", specPath, "--strategy", "always", "--out", beforePath)))
	if err != nil {
		t.Fatal(err)
	}
	if before.Passed || before.Engine != "embedded" || before.EngineVersion != scenario.Version || before.Checks[0].Actual.CapturedEmails != 2 || !before.Checks[1].Passed {
		t.Fatalf("expected duplicate with passing control: %+v", before)
	}
	repeated, err := scenario.DecodeReport(bytes.NewReader(runScenarioJSON(t, 3, "replay", beforePath)))
	if err != nil || repeated.Strategy != "always" || repeated.Passed || repeated.ID == before.ID {
		t.Fatalf("replay must reproduce the failure in a fresh run: %+v %v", repeated, err)
	}
	var result struct {
		Report     scenario.Report    `json:"report"`
		Comparison scenarioComparison `json:"comparison"`
	}
	if err := json.Unmarshal(runScenarioJSON(t, 0, "replay", beforePath, "--compare", beforePath, "--strategy=dedupe", "--out", afterPath), &result); err != nil {
		t.Fatal(err)
	}
	if !result.Report.Passed || result.Report.ID == before.ID || result.Report.Strategy != "dedupe" || result.Report.Fingerprint != before.Fingerprint {
		t.Fatalf("unexpected replay: %+v", result.Report)
	}
	c := result.Comparison
	if c.BaselineID != before.ID || c.BaselinePassed || c.BaselineStrategy != "always" || len(c.Checks) != 2 || c.Checks[0].Name != "retry" || c.Checks[0].Before.CapturedEmails != 2 || c.Checks[0].After.CapturedEmails != 1 || c.Checks[1].Before != c.Checks[1].After {
		t.Fatalf("unexpected comparison: %+v", c)
	}
	saved, err := readScenarioReport(afterPath)
	if err != nil || saved.ID != result.Report.ID {
		t.Fatalf("exported file must be the raw report: %+v %v", saved, err)
	}
	var out, stderr bytes.Buffer
	if code := runCLI([]string{"replay", afterPath, "--compare", beforePath}, ioStreams{out: &out, err: &stderr}); code != 0 || !strings.Contains(out.String(), "emails=1/1") || !strings.Contains(out.String(), "previous callbacks=2 completed=1 emails=2") {
		t.Fatalf("human comparison: exit=%d stdout=%s stderr=%s", code, out.String(), stderr.String())
	}
}

func TestScenarioRejectsIncompatibleReport(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "source.json")
	out := filepath.Join(dir, "never-written.json")
	raw := runScenarioJSON(t, 0, "run", "--out", src)
	for _, tc := range []struct {
		name   string
		change func(*scenario.Report)
		want   int
	}{
		{"fingerprint", func(r *scenario.Report) { r.Fingerprint = "bogus" }, 2},
		{"evidence", func(r *scenario.Report) { r.Checks[0].Actual.CapturedEmails = 2 }, 2},
		{"application", func(r *scenario.Report) { r.Source = "application"; r.Strategy = "custom" }, 2},
		{"version", func(r *scenario.Report) { r.EngineVersion = "incompatible/v99" }, 4},
		{"native", func(r *scenario.Report) { r.Engine = "redis"; r.EngineVersion = "7.0.15" }, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r scenario.Report
			if err := json.Unmarshal(raw, &r); err != nil {
				t.Fatal(err)
			}
			tc.change(&r)
			path := filepath.Join(dir, tc.name+".json")
			if err := saveScenarioJSON(path, r); err != nil {
				t.Fatal(err)
			}
			if got := runScenarioJSON(t, tc.want, "replay", path, "--out", out); len(got) != 0 {
				t.Fatalf("incompatible report returned output %s", got)
			}
		})
	}
	var r scenario.Report
	if err := json.Unmarshal(raw, &r); err != nil {
		t.Fatal(err)
	}
	r.Spec.Name = "another-input"
	r.Fingerprint = scenario.Fingerprint(r.Spec)
	path := filepath.Join(dir, "other.json")
	if err := saveScenarioJSON(path, r); err != nil {
		t.Fatal(err)
	}
	runScenarioJSON(t, 2, "replay", src, "--compare", path, "--out", out)
	runScenarioJSON(t, 2, "replay", src, "--redis-binary", path, "--out", out)
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatalf("output created for an invalid request: %v", err)
	}
}

func TestScenarioInputAndExitCodes(t *testing.T) {
	dir := t.TempDir()
	unsupported := scenario.Default()
	unsupported.Requires["mail"] = []string{"smtp.external_delivery"}
	path := filepath.Join(dir, "unsupported.json")
	if err := saveScenarioJSON(path, unsupported); err != nil {
		t.Fatal(err)
	}
	var plan scenario.Plan
	if err := json.Unmarshal(runScenarioJSON(t, 4, "plan", path), &plan); err != nil || plan.Supported || len(plan.Gaps) == 0 {
		t.Fatalf("missing unsupported capability evidence: %+v %v", plan, err)
	}
	runScenarioJSON(t, 4, "run", path)
	runScenarioJSON(t, 4, "verify")
	runScenarioJSON(t, 4, "verify", "--redis-binary", filepath.Join(dir, "missing-redis"))
	runScenarioJSON(t, 1, "run", filepath.Join(dir, "absent"))
	for _, args := range [][]string{
		{"42", "run"}, {"plan", "--target", "production"}, {"run", "--strategy", "custom"},
		{"replay"}, {"run", "--redis-binary", "x"}, {"run", "--out="}, {"run", dir},
		{"run", "a", "b"}, {"verify", "--redis-binary", "relative/path"},
	} {
		runScenarioJSON(t, 2, args...)
	}
	for _, command := range []string{"plan", "run", "verify", "replay", "mcp"} {
		var out, stderr bytes.Buffer
		if code := runCLI([]string{"help", command}, ioStreams{out: &out, err: &stderr}); code != 0 || !strings.Contains(out.String(), "Usage: midbox "+command) {
			t.Fatalf("help %s: %d %q %q", command, code, out.String(), stderr.String())
		}
	}
}
