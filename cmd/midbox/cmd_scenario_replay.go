package main

import (
	"io"

	"github.com/leo/midbox/scenario"
)

// A report is untrusted input. Only use its validated spec and an allowlisted
// reference strategy. A native executable always comes from a CLI argument.
func readScenarioReport(path string) (scenario.Report, error) {
	f, err := openScenarioInput(path)
	if err != nil {
		return scenario.Report{}, err
	}
	defer f.Close()
	r, err := scenario.DecodeReport(f)
	if err != nil {
		return scenario.Report{}, usageError("invalid scenario report: %v", err)
	}
	if r.Source != "reference" || !referenceStrategy(r.Strategy) {
		return scenario.Report{}, usageError("replay requires a supported reference handler")
	}
	if r.Engine == "embedded" && r.EngineVersion != scenario.Version {
		return scenario.Report{}, &cliError{code: exitUnverified, msg: "incompatible embedded engine version"}
	}
	return r, nil
}

func (opts scenarioFlags) replay(path string, w io.Writer) error {
	previous, err := readScenarioReport(path)
	if err != nil {
		return err
	}
	if previous.Engine == "redis" && opts.redisBinary == "" {
		return &cliError{code: exitUnverified, msg: "native replay requires --redis-binary /path/to/redis-server"}
	}
	if previous.Engine == "embedded" && opts.redisBinary != "" {
		return usageError("embedded replay does not accept --redis-binary")
	}
	if opts.strategy == "" {
		opts.strategy = previous.Strategy
	}
	var baseline *scenario.Report
	if opts.compare != "" {
		baseline = &previous
		if opts.compare != path {
			other, err := readScenarioReport(opts.compare)
			if err != nil {
				return err
			}
			if !comparable(previous, other) {
				return usageError("comparison requires the same input, handler source and engine version")
			}
			baseline = &other
		}
	}
	return opts.execute(previous.Spec, &previous, baseline, w)
}

func comparable(a, b scenario.Report) bool {
	return a.Fingerprint == b.Fingerprint && a.Source == b.Source && a.Engine == b.Engine && a.EngineVersion == b.EngineVersion
}

type scenarioComparison struct {
	BaselineID       string            `json:"baselineId"`
	BaselineStrategy string            `json:"baselineStrategy"`
	BaselinePassed   bool              `json:"baselinePassed"`
	Checks           []checkComparison `json:"checks"`
}
type checkComparison struct {
	Name   string          `json:"name"`
	Before scenario.Counts `json:"before"`
	After  scenario.Counts `json:"after"`
}

func compareReports(before, after scenario.Report) map[string]any {
	c := scenarioComparison{BaselineID: before.ID, BaselineStrategy: before.Strategy, BaselinePassed: before.Passed}
	for _, current := range after.Checks {
		for _, prior := range before.Checks {
			if current.Name == prior.Name {
				c.Checks = append(c.Checks, checkComparison{Name: current.Name, Before: prior.Actual, After: current.Actual})
				break
			}
		}
	}
	return map[string]any{"report": after, "comparison": c}
}
