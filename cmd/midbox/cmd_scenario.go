package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/leo/midbox/scenario"
)

const (
	exitAssertion  = 3
	exitUnverified = 4
)

var scenarioCommands = []cliCommandDesc{
	{Name: "plan", Usage: "midbox plan [scenario] [--target local|home] [--out spec.json] [--json]", Summary: "Inspect capabilities and readiness without starting services"},
	{Name: "run", Usage: "midbox run [scenario] [--strategy always|dedupe] [--out report.json] [--json]", Summary: "Run the synthetic notification reference test in fresh embedded services"},
	{Name: "replay", Usage: "midbox replay <report.json> [--strategy always|dedupe] [--compare baseline.json] [--redis-binary /path/to/redis-server] [--out report.json] [--json]", Summary: "Re-run a compatible reference report and optionally compare evidence"},
	{Name: "verify", Usage: "midbox verify [scenario] --redis-binary /path/to/redis-server [--strategy always|dedupe] [--out report.json] [--json]", Summary: "Test the same assertions with an isolated trusted local Redis binary on Unix"},
	{Name: "mcp", Usage: "midbox mcp [--allow-run] [--home-observer FILE]", Summary: "Serve the scenario planner over stdio. Embedded tests and read-only home telemetry require separate opt-ins"},
}

func describeScenario(w io.Writer, asJSON bool) error {
	if asJSON {
		return writePrettyJSON(w, map[string]any{
			"commands": scenarioCommands, "spec": scenario.Default(),
			"strategies": []string{"always", "dedupe"}, "defaultStrategy": "dedupe",
			"mcpDefault": scenarioTools(false), "mcpWithRun": scenarioTools(true),
			"exitCodes": map[string]string{"0": "success", "1": "execution or I/O error", "2": "invalid input", "3": "assertion failure", "4": "unverified"},
		})
	}
	for _, c := range scenarioCommands {
		fmt.Fprintf(w, "%s\n  %s\n", c.Usage, c.Summary)
	}
	return printScenarioHelp(w)
}

func printScenarioHelp(w io.Writer) error {
	_, err := fmt.Fprintf(w, `
Scenario defaults to %s. Pass a JSON file to use an exported specification.
The reference handler always sends mail with "always" and suppresses duplicate
notifications with "dedupe" (default). Replay preserves the recorded strategy
unless explicitly changed. Replay of a native run requires the same Redis version.
Only pass an absolute path to a trusted local redis-server binary.
Plan support refers to the local test. Review each home readiness gate before deployment.

--out creates a new file and never replaces one. Plan exports a specification.
Run, replay and verify export a report even when an assertion fails.
--json prints the plan or report. With --compare it prints {report,comparison}.
Exit codes: 0 success, 1 execution or I/O error, 2 invalid input,
3 assertion failure, 4 unsupported capabilities or unverified engine.
`, scenario.Name)
	return err
}

type scenarioFlags struct {
	json                                        bool
	strategy, target, out, compare, redisBinary string
}

func cmdScenario(command string, args []string, streams ioStreams) error {
	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	var opts scenarioFlags
	fs.BoolVar(&opts.json, "json", false, "Emit machine-readable output")
	fs.StringVar(&opts.out, "out", "", "Create a new JSON file")
	if command == "plan" {
		fs.StringVar(&opts.target, "target", "local", "local or home")
	} else {
		fs.StringVar(&opts.strategy, "strategy", "", "always or dedupe")
	}
	if command == "replay" {
		fs.StringVar(&opts.compare, "compare", "", "Baseline report for comparison")
	}
	if command == "verify" || command == "replay" {
		fs.StringVar(&opts.redisBinary, "redis-binary", "", "Absolute path to a trusted local redis-server")
	}
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		for _, c := range scenarioCommands {
			if c.Name == command {
				fmt.Fprintf(streams.out, "Usage: %s\n\n%s\n", c.Usage, c.Summary)
			}
		}
		return printScenarioHelp(streams.out)
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 1 || (command == "replay" && len(pos) != 1) {
		return usageError("run 'midbox %s --help' for usage", command)
	}
	var invalid string
	fs.Visit(func(f *flag.Flag) {
		if f.Value.String() == "" {
			invalid = f.Name
		}
	})
	if invalid != "" {
		return usageError("--%s requires a non-empty value", invalid)
	}
	if opts.out != "" {
		if _, err := os.Lstat(opts.out); !errors.Is(err, os.ErrNotExist) {
			return runtimeError("--out requires a new file")
		}
	}
	var input string
	if len(pos) > 0 {
		input = pos[0]
		if input == "" {
			return usageError("empty input path")
		}
	}
	if command == "replay" {
		return opts.replay(input, streams.out)
	}
	spec := scenario.Default()
	if input != "" && input != scenario.Name {
		file, err := openScenarioInput(input)
		if err != nil {
			return err
		}
		defer file.Close()
		spec, err = scenario.Decode(file)
		if err != nil {
			return usageError("invalid scenario: %v", err)
		}
	}
	if command == "plan" {
		plan, err := scenario.PlanFor(spec, opts.target)
		if err != nil {
			return usageError("invalid plan: %v", err)
		}
		if err = saveScenarioJSON(opts.out, plan.Spec); err != nil {
			return err
		}
		if opts.json {
			if err = writePrettyJSON(streams.out, plan); err != nil {
				return err
			}
		} else {
			fmt.Fprintf(streams.out, "%s target=%s local-test-supported=%t fingerprint=%s\n", plan.Spec.Name, plan.Target, plan.Supported, plan.Fingerprint)
			if plan.Target == "home" {
				fmt.Fprintln(streams.out, "Home deployment has not been verified.")
			}
			for _, gap := range plan.Gaps {
				fmt.Fprintln(streams.out, "Gap:", gap)
			}
			for _, gate := range plan.Gates {
				fmt.Fprintf(streams.out, "%s [%s] %s\n", gate.Service, gate.Status, strings.Join(gate.Required, ", "))
			}
		}
		if !plan.Supported {
			return &cliError{code: exitUnverified, msg: "scenario capabilities unavailable"}
		}
		return nil
	}
	if command == "verify" && opts.redisBinary == "" {
		return &cliError{code: exitUnverified, msg: "verification requires --redis-binary /path/to/redis-server"}
	}
	return opts.execute(spec, nil, nil, streams.out)
}

func (opts scenarioFlags) execute(spec scenario.Spec, previous, baseline *scenario.Report, w io.Writer) error {
	plan, err := scenario.PlanFor(spec, "local")
	if err != nil {
		return usageError("invalid scenario: %v", err)
	}
	if !plan.Supported {
		return &cliError{code: exitUnverified, msg: "scenario capabilities unavailable: " + strings.Join(plan.Gaps, ", ")}
	}
	if opts.redisBinary != "" && !filepath.IsAbs(opts.redisBinary) {
		return usageError("--redis-binary requires an absolute path")
	}
	if opts.strategy == "" {
		opts.strategy = "dedupe"
	}
	if !referenceStrategy(opts.strategy) {
		return usageError("--strategy must be always or dedupe")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	report, err := scenario.Run(ctx, spec, scenario.Options{Strategy: opts.strategy, RedisBinary: opts.redisBinary})
	if errors.Is(err, scenario.ErrUnverified) {
		return &cliError{code: exitUnverified, msg: fmt.Sprintf("native verification unavailable: %v", err)}
	}
	if err != nil {
		return runtimeError("scenario execution failed: %v", err)
	}
	if previous != nil && !comparable(*previous, report) {
		return &cliError{code: exitUnverified, msg: "replay engine version or input changed; run a new verification"}
	}
	if err = saveScenarioJSON(opts.out, report); err != nil {
		return err
	}
	if opts.json {
		var result any = report
		if baseline != nil {
			result = compareReports(*baseline, report)
		}
		if err = writePrettyJSON(w, result); err != nil {
			return err
		}
	} else {
		printRun(w, report, baseline)
	}
	if !report.Passed {
		return &cliError{code: exitAssertion, msg: "scenario assertions failed"}
	}
	return nil
}

func referenceStrategy(strategy string) bool {
	return strategy == "always" || strategy == "dedupe"
}

func openScenarioInput(path string) (*os.File, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, runtimeError("cannot read scenario input: %v", err)
	}
	if !info.Mode().IsRegular() {
		return nil, usageError("scenario input must be a regular file")
	}
	return os.Open(path)
}

func saveScenarioJSON(path string, value any) error {
	if path == "" {
		return nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return runtimeError("cannot create --out file: %v", err)
	}
	err = writePrettyJSON(f, value)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return runtimeError("cannot write --out file: %v", err)
	}
	return nil
}

func printRun(w io.Writer, r scenario.Report, baseline *scenario.Report) {
	fmt.Fprintf(w, "%s %s source=%s strategy=%s engine=%s (%s) passed=%t\n", r.Spec.Name, r.ID, r.Source, r.Strategy, r.Engine, r.EngineVersion, r.Passed)
	fmt.Fprintf(w, "Fingerprint: %s\n", r.Fingerprint)
	if baseline != nil {
		fmt.Fprintf(w, "Baseline: %s strategy=%s passed=%t\n", baseline.ID, baseline.Strategy, baseline.Passed)
	}
	for _, check := range r.Checks {
		fmt.Fprintf(w, "%s callbacks=%d/%d completed=%d/%d emails=%d/%d passed=%t", check.Name,
			check.Actual.CallbackAttempts, check.Expected.CallbackAttempts,
			check.Actual.CompletedJobs, check.Expected.CompletedJobs,
			check.Actual.CapturedEmails, check.Expected.CapturedEmails, check.Passed)
		if baseline != nil {
			for _, old := range baseline.Checks {
				if old.Name == check.Name {
					fmt.Fprintf(w, " (previous callbacks=%d completed=%d emails=%d)", old.Actual.CallbackAttempts, old.Actual.CompletedJobs, old.Actual.CapturedEmails)
				}
			}
		}
		fmt.Fprintln(w)
	}
	for _, gap := range r.Unverified {
		fmt.Fprintln(w, "Unverified:", gap)
	}
}
