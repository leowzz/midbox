package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"strings"
	"text/tabwriter"

	"github.com/leo/midbox/internal/core"
)

func cmdDiff(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("diff", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	canaryFlag := fs.String("canary", "", "Comma-separated canary strings to scan across all stores and mounted dirs")
	assertZero := fs.Bool("assert-zero", false, "Exit with code 1 if any canary hit is found")
	limitFlag := fs.Int("limit", 50, "Maximum canary hits to return")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage:
  midbox diff <from-snapshot> [to-snapshot|active] [--ns <name>] [--json]
  midbox diff --canary <c1,c2> [--assert-zero] [--limit N] [--ns <name>] [--json]

Compare two world snapshots (or a snapshot against live active state), or scan all
running services and mounted directories for forbidden canary substrings.
`)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}

	if strings.TrimSpace(*canaryFlag) != "" {
		if len(pos) > 0 {
			return usageError("cannot combine --canary with snapshot diff positional arguments")
		}
		return runCanaryScan(cf, splitCSV(*canaryFlag), *limitFlag, *assertZero, streams)
	}

	if len(pos) < 1 || len(pos) > 2 {
		return usageError("usage: midbox diff <from-snapshot> [to-snapshot|active] [--ns <name>] [--json]  (or --canary c1,c2)")
	}
	fromSnap := strings.TrimSpace(pos[0])
	toSnap := "active"
	if len(pos) == 2 && strings.TrimSpace(pos[1]) != "" {
		toSnap = strings.TrimSpace(pos[1])
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	res, err := api.DiffWorldState(context.Background(), cf.resolveNS(), fromSnap, toSnap)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}

	raw, _ := json.Marshal(res)
	var d core.WorldDiffResult
	if err := json.Unmarshal(raw, &d); err != nil {
		return runtimeError("decode diff result: %v", err)
	}
	if !d.Changed {
		_, _ = fmt.Fprintf(streams.out, "no changes between %s and %s (ns=%s)\n", d.From, d.To, d.Project)
		return nil
	}
	_, _ = fmt.Fprintf(streams.out, "diff %s -> %s (ns=%s)\n", d.From, d.To, d.Project)
	for svc, sd := range d.Services {
		_, _ = fmt.Fprintf(streams.out, "\n[%s]\n", svc)
		if len(sd.Tables) > 0 {
			tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
			_, _ = fmt.Fprintln(tw, "  TABLE\tSTATUS\tBEFORE\tAFTER\tDELTA\tHASH_CHANGED")
			for _, td := range sd.Tables {
				_, _ = fmt.Fprintf(tw, "  %s\t%s\t%d\t%d\t%+d\t%v\n",
					td.Table, td.Status, td.BeforeRows, td.AfterRows, td.DeltaRows, td.HashChanged)
			}
			_ = tw.Flush()
		}
		if len(sd.AddedKeys) > 0 || len(sd.RemovedKeys) > 0 || len(sd.ModifiedKeys) > 0 {
			_, _ = fmt.Fprintf(streams.out, "  keys: +%d -%d ~%d (total %d -> %d)\n",
				len(sd.AddedKeys), len(sd.RemovedKeys), len(sd.ModifiedKeys), sd.BeforeKeyCount, sd.AfterKeyCount)
		}
		if sd.Files != nil {
			_, _ = fmt.Fprintf(streams.out, "  files: +%d -%d ~%d\n",
				len(sd.Files.Added), len(sd.Files.Removed), len(sd.Files.Modified))
		}
	}
	for alias, fd := range d.MountedDirs {
		_, _ = fmt.Fprintf(streams.out, "\n[mount:%s]\n  files: +%d -%d ~%d\n",
			alias, len(fd.Added), len(fd.Removed), len(fd.Modified))
	}
	return nil
}

func cmdCanary(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("canary", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	assertZero := fs.Bool("assert-zero", false, "Exit with code 1 if any canary hit is found")
	limitFlag := fs.Int("limit", 50, "Maximum canary hits to return")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox canary <c1> [c2 ...] [--assert-zero] [--limit N] [--ns <name>] [--json]

Scan all running CanaryScanner services (PG, Redis), generic service files, and mounted dirs
for forbidden canary substrings. Useful for verifying selective forgetting and isolation.
`)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) == 0 {
		return usageError("usage: midbox canary <c1> [c2 ...] [--assert-zero] [--limit N] [--ns <name>] [--json]")
	}
	return runCanaryScan(cf, pos, *limitFlag, *assertZero, streams)
}

func runCanaryScan(cf commonClientFlags, canaries []string, limit int, assertZero bool, streams ioStreams) error {
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	res, err := api.ScanWorldCanaries(context.Background(), cf.resolveNS(), canaries, limit)
	if err != nil {
		return runtimeError("%v", err)
	}

	raw, _ := json.Marshal(res)
	var scan core.CanaryScanResult
	_ = json.Unmarshal(raw, &scan)

	if cf.jsonOut {
		if err := writePrettyJSON(streams.out, res); err != nil {
			return err
		}
	} else if scan.Clean {
		_, _ = fmt.Fprintf(streams.out, "clean: 0 hits across %d canary token(s) (ns=%s)\n", len(scan.CheckedCanaries), scan.Project)
	} else {
		_, _ = fmt.Fprintf(streams.out, "FOUND %d hit(s) (ns=%s):\n", scan.TotalHits, scan.Project)
		tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "CANARY\tLOCATION\tSNIPPET")
		for _, h := range scan.Hits {
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\n", h.Canary, h.Location, strings.ReplaceAll(h.Snippet, "\t", " "))
		}
		_ = tw.Flush()
	}

	if assertZero && !scan.Clean {
		if cf.jsonOut {
			return &cliError{code: exitErr}
		}
		return runtimeError("canary assertion failed: %d hit(s) found", scan.TotalHits)
	}
	return nil
}
