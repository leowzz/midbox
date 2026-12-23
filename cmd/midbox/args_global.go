package main

import "strings"

var hoistableClientCommands = map[string]struct{}{
	"down":     {},
	"status":   {},
	"ps":       {},
	"health":   {},
	"env":      {},
	"start":    {},
	"stop":     {},
	"restart":  {},
	"config":   {},
	"ns":       {},
	"project":  {},
	"inspect":  {},
	"seed":     {},
	"redis":    {},
	"pg":       {},
	"mysql":    {},
	"snapshot": {},
	"apply":    {},
	"diff":     {},
	"canary":   {},
	"bundle":   {},
	"mcp":      {},
	"mail":     {},
	"webhook":  {},
	"otlp":     {},
	"tls":      {},
}

var globalValueFlags = map[string]struct{}{
	"addr":     {},
	"i":        {},
	"instance": {},
	"pid":      {},
	"ns":       {},
	"project":  {},
	"config":   {},
	"timeout":  {},
}

var globalBoolFlags = map[string]struct{}{
	"json": {},
}

// hoistLeadingGlobalFlags detects client invocations written with global flags
// before the subcommand (e.g. `midbox --addr 127.0.0.1:20489 pg "SELECT 1"` or
// `midbox --ns eval status`) and reorders them so runCLI dispatches the subcommand
// instead of falling back to `midbox serve`.
// If any serve-specific flag or non-client subcommand is encountered, matched is false
// and existing `midbox serve` backwards-compatibility is preserved verbatim.
func hoistLeadingGlobalFlags(args []string) (cmd string, subArgs []string, matched bool) {
	if len(args) < 2 || !strings.HasPrefix(args[0], "-") {
		return "", nil, false
	}

	var hoisted []string
	i := 0
	for i < len(args) {
		tok := args[i]
		if tok == "--" || tok == "-" || !strings.HasPrefix(tok, "-") {
			break
		}
		trimmed := strings.TrimLeft(tok, "-")
		name := trimmed
		hasEq := false
		if eqIdx := strings.IndexByte(trimmed, '='); eqIdx >= 0 {
			name = trimmed[:eqIdx]
			hasEq = true
		}

		if _, isBool := globalBoolFlags[name]; isBool {
			hoisted = append(hoisted, tok)
			i++
			continue
		}
		if _, isVal := globalValueFlags[name]; isVal {
			hoisted = append(hoisted, tok)
			i++
			if !hasEq {
				if i >= len(args) {
					return "", nil, false
				}
				hoisted = append(hoisted, args[i])
				i++
			}
			continue
		}
		// Unknown or serve-specific flag (e.g. --enable, --data, --no-autostart): leave for cmdServe.
		return "", nil, false
	}

	if len(hoisted) == 0 || i >= len(args) {
		return "", nil, false
	}
	candidate := args[i]
	if _, ok := hoistableClientCommands[candidate]; !ok {
		return "", nil, false
	}
	rest := args[i+1:]
	return candidate, injectHoistedFlags(candidate, hoisted, rest), true
}

func injectHoistedFlags(cmd string, hoisted, rest []string) []string {
	switch cmd {
	case "config", "ns", "project", "snapshot", "bundle", "tls":
		if len(rest) == 0 || rest[0] == "-h" || rest[0] == "--help" || rest[0] == "help" || strings.HasPrefix(rest[0], "-") {
			out := make([]string, 0, len(hoisted)+len(rest))
			out = append(out, rest...)
			out = append(out, hoisted...)
			return out
		}
		out := make([]string, 0, len(hoisted)+len(rest))
		out = append(out, rest[0])
		out = append(out, hoisted...)
		out = append(out, rest[1:]...)
		return out
	case "mail", "webhook", "otlp":
		if len(rest) > 0 && (rest[0] == "-h" || rest[0] == "--help" || rest[0] == "help") {
			return rest
		}
		if len(rest) > 0 && !strings.HasPrefix(rest[0], "-") {
			out := make([]string, 0, len(hoisted)+len(rest))
			out = append(out, rest[0])
			out = append(out, hoisted...)
			out = append(out, rest[1:]...)
			return out
		}
	}
	out := make([]string, 0, len(hoisted)+len(rest))
	out = append(out, hoisted...)
	out = append(out, rest...)
	return out
}
