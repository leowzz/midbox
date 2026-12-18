package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"
)

// --- High-Frequency Shortcut: webhook ---

func cmdWebhook(args []string, streams ioStreams) error {
	if len(args) == 0 {
		return cmdWebhookList(nil, streams)
	}
	if args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printWebhookHelp(streams.out)
		return nil
	}
	sub := args[0]
	rest := args[1:]
	if strings.HasPrefix(sub, "-") {
		return cmdWebhookList(args, streams)
	}
	switch sub {
	case "list", "ls":
		return cmdWebhookList(rest, streams)
	case "get", "show":
		return cmdWebhookGet(rest, streams)
	case "wait":
		return cmdWebhookWait(rest, streams)
	case "replay":
		return cmdWebhookReplay(rest, streams)
	case "send":
		return cmdWebhookSend(rest, streams)
	case "rules", "rule":
		return cmdWebhookRules(rest, streams)
	case "targets", "target":
		return cmdWebhookTargets(rest, streams)
	case "clear":
		return cmdWebhookClear(rest, streams)
	default:
		return usageError("unknown webhook subcommand %q (expected: list, get, wait, replay, send, target, rule, clear)", sub)
	}
}

func printWebhookHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox webhook [list|get <id>|wait|replay <id|last>|send|target|rule|clear] [flags]

Ergonomic HTTP/HTTPS Webhook Catcher shortcut for inspecting callbacks, blocking wait assertions,
replaying captured requests to saved targets, and managing response/fault-injection rules.

Subcommands:
  list [--path ...] [--method ...] [--status N] [--q ...] [--limit N]
                                            List captured webhook requests (default)
  get <id>                                  Inspect full headers, query, body, and replay history
  wait [--path ...] [--method ...] [--q ...] [--since <id>] [--wait 10s]
                                            Block until a matching webhook request arrives
  replay <id|last> [--target <name|id>] [--to <url>] [--method ...] [-H K:V] [--body ...]
                                            Replay to auto-mapped/default target, named target, or explicit URL
  send [--method POST] [--path /hooks/test] [-H K:V] [--body ...]
                                            Send a test HTTP request to the local Webhook Catcher
  target [list|add|delete <name|id>|default <name|id>]
                                            Manage persisted destination services & path mappings
  rule [list|add|delete <id>|reset [id]]    List, add, delete, or reset response/fault rules
  clear                                     Delete all captured webhook requests (rules & targets preserved)

Common flags: --instance, -i, --pid, --addr, --ns, --project, --config, --timeout, --json
`)
}

type webhookSummaryView struct {
	ID         string    `json:"id"`
	Method     string    `json:"method"`
	Path       string    `json:"path"`
	RawQuery   string    `json:"raw_query"`
	StatusCode int       `json:"status_code"`
	DurationMs int64     `json:"duration_ms"`
	BodySize   int64     `json:"body_size"`
	RuleName   string    `json:"rule_name"`
	TLS        bool      `json:"tls"`
	ReceivedAt time.Time `json:"received_at"`
}

func cmdWebhookList(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("webhook list", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	qFlag := fs.String("q", "", "Search across path, headers, rule name, and body")
	methodFlag := fs.String("method", "", "Filter by HTTP method")
	pathFlag := fs.String("path", "", "Filter by path prefix or wildcard")
	statusFlag := fs.Int("status", 0, "Filter by response status code")
	limitFlag := fs.Int("limit", 25, "Maximum requests to return")
	offsetFlag := fs.Int("offset", 0, "Pagination offset")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printWebhookHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "webhook", "requests", map[string]any{
		"q":      *qFlag,
		"method": *methodFlag,
		"path":   *pathFlag,
		"status": *statusFlag,
		"limit":  *limitFlag,
		"offset": *offsetFlag,
	})
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}

	var resp struct {
		Requests []webhookSummaryView `json:"requests"`
		Total    int                  `json:"total"`
		Matched  int                  `json:"matched"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return runtimeError("decode webhook list: %v", err)
	}
	if len(resp.Requests) == 0 {
		_, _ = fmt.Fprintln(streams.out, "(no captured webhook requests)")
		return nil
	}
	tw := tabwriter.NewWriter(streams.out, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "ID\tMETHOD\tSTATUS\tPATH\tSIZE\tDURATION\tRECEIVED")
	for _, item := range resp.Requests {
		p := item.Path
		if item.RawQuery != "" {
			p += "?" + item.RawQuery
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%dB\t%dms\t%s\n",
			item.ID, item.Method, item.StatusCode, p, item.BodySize, item.DurationMs, item.ReceivedAt.Local().Format("15:04:05"))
	}
	return tw.Flush()
}

func cmdWebhookGet(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("webhook get", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printWebhookHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 1 {
		return usageError("usage: midbox webhook get <id>")
	}
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "webhook", "get", map[string]any{"id": pos[0]})
	if err != nil {
		return runtimeError("%v", err)
	}
	return writeRawPrettyJSON(streams.out, raw)
}

func cmdWebhookWait(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("webhook wait", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	pathFlag := fs.String("path", "", "Match path prefix or wildcard")
	methodFlag := fs.String("method", "", "Match HTTP method")
	qFlag := fs.String("q", "", "Match substring in path, headers, or body")
	sinceFlag := fs.String("since", "", "Return immediately if a matching request arrived after this ID")
	waitFlag := fs.Duration("wait", 10*time.Second, "Maximum time to wait for a matching webhook")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printWebhookHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}
	if *waitFlag <= 0 {
		return usageError("--wait must be positive")
	}
	if cf.timeout < *waitFlag+5*time.Second {
		cf.timeout = *waitFlag + 5*time.Second
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "webhook", "wait", map[string]any{
		"path":       *pathFlag,
		"method":     *methodFlag,
		"q":          *qFlag,
		"since_id":   *sinceFlag,
		"timeout_ms": int(waitFlag.Milliseconds()),
	})
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}
	return writeRawPrettyJSON(streams.out, raw)
}

func cmdWebhookReplay(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("webhook replay", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	targetFlag := fs.String("target", "", "Saved target name or ID (optional; auto-resolves by path/default if omitted)")
	toFlag := fs.String("to", "", "Explicit target URL override (optional)")
	methodFlag := fs.String("method", "", "Optional HTTP method override")
	bodyFlag := fs.String("body", "", "Optional body override")
	var hdrs stringSliceFlag
	fs.Var(&hdrs, "H", "Optional header override (Key:Value), repeatable")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printWebhookHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 1 {
		return usageError("usage: midbox webhook replay <id|last> [--target <name|id>] [--to <url>]")
	}

	params := map[string]any{
		"id": pos[0],
	}
	if strings.TrimSpace(*toFlag) != "" {
		params["target_url"] = *toFlag
	}
	if strings.TrimSpace(*targetFlag) != "" {
		params["target"] = *targetFlag
	}
	if *methodFlag != "" {
		params["method"] = *methodFlag
	}
	if parsedHdrs := parseHeaderPairs(hdrs); len(parsedHdrs) > 0 {
		params["headers"] = parsedHdrs
	}
	if flagVisited(fs, "body") {
		params["body"] = *bodyFlag
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "webhook", "replay", params)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}

	var resp struct {
		Replay struct {
			TargetName string `json:"target_name"`
			TargetURL  string `json:"target_url"`
			Method     string `json:"method"`
			StatusCode int    `json:"status_code"`
			DurationMs int64  `json:"duration_ms"`
			Error      string `json:"error"`
		} `json:"replay"`
	}
	if err := json.Unmarshal(raw, &resp); err == nil {
		label := resp.Replay.TargetURL
		if resp.Replay.TargetName != "" {
			label = fmt.Sprintf("%s (%s)", resp.Replay.TargetName, resp.Replay.TargetURL)
		}
		if resp.Replay.Error != "" {
			_, _ = fmt.Fprintf(streams.out, "replayed %s %s -> ERROR: %s (%dms)\n", resp.Replay.Method, label, resp.Replay.Error, resp.Replay.DurationMs)
			return nil
		}
		_, _ = fmt.Fprintf(streams.out, "replayed %s %s -> %d (%dms)\n", resp.Replay.Method, label, resp.Replay.StatusCode, resp.Replay.DurationMs)
		return nil
	}
	return writeRawPrettyJSON(streams.out, raw)
}

func cmdWebhookSend(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("webhook send", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	methodFlag := fs.String("method", "POST", "HTTP method")
	pathFlag := fs.String("path", "/hooks/test", "Target path on Webhook Catcher")
	ctFlag := fs.String("content-type", "application/json", "Content-Type header")
	bodyFlag := fs.String("body", `{"event":"test.ping","source":"midbox-cli"}`, "Request body")
	var hdrs stringSliceFlag
	fs.Var(&hdrs, "H", "Additional header (Key:Value), repeatable")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printWebhookHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	params := map[string]any{
		"method":       *methodFlag,
		"path":         *pathFlag,
		"content_type": *ctFlag,
		"body":         *bodyFlag,
	}
	if parsedHdrs := parseHeaderPairs(hdrs); len(parsedHdrs) > 0 {
		params["headers"] = parsedHdrs
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "webhook", "send_test", params)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}
	var resp struct {
		ID         string `json:"id"`
		StatusCode int    `json:"status_code"`
	}
	if err := json.Unmarshal(raw, &resp); err == nil {
		_, _ = fmt.Fprintf(streams.out, "sent %s %s -> %d (id=%s)\n", strings.ToUpper(*methodFlag), *pathFlag, resp.StatusCode, resp.ID)
		return nil
	}
	return writeRawPrettyJSON(streams.out, raw)
}

func cmdWebhookRules(args []string, streams ioStreams) error {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		return cmdWebhookRuleList(args, streams)
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "list", "ls":
		return cmdWebhookRuleList(rest, streams)
	case "add", "save", "set":
		return cmdWebhookRuleAdd(rest, streams)
	case "delete", "rm", "del":
		return cmdWebhookRuleDelete(rest, streams)
	case "reset":
		return cmdWebhookRuleReset(rest, streams)
	case "-h", "--help", "help":
		printWebhookHelp(streams.out)
		return nil
	default:
		return usageError("unknown webhook rule subcommand %q (expected: list, add, delete, reset)", sub)
	}
}

func cmdWebhookRuleList(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("webhook rule list", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printWebhookHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "webhook", "rules", nil)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}

	var resp struct {
		Rules []struct {
			ID          string `json:"id"`
			Name        string `json:"name"`
			Enabled     bool   `json:"enabled"`
			Method      string `json:"method"`
			PathPattern string `json:"path_pattern"`
			StatusCode  int    `json:"status_code"`
			DelayMs     int    `json:"delay_ms"`
			FailFirstN  int    `json:"fail_first_n"`
			Hits        int64  `json:"hits"`
		} `json:"rules"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return runtimeError("decode rules: %v", err)
	}
	if len(resp.Rules) == 0 {
		_, _ = fmt.Fprintln(streams.out, "(no webhook rules configured)")
		return nil
	}
	tw := tabwriter.NewWriter(streams.out, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "ID\tON\tMETHOD\tPATH\tSTATUS\tDELAY\tFAIL_N\tHITS\tNAME")
	for _, r := range resp.Rules {
		on := "yes"
		if !r.Enabled {
			on = "no"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%dms\t%d\t%d\t%s\n",
			r.ID, on, r.Method, r.PathPattern, r.StatusCode, r.DelayMs, r.FailFirstN, r.Hits, r.Name)
	}
	return tw.Flush()
}

func cmdWebhookRuleAdd(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("webhook rule add", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	idFlag := fs.String("id", "", "Existing rule ID to update")
	nameFlag := fs.String("name", "", "Rule display name")
	methodFlag := fs.String("method", "*", "HTTP method or *")
	pathFlag := fs.String("path", "/", "Path pattern (e.g. /hooks/stripe)")
	matchFlag := fs.String("match", "prefix", "Match type: prefix | exact | wildcard")
	statusFlag := fs.Int("status", 200, "Response HTTP status code")
	ctFlag := fs.String("content-type", "application/json", "Response Content-Type")
	bodyFlag := fs.String("body", `{"ok":true}`, "Response body")
	delayFlag := fs.Int("delay", 0, "Artificial response delay in milliseconds")
	failFirstFlag := fs.Int("fail-first", 0, "Return --fail-status for the first N hits")
	failStatusFlag := fs.Int("fail-status", 500, "Status code for fail-first hits")
	echoFlag := fs.String("echo", "", "Echo query param or JSON field (e.g. challenge)")
	forwardFlag := fs.String("forward", "", "Forward matching requests transparently to URL")
	secretFlag := fs.String("secret", "", "Signature verification secret (diagnostic only)")
	schemeFlag := fs.String("sig-scheme", "auto", "Signature scheme: auto | hmac-sha256 | github | stripe | svix")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printWebhookHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "webhook", "save_rule", map[string]any{
		"id":           *idFlag,
		"name":         *nameFlag,
		"enabled":      true,
		"method":       *methodFlag,
		"path_pattern": *pathFlag,
		"match_type":   *matchFlag,
		"status_code":  *statusFlag,
		"content_type": *ctFlag,
		"body":         *bodyFlag,
		"delay_ms":     *delayFlag,
		"fail_first_n": *failFirstFlag,
		"fail_status":  *failStatusFlag,
		"echo_field":   *echoFlag,
		"forward_url":  *forwardFlag,
		"secret":       *secretFlag,
		"sig_scheme":   *schemeFlag,
	})
	if err != nil {
		return runtimeError("%v", err)
	}
	return writeRawPrettyJSON(streams.out, raw)
}

func cmdWebhookRuleDelete(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("webhook rule delete", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printWebhookHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 1 {
		return usageError("usage: midbox webhook rule delete <id>")
	}
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "webhook", "delete_rule", map[string]any{"id": pos[0]})
	if err != nil {
		return runtimeError("%v", err)
	}
	return writeRawPrettyJSON(streams.out, raw)
}

func cmdWebhookRuleReset(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("webhook rule reset", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printWebhookHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 1 {
		return usageError("usage: midbox webhook rule reset [id]")
	}
	id := ""
	if len(pos) == 1 {
		id = pos[0]
	}
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "webhook", "reset_rule", map[string]any{"id": id})
	if err != nil {
		return runtimeError("%v", err)
	}
	return writeRawPrettyJSON(streams.out, raw)
}

func cmdWebhookClear(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("webhook clear", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printWebhookHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "webhook", "clear", nil)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}
	var resp struct {
		Deleted int `json:"deleted"`
	}
	if err := json.Unmarshal(raw, &resp); err == nil {
		_, _ = fmt.Fprintf(streams.out, "cleared %d webhook request(s)\n", resp.Deleted)
		return nil
	}
	return writeRawPrettyJSON(streams.out, raw)
}

func parseHeaderPairs(raw []string) map[string]string {
	out := make(map[string]string)
	for _, entry := range raw {
		parts := strings.SplitN(entry, ":", 2)
		if len(parts) != 2 {
			continue
		}
		k := strings.TrimSpace(parts[0])
		if k != "" {
			out[k] = strings.TrimSpace(parts[1])
		}
	}
	return out
}

func flagVisited(fs *flag.FlagSet, name string) bool {
	visited := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			visited = true
		}
	})
	return visited
}
