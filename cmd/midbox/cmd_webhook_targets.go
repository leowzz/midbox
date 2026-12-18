package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"strings"
	"text/tabwriter"
)

func cmdWebhookTargets(args []string, streams ioStreams) error {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		return cmdWebhookTargetList(args, streams)
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "list", "ls":
		return cmdWebhookTargetList(rest, streams)
	case "add", "save", "set":
		return cmdWebhookTargetAdd(rest, streams)
	case "delete", "rm", "del":
		return cmdWebhookTargetDelete(rest, streams)
	case "default", "use":
		return cmdWebhookTargetDefault(rest, streams)
	case "-h", "--help", "help":
		printWebhookHelp(streams.out)
		return nil
	default:
		return usageError("unknown webhook target subcommand %q (expected: list, add, delete, default)", sub)
	}
}

func cmdWebhookTargetList(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("webhook target list", flag.ContinueOnError)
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
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "webhook", "targets", nil)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}

	var resp struct {
		Targets []struct {
			ID            string `json:"id"`
			Name          string `json:"name"`
			BaseURL       string `json:"base_url"`
			PathPrefix    string `json:"path_prefix"`
			StripPrefix   string `json:"strip_prefix"`
			RewritePrefix string `json:"rewrite_prefix"`
			IsDefault     bool   `json:"is_default"`
			AutoForward   bool   `json:"auto_forward"`
			LastStatus    int    `json:"last_status"`
		} `json:"targets"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return runtimeError("decode targets: %v", err)
	}
	if len(resp.Targets) == 0 {
		_, _ = fmt.Fprintln(streams.out, "(no webhook targets configured)")
		return nil
	}
	tw := tabwriter.NewWriter(streams.out, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAME\tDEFAULT\tBASE_URL\tPATH_MAP\tAUTO_FWD\tLAST_STATUS\tID")
	for _, t := range resp.Targets {
		def := "-"
		if t.IsDefault {
			def = "*"
		}
		fwd := "off"
		if t.AutoForward {
			fwd = "on"
		}
		mapping := t.PathPrefix
		if mapping == "" {
			mapping = "(manual)"
		} else if t.RewritePrefix != "" {
			mapping = fmt.Sprintf("%s -> %s", t.PathPrefix, t.RewritePrefix)
		}
		statusStr := "-"
		if t.LastStatus > 0 {
			statusStr = fmt.Sprintf("%d", t.LastStatus)
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			t.Name, def, t.BaseURL, mapping, fwd, statusStr, t.ID)
	}
	return tw.Flush()
}

func cmdWebhookTargetAdd(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("webhook target add", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	idFlag := fs.String("id", "", "Existing target ID to update")
	nameFlag := fs.String("name", "", "Target service name (e.g. billing)")
	urlFlag := fs.String("url", "", "Target base URL (e.g. http://127.0.0.1:8081)")
	pathFlag := fs.String("path", "", "Bind captured path prefix to this target (e.g. /hooks/stripe)")
	stripFlag := fs.String("strip", "", "Prefix to strip before rewriting/forwarding")
	rewriteFlag := fs.String("rewrite", "", "Prefix to prepend after stripping")
	defaultFlag := fs.Bool("default", false, "Set as global default replay target")
	autoFwdFlag := fs.Bool("auto-forward", false, "Enable live transparent forwarding for matched paths")
	var hdrs stringSliceFlag
	fs.Var(&hdrs, "H", "Fixed header to include on replay/forward (Key:Value), repeatable")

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
	if strings.TrimSpace(*urlFlag) == "" {
		return usageError("usage: midbox webhook target add --name <name> --url <http://...> [--path /hooks/...]")
	}

	params := map[string]any{
		"id":             *idFlag,
		"name":           *nameFlag,
		"base_url":       *urlFlag,
		"path_prefix":    *pathFlag,
		"strip_prefix":   *stripFlag,
		"rewrite_prefix": *rewriteFlag,
		"is_default":     *defaultFlag,
		"auto_forward":   *autoFwdFlag,
	}
	if parsedHdrs := parseHeaderPairs(hdrs); len(parsedHdrs) > 0 {
		params["headers"] = parsedHdrs
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "webhook", "save_target", params)
	if err != nil {
		return runtimeError("%v", err)
	}
	return writeRawPrettyJSON(streams.out, raw)
}

func cmdWebhookTargetDelete(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("webhook target delete", flag.ContinueOnError)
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
		return usageError("usage: midbox webhook target delete <id-or-name>")
	}
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "webhook", "delete_target", map[string]any{"id": pos[0]})
	if err != nil {
		return runtimeError("%v", err)
	}
	return writeRawPrettyJSON(streams.out, raw)
}

func cmdWebhookTargetDefault(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("webhook target default", flag.ContinueOnError)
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
		return usageError("usage: midbox webhook target default <id-or-name>")
	}
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "webhook", "set_default_target", map[string]any{"id": pos[0]})
	if err != nil {
		return runtimeError("%v", err)
	}
	return writeRawPrettyJSON(streams.out, raw)
}
