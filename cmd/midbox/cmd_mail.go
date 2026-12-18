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

// --- High-Frequency Shortcut: mail ---

func cmdMail(args []string, streams ioStreams) error {
	if len(args) == 0 {
		return cmdMailList(nil, streams)
	}
	if args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printMailHelp(streams.out)
		return nil
	}
	sub := args[0]
	rest := args[1:]
	if strings.HasPrefix(sub, "-") {
		// Allow `midbox mail --json` or `midbox mail --q otp` as shorthand for `mail list`.
		return cmdMailList(args, streams)
	}
	switch sub {
	case "list", "ls":
		return cmdMailList(rest, streams)
	case "get", "show":
		return cmdMailGet(rest, streams)
	case "otp":
		return cmdMailOTP(rest, streams)
	case "send":
		return cmdMailSend(rest, streams)
	case "clear":
		return cmdMailClear(rest, streams)
	default:
		return usageError("unknown mail subcommand %q (expected: list, get, otp, send, clear)", sub)
	}
}

func printMailHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox mail [list|get <id>|otp|send|clear] [flags]

Ergonomic SMTP Mail Catcher shortcut for inspecting inbox emails and extracting OTP codes.

Subcommands:
  list [--q ...] [--limit N] [--offset N]   List caught emails (default)
  get <id>                                  Read full email headers, text/HTML body, and OTP codes
  otp [--q ...] [--to ...] [--limit N]      Extract and print the latest OTP code across recent emails
  send [--from ...] [--to ...] [--subject ...] [--text ...] [--html ...]
                                            Send a test email directly into the SMTP catcher inbox
  clear                                     Delete all caught emails

Common flags: --instance, -i, --pid, --addr, --ns, --project, --config, --timeout, --json
`)
}

type mailMessageSummary struct {
	ID         string    `json:"id"`
	From       string    `json:"from"`
	To         []string  `json:"to"`
	EnvelopeTo []string  `json:"envelope_to"`
	Subject    string    `json:"subject"`
	OTPCode    string    `json:"otp_code"`
	OTPCodes   []string  `json:"otp_codes"`
	ReceivedAt time.Time `json:"received_at"`
}

func cmdMailList(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("mail list", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	qFlag := fs.String("q", "", "Search query across subject, sender, recipient, body, or OTP")
	limitFlag := fs.Int("limit", 25, "Maximum emails to return")
	offsetFlag := fs.Int("offset", 0, "Pagination offset")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printMailHelp(streams.out)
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
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "smtp", "messages", map[string]any{
		"q":      *qFlag,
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
		Messages []mailMessageSummary `json:"messages"`
		Total    int                  `json:"total"`
		Matched  int                  `json:"matched"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return runtimeError("decode mail list: %v", err)
	}
	if len(resp.Messages) == 0 {
		_, _ = fmt.Fprintln(streams.out, "(no messages)")
		return nil
	}
	tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "ID\tFROM\tTO\tOTP\tSUBJECT")
	for _, m := range resp.Messages {
		otp := m.OTPCode
		if otp == "" {
			otp = "-"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", m.ID, m.From, strings.Join(m.To, ","), otp, m.Subject)
	}
	return tw.Flush()
}

func cmdMailGet(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("mail get", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printMailHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 1 {
		return usageError("usage: midbox mail get <id> [flags]")
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "smtp", "get", map[string]any{"id": pos[0]})
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}

	var detail struct {
		ID         string    `json:"id"`
		From       string    `json:"from"`
		To         []string  `json:"to"`
		Subject    string    `json:"subject"`
		ReceivedAt time.Time `json:"received_at"`
		OTPCode    string    `json:"otp_code"`
		TextBody   string    `json:"text_body"`
		HTMLBody   string    `json:"html_body"`
	}
	if err := json.Unmarshal(raw, &detail); err != nil {
		return runtimeError("decode mail detail: %v", err)
	}
	_, _ = fmt.Fprintf(streams.out, "ID:      %s\n", detail.ID)
	_, _ = fmt.Fprintf(streams.out, "From:    %s\n", detail.From)
	_, _ = fmt.Fprintf(streams.out, "To:      %s\n", strings.Join(detail.To, ", "))
	_, _ = fmt.Fprintf(streams.out, "Subject: %s\n", detail.Subject)
	_, _ = fmt.Fprintf(streams.out, "Time:    %s\n", detail.ReceivedAt.Format(time.RFC3339))
	if detail.OTPCode != "" {
		_, _ = fmt.Fprintf(streams.out, "OTP:     %s\n", detail.OTPCode)
	}
	_, _ = fmt.Fprintln(streams.out)
	if strings.TrimSpace(detail.TextBody) != "" {
		_, _ = fmt.Fprintln(streams.out, detail.TextBody)
	} else if strings.TrimSpace(detail.HTMLBody) != "" {
		_, _ = fmt.Fprintln(streams.out, detail.HTMLBody)
	}
	return nil
}

func cmdMailOTP(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("mail otp", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	qFlag := fs.String("q", "", "Filter emails by search query")
	toFlag := fs.String("to", "", "Filter emails by recipient address substring")
	limitFlag := fs.Int("limit", 25, "How many recent emails to scan")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printMailHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	query := strings.TrimSpace(*qFlag)
	toFilter := strings.ToLower(strings.TrimSpace(*toFlag))
	if query == "" && toFilter != "" {
		query = toFilter
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "smtp", "messages", map[string]any{
		"q":     query,
		"limit": *limitFlag,
	})
	if err != nil {
		return runtimeError("%v", err)
	}

	var resp struct {
		Messages []mailMessageSummary `json:"messages"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return runtimeError("decode mail list: %v", err)
	}

	for _, m := range resp.Messages {
		if toFilter != "" && !matchesRecipient(m, toFilter) {
			continue
		}
		code := m.OTPCode
		if code == "" && len(m.OTPCodes) > 0 {
			code = m.OTPCodes[0]
		}
		if code == "" {
			continue
		}
		if cf.jsonOut {
			return writePrettyJSON(streams.out, map[string]any{
				"otp":         code,
				"otp_codes":   m.OTPCodes,
				"message_id":  m.ID,
				"from":        m.From,
				"to":          m.To,
				"subject":     m.Subject,
				"received_at": m.ReceivedAt,
			})
		}
		_, _ = fmt.Fprintln(streams.out, code)
		return nil
	}
	return runtimeError("no OTP code found in recent emails")
}

func matchesRecipient(m mailMessageSummary, needle string) bool {
	for _, addr := range m.To {
		if strings.Contains(strings.ToLower(addr), needle) {
			return true
		}
	}
	for _, addr := range m.EnvelopeTo {
		if strings.Contains(strings.ToLower(addr), needle) {
			return true
		}
	}
	return false
}

func cmdMailSend(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("mail send", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	fromFlag := fs.String("from", "noreply@midbox.local", "Sender email address")
	toFlag := fs.String("to", "dev@midbox.local", "Recipient email address(es), comma-separated")
	subjectFlag := fs.String("subject", "Test Email from MidBox", "Email subject")
	textFlag := fs.String("text", "", "Plain text body")
	htmlFlag := fs.String("html", "", "HTML body")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printMailHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	params := map[string]any{
		"from":    *fromFlag,
		"to":      splitCSV(*toFlag),
		"subject": *subjectFlag,
	}
	if *textFlag != "" {
		params["text"] = *textFlag
	}
	if *htmlFlag != "" {
		params["html"] = *htmlFlag
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "smtp", "send_test", params)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}
	var resp struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(raw, &resp)
	_, _ = fmt.Fprintf(streams.out, "sent %s to=%s subject=%q\n", resp.ID, *toFlag, *subjectFlag)
	return nil
}

func cmdMailClear(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("mail clear", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printMailHelp(streams.out)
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
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "smtp", "clear", nil)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}
	var resp struct {
		Deleted int `json:"deleted"`
	}
	_ = json.Unmarshal(raw, &resp)
	_, _ = fmt.Fprintf(streams.out, "cleared %d messages\n", resp.Deleted)
	return nil
}
