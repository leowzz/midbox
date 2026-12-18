package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"
)

// --- High-Frequency Shortcut: pg ---

func cmdPG(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("pg", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var cf commonClientFlags
	cf.register(fs)
	dbFlag := fs.String("db", "", "Target PostgreSQL database name (default: service default database)")
	limitFlag := fs.Int("limit", 0, "Maximum number of rows to return (default: server default 500)")

	// Strict leading-flag parsing so SQL containing `-1` or `-- comment` passes through untouched.
	err := fs.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox pg [flags] [--] <SQL... | ->

Execute SQL against the managed PostgreSQL service via the MidBox Inspector API.
MidBox flags must come before the SQL statement so negative numbers and SQL comments pass through safely.
Pass '-' as the SQL argument to read SQL from stdin.

Examples:
  midbox pg "SELECT id, email FROM users LIMIT 10"
  midbox pg --db analytics --limit 25 "SELECT count(*) FROM events"
  midbox pg --json "SELECT version()"

Flags:
  --db <name>             Target database name (default: configured service database)
  --limit <N>             Maximum rows returned (default 500, max 5000)
  --instance, -i <sel>    Target MidBox instance by PID, workdir, basename, or addr (env: MIDBOX_INSTANCE)
  --pid <pid>             Target MidBox instance by PID
  --addr <host:port|url>  Control plane address (env: MIDBOX_ADDR)
  --ns, --project <name>  Target namespace (env: MIDBOX_NS)
  --config <path>         Path to midbox.json (env: MIDBOX_CONFIG)
  --timeout <duration>    HTTP timeout (default 15s)
  --json                  Emit raw inspector JSON {columns, rows, row_count, command_tag, duration_ms, truncated}
`)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if *limitFlag < 0 {
		return usageError("invalid --limit %d (must be >= 0)", *limitFlag)
	}

	sqlArgs := fs.Args()
	if len(sqlArgs) == 0 {
		return usageError("usage: midbox pg [--db <name>] [--limit <n>] [--json] <SQL...>")
	}

	var sqlText string
	if len(sqlArgs) == 1 && sqlArgs[0] == "-" {
		rawSQL, readErr := io.ReadAll(streams.in)
		if readErr != nil {
			return runtimeError("read SQL from stdin: %v", readErr)
		}
		sqlText = strings.TrimSpace(string(rawSQL))
	} else {
		sqlText = strings.TrimSpace(strings.Join(sqlArgs, " "))
	}
	if sqlText == "" {
		return usageError("SQL statement cannot be empty")
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	params := map[string]any{
		"sql": sqlText,
	}
	if db := strings.TrimSpace(*dbFlag); db != "" {
		params["database"] = db
	}
	if *limitFlag > 0 {
		params["limit"] = *limitFlag
	}

	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "postgres", "query", params)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}

	var resp struct {
		Columns []struct {
			Name     string `json:"name"`
			TypeOID  uint32 `json:"type_oid"`
			TypeName string `json:"type_name"`
		} `json:"columns"`
		Rows       [][]any `json:"rows"`
		RowCount   int     `json:"row_count"`
		CommandTag string  `json:"command_tag"`
		DurationMs float64 `json:"duration_ms"`
		Truncated  bool    `json:"truncated"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return runtimeError("decode postgres query response: %v", err)
	}

	if len(resp.Columns) == 0 {
		tag := strings.TrimSpace(resp.CommandTag)
		if tag == "" {
			tag = "OK"
		}
		_, _ = fmt.Fprintf(streams.out, "%s (%.2fms)\n", tag, resp.DurationMs)
		return nil
	}

	tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
	headers := make([]string, len(resp.Columns))
	seps := make([]string, len(resp.Columns))
	for i, col := range resp.Columns {
		headers[i] = col.Name
		width := len(col.Name)
		if width < 3 {
			width = 3
		}
		seps[i] = strings.Repeat("-", width)
	}
	_, _ = fmt.Fprintln(tw, strings.Join(headers, "\t"))
	_, _ = fmt.Fprintln(tw, strings.Join(seps, "\t"))

	for _, row := range resp.Rows {
		cells := make([]string, len(resp.Columns))
		for i := range resp.Columns {
			if i < len(row) {
				cells[i] = formatPGCell(row[i])
			} else {
				cells[i] = "NULL"
			}
		}
		_, _ = fmt.Fprintln(tw, strings.Join(cells, "\t"))
	}
	if err := tw.Flush(); err != nil {
		return err
	}

	rowWord := "rows"
	if len(resp.Rows) == 1 {
		rowWord = "row"
	}
	if resp.Truncated {
		_, _ = fmt.Fprintf(streams.out, "(%d %s, truncated, %.2fms)\n", len(resp.Rows), rowWord, resp.DurationMs)
	} else {
		_, _ = fmt.Fprintf(streams.out, "(%d %s, %.2fms)\n", len(resp.Rows), rowWord, resp.DurationMs)
	}
	return nil
}

func formatPGCell(v any) string {
	switch val := v.(type) {
	case nil:
		return "NULL"
	case string:
		return sanitizePGCellString(val)
	case bool:
		return strconv.FormatBool(val)
	case float64:
		if val == float64(int64(val)) {
			return strconv.FormatInt(int64(val), 10)
		}
		return strconv.FormatFloat(val, 'f', -1, 64)
	default:
		if b, err := json.Marshal(val); err == nil {
			return sanitizePGCellString(string(b))
		}
		return sanitizePGCellString(fmt.Sprint(val))
	}
}

func sanitizePGCellString(s string) string {
	r := strings.NewReplacer("\t", "\\t", "\r", "\\r", "\n", "\\n")
	return r.Replace(s)
}
