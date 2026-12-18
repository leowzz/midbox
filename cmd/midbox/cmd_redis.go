package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
)

// --- High-Frequency Shortcut: redis ---

func formatRedisInline(args []string) string {
	parts := make([]string, 0, len(args))
	for _, a := range args {
		if a == "" {
			parts = append(parts, `""`)
			continue
		}
		if strings.ContainsAny(a, " \t\r\n\"'\\") {
			var sb strings.Builder
			sb.WriteByte('"')
			for i := 0; i < len(a); i++ {
				switch a[i] {
				case '\\':
					sb.WriteString(`\\`)
				case '"':
					sb.WriteString(`\"`)
				case '\n':
					sb.WriteString(`\n`)
				case '\r':
					sb.WriteString(`\r`)
				case '\t':
					sb.WriteString(`\t`)
				default:
					sb.WriteByte(a[i])
				}
			}
			sb.WriteByte('"')
			parts = append(parts, sb.String())
		} else {
			parts = append(parts, a)
		}
	}
	return strings.Join(parts, " ")
}

func cmdRedis(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("redis", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var cf commonClientFlags
	cf.register(fs)
	dbFlag := fs.Int("db", 0, "Logical Redis database index (0..N-1)")

	// Strict leading-flag parsing so Redis arguments like `-1` in `ZRANGE key 0 -1` are preserved untouched.
	err := fs.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox redis [flags] [--] <CMD> [ARGS...]

Run a Redis command via the MidBox Inspector API (e.g. midbox redis SET k v, midbox redis ZRANGE lb 0 -1).
MidBox flags must come before the Redis command so negative numbers like -1 pass through safely.

Flags:
  --db <N>                Redis logical DB index (default 0)
  --instance, -i <sel>    Target MidBox instance by PID, workdir, basename, or addr (env: MIDBOX_INSTANCE)
  --pid <pid>             Target MidBox instance by PID
  --addr <host:port|url>  Control plane address (env: MIDBOX_ADDR)
  --ns, --project <name>  Target namespace (env: MIDBOX_NS)
  --config <path>         Path to midbox.json (env: MIDBOX_CONFIG)
  --timeout <duration>    HTTP timeout (default 15s)
  --json                  Emit raw inspector JSON {command, reply, type, elapsed_us}
`)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	cmdArgs := fs.Args()
	if len(cmdArgs) == 0 {
		return usageError("usage: midbox redis [--db N] [--ns ...] [--json] <CMD> [ARGS...]")
	}

	cmdLine := formatRedisInline(cmdArgs)
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "redis", "exec", map[string]any{
		"db":      *dbFlag,
		"command": cmdLine,
	})
	if err != nil {
		return runtimeError("%v", err)
	}

	var resp struct {
		Reply any    `json:"reply"`
		Type  string `json:"type"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		if cf.jsonOut {
			return runtimeError("decode redis response: %v", err)
		}
		_, _ = streams.out.Write(raw)
		_, _ = fmt.Fprintln(streams.out)
		return nil
	}
	if resp.Type == "-" {
		return runtimeError("%v", resp.Reply)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}
	printRedisReply(streams.out, resp.Reply, "")
	return nil
}

func printRedisReply(w io.Writer, val any, indent string) {
	switch v := val.(type) {
	case nil:
		_, _ = fmt.Fprintf(w, "%s(nil)\n", indent)
	case string:
		_, _ = fmt.Fprintf(w, "%s%s\n", indent, v)
	case float64:
		if v == float64(int64(v)) {
			_, _ = fmt.Fprintf(w, "%s%d\n", indent, int64(v))
		} else {
			_, _ = fmt.Fprintf(w, "%s%g\n", indent, v)
		}
	case []any:
		if len(v) == 0 {
			_, _ = fmt.Fprintf(w, "%s(empty array)\n", indent)
			return
		}
		for i, item := range v {
			if sub, ok := item.([]any); ok {
				_, _ = fmt.Fprintf(w, "%s%d)\n", indent, i+1)
				printRedisReply(w, sub, indent+"   ")
			} else if item == nil {
				_, _ = fmt.Fprintf(w, "%s%d) (nil)\n", indent, i+1)
			} else {
				_, _ = fmt.Fprintf(w, "%s%d) %v\n", indent, i+1, item)
			}
		}
	default:
		_, _ = fmt.Fprintf(w, "%s%v\n", indent, v)
	}
}
