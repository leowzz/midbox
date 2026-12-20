package main

import (
	"bufio"
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"strings"
	"time"

	"github.com/leo/midbox/internal/home"
	"github.com/leo/midbox/scenario"
)

// One stdio process has one serial session. Only synthetic reports survive
// across requests, in memory; a client cannot select a workspace or file.
type scenarioSession struct {
	allowRun bool
	observer *home.ObserverConfig
	protocol string
	ready    bool
	recent   []scenario.Report
}

const mcpHistory = 8

func cmdMCP(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
	allowRun := fs.Bool("allow-run", false, "Allow embedded reference tests in this session")
	var paths stringSliceFlag
	fs.Var(&paths, "home-observer", "Bind read-only telemetry to one observer file")
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, err = fmt.Fprint(streams.out, `Usage: midbox mcp [--allow-run] [--home-observer FILE]

Serve newline-delimited MCP over stdio. By default, midbox_plan only reads
the built-in scenario. --allow-run enables midbox_run and midbox_replay for
isolated embedded tests. Replay accepts only IDs from the last eight reports
in this session. --home-observer enables midbox_home_status for one configured
receiver. Tool calls cannot supply paths, credentials or alternate targets.
`)
		return err
	}
	if err != nil || len(pos) != 0 || len(paths) > 1 || (len(paths) == 1 && strings.TrimSpace(paths[0]) == "") {
		return usageError("usage: midbox mcp [--allow-run] [--home-observer FILE]")
	}
	session := scenarioSession{allowRun: *allowRun}
	if len(paths) == 1 {
		cfg, err := home.LoadObserver(paths[0])
		if err != nil {
			return usageError("invalid home observer: %v", err)
		}
		session.observer = &cfg
	}
	scanner := bufio.NewScanner(streams.in)
	scanner.Buffer(make([]byte, 4096), 64<<10)
	enc := json.NewEncoder(streams.out)
	enc.SetEscapeHTML(false)
	for scanner.Scan() {
		if reply := session.handle(scanner.Bytes()); reply != nil {
			if err := enc.Encode(reply); err != nil {
				return err
			}
		}
	}
	return scanner.Err()
}

type mcpRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

func mcpError(id json.RawMessage, code int, message string) map[string]any {
	return map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": code, "message": message}}
}

func (s *scenarioSession) handle(line []byte) map[string]any {
	if !json.Valid(line) {
		return mcpError(nil, -32700, "Parse error")
	}
	var req mcpRequest
	if jsonv2.Unmarshal(line, &req) != nil || req.JSONRPC != "2.0" || req.Method == "" {
		return mcpError(nil, -32600, "Invalid request")
	}
	if req.ID == nil {
		if req.Method == "notifications/initialized" && s.protocol != "" {
			s.ready = true
		}
		return nil // Do not execute tools in notifications.
	}
	if c := req.ID[0]; c != '"' && c != '-' && (c < '0' || c > '9') {
		return mcpError(nil, -32600, "Invalid request id")
	}
	if req.Method != "initialize" && req.Method != "ping" && !s.ready {
		return mcpError(req.ID, -32002, "Initialize the session first")
	}
	var result any
	switch req.Method {
	case "initialize":
		var params struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		if s.protocol != "" || json.Unmarshal(req.Params, &params) != nil || params.ProtocolVersion == "" {
			return mcpError(req.ID, -32602, "Invalid initialization")
		}
		switch params.ProtocolVersion {
		case "2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25":
			s.protocol = params.ProtocolVersion
		default:
			s.protocol = "2025-11-25"
		}
		result = map[string]any{
			"protocolVersion": s.protocol,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]string{"name": "midbox", "version": version},
		}
	case "ping":
		result = struct{}{}
	case "tools/list":
		tools := scenarioTools(s.allowRun)
		if s.observer != nil {
			tools = append(tools, homeStatusTool())
		}
		result = map[string]any{"tools": tools}
	case "tools/call":
		var ok bool
		result, ok = s.call(req.Params)
		if !ok {
			return mcpError(req.ID, -32602, "Unknown tool or invalid arguments")
		}
	default:
		return mcpError(req.ID, -32601, "Method not found")
	}
	return map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result}
}

type scenarioTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema map[string]any  `json:"inputSchema"`
	Annotations map[string]bool `json:"annotations"`
}

func scenarioTools(allowRun bool) []scenarioTool {
	tool := func(name, description string, properties map[string]any, required ...string) scenarioTool {
		schema := map[string]any{"type": "object", "properties": properties, "additionalProperties": false}
		if len(required) > 0 {
			schema["required"] = required
		}
		return scenarioTool{
			Name: name, Description: description, InputSchema: schema,
			Annotations: map[string]bool{"readOnlyHint": name == "midbox_plan", "destructiveHint": false, "openWorldHint": false},
		}
	}
	tools := []scenarioTool{tool("midbox_plan", "Inspect the built-in notification retry test and optional home readiness gates without starting services.", map[string]any{
		"target": map[string]any{"type": "string", "enum": []string{"local", "home"}, "default": "local"},
	})}
	if !allowRun {
		return tools
	}
	strategy := map[string]any{"type": "string", "enum": []string{"always", "dedupe"}}
	return append(tools,
		tool("midbox_run", "Run the embedded synthetic reference test. The default dedupe should pass. Use always to reproduce the duplicate email.", map[string]any{"strategy": strategy}),
		tool("midbox_replay", "Repeat one of this session's last eight tests, optionally changing strategy. Returns the report and comparison.", map[string]any{
			"runId": map[string]any{"type": "string", "pattern": "^[a-f0-9]{32}$"}, "strategy": strategy,
		}, "runId"),
	)
}

func (s *scenarioSession) call(raw json.RawMessage) (any, bool) {
	var params struct {
		Name      string            `json:"name"`
		Arguments map[string]string `json:"arguments"`
		Meta      json.RawMessage   `json:"_meta"`
	}
	// Omitted arguments mean {}. Explicit null is not a tool input object.
	params.Arguments = map[string]string{}
	if jsonv2.Unmarshal(raw, &params, jsonv2.RejectUnknownMembers(true)) != nil || params.Arguments == nil {
		return nil, false
	}
	args := params.Arguments
	if params.Name == "midbox_home_status" {
		if s.observer == nil || len(args) != 0 {
			return nil, false
		}
		st, err := readHomeStatus(*s.observer)
		if err != nil {
			return s.toolResult(map[string]string{"error": "Unable to read the configured telemetry receiver"}, true), true
		}
		return s.toolResult(latestHomeStatus(st), false), true
	}
	for key, value := range args {
		switch key {
		case "target":
			if params.Name != "midbox_plan" || (value != "local" && value != "home") {
				return nil, false
			}
		case "strategy":
			if params.Name == "midbox_plan" || !referenceStrategy(value) {
				return nil, false
			}
		case "runId":
			if params.Name != "midbox_replay" {
				return nil, false
			}
		default:
			return nil, false
		}
	}
	if params.Name == "midbox_plan" {
		target := args["target"]
		if target == "" {
			target = "local"
		}
		plan, err := scenario.PlanFor(scenario.Default(), target)
		if err != nil {
			return nil, false
		}
		return s.toolResult(plan, !plan.Supported), true
	}
	if !s.allowRun || (params.Name != "midbox_run" && params.Name != "midbox_replay") {
		return nil, false
	}
	strategy := args["strategy"]
	var before *scenario.Report
	if params.Name == "midbox_replay" {
		for i := range s.recent {
			if args["runId"] == s.recent[i].ID {
				before = &s.recent[i]
				break
			}
		}
		if before == nil {
			return nil, false
		}
		if strategy == "" {
			strategy = before.Strategy
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r, err := scenario.Run(ctx, scenario.Default(), scenario.Options{Strategy: strategy})
	if err != nil {
		return s.toolResult(map[string]string{"error": "Embedded test could not complete"}, true), true
	}
	var result any = r
	if before != nil {
		result = compareReports(*before, r)
	}
	s.remember(r)
	return s.toolResult(result, !r.Passed), true
}

func (s *scenarioSession) remember(r scenario.Report) {
	if len(s.recent) == mcpHistory {
		copy(s.recent, s.recent[1:])
		s.recent = s.recent[:mcpHistory-1]
	}
	s.recent = append(s.recent, r)
}

func (s *scenarioSession) toolResult(value any, failed bool) map[string]any {
	payload, _ := json.Marshal(value)
	out := map[string]any{"isError": failed, "content": []map[string]string{{"type": "text", "text": string(payload)}}}
	if s.protocol >= "2025-06-18" {
		out["structuredContent"] = value
	}
	return out
}
