package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/leo/midbox/scenario"
)

const mcpHandshake = `{"jsonrpc":"2.0","method":"initialize","id":1,"params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
`

type testMCPReply struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Error   *struct {
		Code int `json:"code"`
	} `json:"error"`
	Result struct {
		Protocol string         `json:"protocolVersion"`
		Tools    []scenarioTool `json:"tools"`
		IsError  bool           `json:"isError"`
		Content  []struct {
			Text string `json:"text"`
		} `json:"content"`
		Data json.RawMessage `json:"structuredContent"`
	} `json:"result"`
}

func TestMCPStdioReadOnly(t *testing.T) {
	input := mcpHandshake + `{"jsonrpc":"2.0","id":"discover","method":"tools/list"}
{"jsonrpc":"2.0","method":"tools/call","params":{"name":"midbox_run"}}
{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"midbox_plan","arguments":{"target":"home"}}}
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"midbox_run","arguments":{}}}
{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"midbox_replay","arguments":{"runId":"x"}}}
{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"midbox_plan","arguments":{"path":"never-echo-this"}}}
{
{"jsonrpc":"2.0","id":6,"method":"ping"}
`
	var out, stderr bytes.Buffer
	if code := runCLI([]string{"mcp"}, ioStreams{in: strings.NewReader(input), out: &out, err: &stderr}); code != 0 || stderr.Len() > 0 {
		t.Fatalf("stdio code=%d stderr=%s", code, stderr.String())
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 8 || strings.Contains(out.String(), "never-echo-this") {
		t.Fatalf("unexpected stdio output: %s", out.String())
	}
	for i, line := range lines {
		var r testMCPReply
		if err := json.Unmarshal([]byte(line), &r); err != nil || r.JSONRPC != "2.0" {
			t.Fatalf("invalid response: %s", line)
		}
		switch i {
		case 0:
			if r.Result.Protocol != "2025-06-18" {
				t.Fatalf("protocol negotiation: %s", line)
			}
		case 1:
			if string(r.ID) != `"discover"` || len(r.Result.Tools) != 1 || r.Result.Tools[0].Name != "midbox_plan" || !r.Result.Tools[0].Annotations["readOnlyHint"] {
				t.Fatalf("unexpected tools: %s", line)
			}
		case 2:
			var plan scenario.Plan
			if err := json.Unmarshal(r.Result.Data, &plan); err != nil || plan.Target != "home" || !plan.Supported || len(plan.Gates) == 0 || len(r.Result.Content) != 1 || r.Result.IsError {
				t.Fatalf("unexpected plan: %s", line)
			}
		case 3, 4, 5:
			if r.Error == nil || r.Error.Code != -32602 {
				t.Fatalf("unsafe call was accepted: %s", line)
			}
		case 6:
			if r.Error == nil || r.Error.Code != -32700 || string(r.ID) != "null" {
				t.Fatalf("expected parse error: %s", line)
			}
		case 7:
			if string(r.ID) != "6" || r.Error != nil {
				t.Fatalf("session should recover: %s", line)
			}
		}
	}
}

func TestMCPAuthorizedReplay(t *testing.T) {
	session := scenarioSession{allowRun: true}
	request := func(line string) testMCPReply {
		t.Helper()
		reply := session.handle([]byte(line))
		b, err := json.Marshal(reply)
		if err != nil {
			t.Fatal(err)
		}
		var r testMCPReply
		if err := json.Unmarshal(b, &r); err != nil {
			t.Fatal(err)
		}
		if r.JSONRPC != "2.0" {
			t.Fatalf("invalid reply: %s", b)
		}
		return r
	}
	list := `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`
	if request(list).Error == nil {
		t.Fatal("tools must be unavailable before initialization")
	}
	for _, line := range strings.Split(strings.TrimSpace(mcpHandshake), "\n") {
		session.handle([]byte(line))
	}
	if len(request(list).Result.Tools) != 3 {
		t.Fatal("missing reference tools")
	}
	if request(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"midbox_run","path":"/tmp/x"}}`).Error == nil {
		t.Fatal("accepted extra execution parameters")
	}
	call := func(name, args string) testMCPReply {
		t.Helper()
		return request(fmt.Sprintf(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":%q,"arguments":%s}}`, name, args))
	}
	for _, tc := range [][2]string{
		{"midbox_run", "null"},
		{"midbox_run", `{"strategy":"always","strategy":"dedupe"}`},
		{"midbox_verify", "{}"}, {"midbox_run", `{"strategy":"custom"}`}, {"midbox_run", `{"redisBinary":"/bin/echo"}`},
		{"midbox_run", `{"strategy":42}`}, {"midbox_run", `{"url":"http://example.invalid"}`},
		{"midbox_replay", `{"runId":"unknown"}`}, {"midbox_replay", "{}"}, {"midbox_plan", `{"strategy":"always"}`},
	} {
		if call(tc[0], tc[1]).Error == nil {
			t.Fatalf("unexpected tool accepted: %v", tc)
		}
	}
	if len(session.recent) != 0 {
		t.Fatal("invalid requests must not execute")
	}
	failed := call("midbox_run", `{"strategy":"always"}`)
	before, err := scenario.DecodeReport(bytes.NewReader(failed.Result.Data))
	if err != nil || !failed.Result.IsError || before.Passed || before.Strategy != "always" {
		t.Fatalf("missing failure report: %v %s", err, failed.Result.Data)
	}
	replayArgs := fmt.Sprintf(`{"runId":%q,"strategy":"dedupe"}`, before.ID)
	fixed := call("midbox_replay", replayArgs)
	var result struct {
		Report     scenario.Report    `json:"report"`
		Comparison scenarioComparison `json:"comparison"`
	}
	if err := json.Unmarshal(fixed.Result.Data, &result); err != nil || fixed.Result.IsError || !result.Report.Passed || result.Comparison.BaselineID != before.ID || len(result.Comparison.Checks) != 2 {
		t.Fatalf("missing comparison: %v %s", err, fixed.Result.Data)
	}
	for i := 0; i < mcpHistory-1; i++ {
		session.remember(scenario.Report{ID: fmt.Sprintf("%032x", i)})
	}
	if len(session.recent) != mcpHistory || session.recent[0].ID != result.Report.ID || call("midbox_replay", replayArgs).Error == nil {
		t.Fatal("expected the oldest report to expire after eight newer runs")
	}
}

func TestMCPTransportBounds(t *testing.T) {
	for _, tc := range []struct {
		args []string
		code int
	}{
		{[]string{"mcp", "--allow-run"}, 1},
		{[]string{"mcp", "--allow-run", "file.json"}, 2},
		{[]string{"mcp", "--allow-exec"}, 2},
	} {
		var out, stderr bytes.Buffer
		code := runCLI(tc.args, ioStreams{in: strings.NewReader(strings.Repeat("a", 70<<10)), out: &out, err: &stderr})
		if code != tc.code || out.Len() != 0 || stderr.Len() == 0 {
			t.Fatalf("%v: code %d, stdout %s, stderr %s", tc.args, code, out.String(), stderr.String())
		}
	}
}
