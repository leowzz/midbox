package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestMCPServerStdioProtocol(t *testing.T) {
	srv := NewServer("midbox", "0.1.7")
	srv.RegisterTool(Tool{
		Name:        "echo",
		Description: "Echo input",
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{"msg": map[string]any{"type": "string"}}},
		Handler: func(_ context.Context, args map[string]any) (any, error) {
			if args["fail"] == true {
				return nil, errors.New("boom")
			}
			return map[string]any{"echo": args["msg"]}, nil
		},
	})

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"echo","arguments":{"msg":"hi"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"echo","arguments":{"fail":true}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"nope"}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := srv.Serve(context.Background(), strings.NewReader(input), &out); err != nil {
		t.Fatalf("Serve failed: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 5 {
		t.Fatalf("expected 5 responses (notification skipped), got %d:\n%s", len(lines), out.String())
	}

	var initResp, listResp, okCall, errCall, missResp map[string]any
	_ = json.Unmarshal([]byte(lines[0]), &initResp)
	_ = json.Unmarshal([]byte(lines[1]), &listResp)
	_ = json.Unmarshal([]byte(lines[2]), &okCall)
	_ = json.Unmarshal([]byte(lines[3]), &errCall)
	_ = json.Unmarshal([]byte(lines[4]), &missResp)

	if initResp["result"].(map[string]any)["protocolVersion"] != ProtocolVersion {
		t.Fatalf("unexpected initialize resp: %+v", initResp)
	}
	if len(listResp["result"].(map[string]any)["tools"].([]any)) != 1 {
		t.Fatalf("unexpected tools/list resp: %+v", listResp)
	}
	if !strings.Contains(okCall["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string), "hi") {
		t.Fatalf("unexpected echo resp: %+v", okCall)
	}
	if errCall["result"].(map[string]any)["isError"] != true {
		t.Fatalf("expected isError=true on failing tool call: %+v", errCall)
	}
	if missResp["error"] == nil {
		t.Fatalf("expected JSON-RPC error for unknown method: %+v", missResp)
	}
}
