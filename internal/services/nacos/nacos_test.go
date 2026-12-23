package nacos

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

func allocPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return p
}

func startTestNacos(t *testing.T, dataDir string, opts map[string]any) (*Service, string, int) {
	t.Helper()
	httpPort := allocPort(t)
	if opts == nil {
		opts = map[string]any{}
	}
	if _, has := opts["grpc_port"]; !has {
		opts["grpc_port"] = allocPort(t)
	}
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "test",
		Host:    "127.0.0.1",
		Port:    httpPort,
		DataDir: dataDir,
		Options: opts,
	}); err != nil {
		t.Fatalf("start nacos: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = svc.Stop(ctx)
	})
	m := svc.Metrics()
	grpcPort, _ := m.Extra["grpc_port"].(int)
	return svc, fmt.Sprintf("http://127.0.0.1:%d", httpPort), grpcPort
}

func newH2CClient() *http.Client {
	tr := &http.Transport{
		Protocols: new(http.Protocols),
	}
	tr.Protocols.SetUnencryptedHTTP2(true)
	return &http.Client{Transport: tr, Timeout: 10 * time.Second}
}

func doGRPCUnary(t *testing.T, client *http.Client, grpcPort int, reqType string, headers map[string]string, body map[string]any) (string, map[string]any) {
	t.Helper()
	rawBody, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	payload := encodeGRPCPayload(grpcPayload{
		Metadata: grpcMetadata{
			Type:    reqType,
			Headers: headers,
		},
		Body: rawBody,
	})
	req, err := http.NewRequest(http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d%s", grpcPort, grpcPathUnary), bytes.NewReader(frameGRPCMessage(payload)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/grpc")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("grpc unary %s: %v", reqType, err)
	}
	defer resp.Body.Close()
	frame, err := readNextGRPCFrame(resp.Body, resp.Header.Get("Grpc-Encoding"))
	if err != nil {
		t.Fatalf("read grpc unary response for %s: %v", reqType, err)
	}
	decoded, err := decodeGRPCPayload(frame)
	if err != nil {
		t.Fatalf("decode grpc payload for %s: %v", reqType, err)
	}
	var out map[string]any
	if len(decoded.Body) > 0 {
		if err := json.Unmarshal(decoded.Body, &out); err != nil {
			t.Fatalf("unmarshal grpc body for %s: %v", reqType, err)
		}
	}
	return decoded.Metadata.Type, out
}

func TestNacosHostedFilesPersistenceAndDiscovery(t *testing.T) {
	dataDir := t.TempDir()
	svc, baseURL, _ := startTestNacos(t, dataDir, nil)

	// Publish config via HTTP v1
	form := url.Values{
		"dataId":  {"application.yaml"},
		"group":   {"DEFAULT_GROUP"},
		"type":    {"yaml"},
		"content": {"server:\n  port: 8080\n"},
		"desc":    {"main config"},
	}
	resp, err := http.PostForm(baseURL+"/nacos/v1/cs/configs", form)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "true" {
		t.Fatalf("publish failed: status=%d body=%q", resp.StatusCode, string(body))
	}

	// Verify real file exists on disk under DataDir/configs/public/DEFAULT_GROUP/application.yaml
	hostedPath := filepath.Join(dataDir, "configs", "public", "DEFAULT_GROUP", "application.yaml")
	rawDisk, err := os.ReadFile(hostedPath)
	if err != nil {
		t.Fatalf("expected hosted config file at %s: %v", hostedPath, err)
	}
	if string(rawDisk) != "server:\n  port: 8080\n" {
		t.Fatalf("unexpected hosted file content: %q", string(rawDisk))
	}

	// Verify GET returns raw content with Content-MD5 and Config-Type headers
	getResp, err := http.Get(baseURL + "/nacos/v1/cs/configs?dataId=application.yaml&group=DEFAULT_GROUP")
	if err != nil {
		t.Fatal(err)
	}
	getBody, _ := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK || string(getBody) != "server:\n  port: 8080\n" {
		t.Fatalf("get config unexpected: status=%d body=%q", getResp.StatusCode, string(getBody))
	}
	if getResp.Header.Get("Content-MD5") != md5Hex("server:\n  port: 8080\n") {
		t.Fatalf("md5 header mismatch: %q", getResp.Header.Get("Content-MD5"))
	}
	if getResp.Header.Get("Config-Type") != "yaml" {
		t.Fatalf("config-type header mismatch: %q", getResp.Header.Get("Config-Type"))
	}

	// CAS conflict check with wrong md5
	badCAS := url.Values{
		"dataId":  {"application.yaml"},
		"group":   {"DEFAULT_GROUP"},
		"content": {"server:\n  port: 9090\n"},
		"md5":     {"00000000000000000000000000000000"},
	}
	casResp, err := http.PostForm(baseURL+"/nacos/v1/cs/configs", badCAS)
	if err != nil {
		t.Fatal(err)
	}
	_ = casResp.Body.Close()
	if casResp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 on CAS conflict, got %d", casResp.StatusCode)
	}

	// Stop service, edit file on disk AND drop a new untracked config file on disk, then restart.
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hostedPath, []byte("server:\n  port: 8081\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	droppedPath := filepath.Join(dataDir, "configs", "dev", "CUSTOM_GROUP", "dropped.json")
	if err := os.MkdirAll(filepath.Dir(droppedPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(droppedPath, []byte(`{"from_disk":true}`), 0o644); err != nil {
		t.Fatal(err)
	}

	_, baseURL2, _ := startTestNacos(t, dataDir, nil)
	r1, err := http.Get(baseURL2 + "/nacos/v1/cs/configs?dataId=application.yaml&group=DEFAULT_GROUP")
	if err != nil {
		t.Fatal(err)
	}
	b1, _ := io.ReadAll(r1.Body)
	_ = r1.Body.Close()
	if string(b1) != "server:\n  port: 8081\n" {
		t.Fatalf("expected disk edit to reload, got %q", string(b1))
	}

	r2, err := http.Get(baseURL2 + "/nacos/v1/cs/configs?tenant=dev&group=CUSTOM_GROUP&dataId=dropped.json")
	if err != nil {
		t.Fatal(err)
	}
	b2, _ := io.ReadAll(r2.Body)
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusOK || string(b2) != `{"from_disk":true}` {
		t.Fatalf("expected untracked dropped file to be auto-hosted: status=%d body=%q", r2.StatusCode, string(b2))
	}
}

func TestNacosLongPollingAndHistoryRollback(t *testing.T) {
	svc, baseURL, _ := startTestNacos(t, t.TempDir(), nil)

	// Publish v1
	if _, err := svc.Inspect(context.Background(), "config.publish", map[string]any{
		"data_id": "flags.json",
		"group":   "DEFAULT_GROUP",
		"type":    "json",
		"content": `{"v":1}`,
	}); err != nil {
		t.Fatal(err)
	}
	v1MD5 := md5Hex(`{"v":1}`)

	// Start blocking long-poll waiting on flags.json with v1MD5
	type pollResult struct {
		status int
		body   string
		err    error
	}
	resCh := make(chan pollResult, 1)
	go func() {
		listenVal := "flags.json\x02DEFAULT_GROUP\x02" + v1MD5 + "\x01"
		req, err := http.NewRequest(http.MethodPost, baseURL+"/nacos/v1/cs/configs/listener", strings.NewReader(url.Values{"Listening-Configs": {listenVal}}.Encode()))
		if err != nil {
			resCh <- pollResult{err: err}
			return
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Long-Pulling-Timeout", "5000")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			resCh <- pollResult{err: err}
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		resCh <- pollResult{status: resp.StatusCode, body: string(b)}
	}()

	time.Sleep(80 * time.Millisecond)

	// Publish v2 -> should immediately wake up long-poll
	if _, err := svc.Inspect(context.Background(), "config.publish", map[string]any{
		"data_id": "flags.json",
		"group":   "DEFAULT_GROUP",
		"type":    "json",
		"content": `{"v":2}`,
	}); err != nil {
		t.Fatal(err)
	}

	select {
	case res := <-resCh:
		if res.err != nil {
			t.Fatalf("long poll error: %v", res.err)
		}
		unescaped, _ := url.QueryUnescape(res.body)
		if res.status != http.StatusOK || !strings.Contains(unescaped, "flags.json\x02DEFAULT_GROUP\x01") {
			t.Fatalf("unexpected long poll response: status=%d raw=%q unescaped=%q", res.status, res.body, unescaped)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("long poll did not wake up on config publish")
	}

	// Verify history has 2 revisions and rollback restores v1
	histRes, err := svc.Inspect(context.Background(), "config.history", map[string]any{
		"data_id": "flags.json",
		"group":   "DEFAULT_GROUP",
	})
	if err != nil {
		t.Fatal(err)
	}
	histList := histRes.(map[string]any)["history"].([]ConfigHistory)
	if len(histList) != 2 {
		t.Fatalf("expected 2 history entries, got %d", len(histList))
	}
	v1ID := histList[1].ID
	if _, err := svc.Inspect(context.Background(), "config.rollback", map[string]any{"nid": int(v1ID)}); err != nil {
		t.Fatal(err)
	}
	getRes, err := svc.Inspect(context.Background(), "config.get", map[string]any{
		"data_id": "flags.json",
		"group":   "DEFAULT_GROUP",
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := getRes.(map[string]any)["config"].(*ConfigItem)
	if cfg.Content != `{"v":1}` {
		t.Fatalf("expected rolled back content v1, got %q", cfg.Content)
	}
}

func TestNacosGRPCv2ConfigAndNamingPush(t *testing.T) {
	_, _, grpcPort := startTestNacos(t, t.TempDir(), nil)
	client := newH2CClient()

	// 1. ServerCheckRequest -> obtain connectionId
	respType, respBody := doGRPCUnary(t, client, grpcPort, "ServerCheckRequest", nil, map[string]any{"requestId": "req-1"})
	if respType != "ServerCheckResponse" || respBody["resultCode"].(float64) != 200 {
		t.Fatalf("ServerCheck failed: type=%s body=%+v", respType, respBody)
	}
	connID, _ := respBody["connectionId"].(string)
	if connID == "" {
		t.Fatalf("empty connectionId")
	}
	headers := map[string]string{"connectionId": connID}

	// 2. Open bi-stream and send ConnectionSetupRequest
	pr, pw := io.Pipe()
	biReq, err := http.NewRequest(http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d%s", grpcPort, grpcPathBiStream), pr)
	if err != nil {
		t.Fatal(err)
	}
	biReq.Header.Set("Content-Type", "application/grpc")

	biClient := newH2CClient()
	biClient.Timeout = 0
	biRespCh := make(chan *http.Response, 1)
	go func() {
		r, err := biClient.Do(biReq)
		if err == nil {
			biRespCh <- r
		}
	}()

	setupBody, _ := json.Marshal(map[string]any{"connectionId": connID, "clientVersion": "Nacos-Go-Client:v2.2.5"})
	setupPayload := encodeGRPCPayload(grpcPayload{
		Metadata: grpcMetadata{Type: "ConnectionSetupRequest", Headers: headers},
		Body:     setupBody,
	})
	if _, err := pw.Write(frameGRPCMessage(setupPayload)); err != nil {
		t.Fatal(err)
	}

	var biResp *http.Response
	select {
	case biResp = <-biRespCh:
	case <-time.After(3 * time.Second):
		t.Fatal("bi-stream did not open in time")
	}
	defer func() {
		_ = pw.Close()
		_ = biResp.Body.Close()
	}()

	// Allow server to register ConnectionSetupRequest
	time.Sleep(50 * time.Millisecond)

	// 3. Subscribe to config changes via ConfigBatchListenRequest
	lt, lb := doGRPCUnary(t, client, grpcPort, "ConfigBatchListenRequest", headers, map[string]any{
		"listen": true,
		"configListenContexts": []map[string]any{
			{"dataId": "grpc.yaml", "group": "DEFAULT_GROUP", "tenant": "", "md5": ""},
		},
	})
	if lt != "ConfigChangeBatchListenResponse" || lb["resultCode"].(float64) != 200 {
		t.Fatalf("ConfigBatchListen failed: type=%s body=%+v", lt, lb)
	}

	// 4. Publish via gRPC ConfigPublishRequest -> expect live ConfigChangeNotifyRequest on bi-stream!
	pt, pb := doGRPCUnary(t, client, grpcPort, "ConfigPublishRequest", headers, map[string]any{
		"dataId":  "grpc.yaml",
		"group":   "DEFAULT_GROUP",
		"content": "grpc: true\n",
	})
	if pt != "ConfigPublishResponse" || pb["resultCode"].(float64) != 200 {
		t.Fatalf("ConfigPublish failed: type=%s body=%+v", pt, pb)
	}

	pushFrame, err := readNextGRPCFrame(biResp.Body, "")
	if err != nil {
		t.Fatalf("expected ConfigChangeNotifyRequest push on bi-stream: %v", err)
	}
	pushPayload, err := decodeGRPCPayload(pushFrame)
	if err != nil || pushPayload.Metadata.Type != "ConfigChangeNotifyRequest" {
		t.Fatalf("unexpected push payload: type=%q err=%v", pushPayload.Metadata.Type, err)
	}

	// 5. Query config via ConfigQueryRequest
	qt, qb := doGRPCUnary(t, client, grpcPort, "ConfigQueryRequest", headers, map[string]any{
		"dataId": "grpc.yaml",
		"group":  "DEFAULT_GROUP",
	})
	if qt != "ConfigQueryResponse" || qb["content"] != "grpc: true\n" {
		t.Fatalf("ConfigQuery failed: type=%s body=%+v", qt, qb)
	}

	// 6. Subscribe to naming service & register ephemeral instance -> expect NotifySubscriberRequest push!
	st, sb := doGRPCUnary(t, client, grpcPort, "SubscribeServiceRequest", headers, map[string]any{
		"namespace":   "public",
		"groupName":   "DEFAULT_GROUP",
		"serviceName": "orders",
		"subscribe":   true,
	})
	if st != "SubscribeServiceResponse" || sb["resultCode"].(float64) != 200 {
		t.Fatalf("SubscribeService failed: type=%s body=%+v", st, sb)
	}

	it, ib := doGRPCUnary(t, client, grpcPort, "InstanceRequest", headers, map[string]any{
		"type":        "registerInstance",
		"namespace":   "public",
		"groupName":   "DEFAULT_GROUP",
		"serviceName": "orders",
		"instance": map[string]any{
			"ip":          "10.0.0.5",
			"port":        8088,
			"weight":      1.0,
			"healthy":     true,
			"enabled":     true,
			"ephemeral":   true,
			"clusterName": "DEFAULT",
		},
	})
	if it != "InstanceResponse" || ib["resultCode"].(float64) != 200 {
		t.Fatalf("InstanceRequest failed: type=%s body=%+v", it, ib)
	}

	nsPushFrame, err := readNextGRPCFrame(biResp.Body, "")
	if err != nil {
		t.Fatalf("expected NotifySubscriberRequest push on bi-stream: %v", err)
	}
	nsPush, err := decodeGRPCPayload(nsPushFrame)
	if err != nil || nsPush.Metadata.Type != "NotifySubscriberRequest" {
		t.Fatalf("unexpected naming push: type=%q err=%v", nsPush.Metadata.Type, err)
	}

	// Close bi-stream -> ephemeral instance tied to connID must be deregistered automatically.
	_ = pw.Close()
	_ = biResp.Body.Close()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, qb := doGRPCUnary(t, client, grpcPort, "ServiceQueryRequest", nil, map[string]any{
			"namespace":   "public",
			"groupName":   "DEFAULT_GROUP",
			"serviceName": "orders",
		})
		si, _ := qb["serviceInfo"].(map[string]any)
		hosts, _ := si["hosts"].([]any)
		if len(hosts) == 0 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("ephemeral gRPC instance was not deregistered after bi-stream closed")
}

func TestNacosDigestCanaryAndAutoTLS(t *testing.T) {
	dataDir := t.TempDir()
	tlsMgr, err := core.NewTLSManager(filepath.Join(dataDir, "_tls"), "", "")
	if err != nil {
		t.Fatal(err)
	}
	httpPort := allocPort(t)
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project:   "test",
		Host:      "127.0.0.1",
		Port:      httpPort,
		DataDir:   dataDir,
		TLSConfig: tlsMgr.ServerTLSConfig(),
		Options:   map[string]any{"grpc_port": -1},
	}); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	// Publish config containing a canary token
	if _, err := svc.Inspect(context.Background(), "config.publish", map[string]any{
		"data_id": "secrets.yaml",
		"group":   "DEFAULT_GROUP",
		"content": "api_key: CANARY_LEAK_TOKEN_99\n",
	}); err != nil {
		t.Fatal(err)
	}

	// Verify StateDigestProvider
	digest, err := svc.CaptureStateDigest(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	keys, _ := digest["keys"].(map[string]any)
	if _, ok := keys["config:public/DEFAULT_GROUP/secrets.yaml"]; !ok {
		t.Fatalf("expected config key in state digest, got %+v", keys)
	}

	// Verify CanaryScanner
	hits, err := svc.ScanCanaries(context.Background(), []string{"CANARY_LEAK_TOKEN_99"}, 10)
	if err != nil || len(hits) != 1 || !strings.Contains(hits[0].Location, "secrets.yaml") {
		t.Fatalf("unexpected canary hits: %+v err=%v", hits, err)
	}

	// Verify same-port HTTPS Auto TLS
	httpsClient := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
		Timeout: 5 * time.Second,
	}
	resp, err := httpsClient.Get(fmt.Sprintf("https://127.0.0.1:%d/nacos/v1/cs/configs?dataId=secrets.yaml&group=DEFAULT_GROUP", httpPort))
	if err != nil {
		t.Fatalf("HTTPS request failed: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), "CANARY_LEAK_TOKEN_99") {
		t.Fatalf("unexpected HTTPS response: status=%d body=%q", resp.StatusCode, string(raw))
	}
}
