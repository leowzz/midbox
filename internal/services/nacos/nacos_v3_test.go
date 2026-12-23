package nacos

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestNacosV3HTTPClientAdminAndConsoleAPIs(t *testing.T) {
	_, baseURL, _ := startTestNacos(t, t.TempDir(), map[string]any{"grpc_port": -1})

	// 1. Auth login v3 & core state / cluster nodes
	loginResp, err := http.PostForm(baseURL+"/nacos/v3/auth/user/login", url.Values{
		"username": {"admin"},
		"password": {"dev-pass"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var login map[string]any
	_ = json.NewDecoder(loginResp.Body).Decode(&login)
	_ = loginResp.Body.Close()
	if loginResp.StatusCode != http.StatusOK || login["accessToken"] == "" {
		t.Fatalf("v3 auth login failed: %+v", login)
	}

	stateResp, err := http.Get(baseURL + "/nacos/v3/admin/core/state")
	if err != nil {
		t.Fatal(err)
	}
	var stateBody map[string]any
	_ = json.NewDecoder(stateResp.Body).Decode(&stateBody)
	_ = stateResp.Body.Close()
	stateData, _ := stateBody["data"].(map[string]any)
	if stateResp.StatusCode != http.StatusOK || !strings.HasPrefix(fmt.Sprint(stateData["version"]), "3.") {
		t.Fatalf("v3 core state unexpected: %+v", stateBody)
	}

	nodesResp, err := http.Get(baseURL + "/nacos/v3/console/core/cluster/nodes")
	if err != nil {
		t.Fatal(err)
	}
	var nodesBody map[string]any
	_ = json.NewDecoder(nodesResp.Body).Decode(&nodesBody)
	_ = nodesResp.Body.Close()
	if nodesResp.StatusCode != http.StatusOK || len(nodesBody["data"].([]any)) != 1 {
		t.Fatalf("v3 cluster nodes unexpected: %+v", nodesBody)
	}

	// 2. Core namespace CRUD + exist via JSON body
	nsJSON := `{"namespaceId":"prod","namespaceName":"Production","namespaceDesc":"v3 ns"}`
	nsResp, err := http.Post(baseURL+"/nacos/v3/admin/core/namespace", "application/json", strings.NewReader(nsJSON))
	if err != nil {
		t.Fatal(err)
	}
	_ = nsResp.Body.Close()
	if nsResp.StatusCode != http.StatusOK {
		t.Fatalf("v3 create namespace failed: %d", nsResp.StatusCode)
	}

	exResp, err := http.Get(baseURL + "/nacos/v3/admin/core/namespace/exist?namespaceId=prod")
	if err != nil {
		t.Fatal(err)
	}
	var exBody map[string]any
	_ = json.NewDecoder(exResp.Body).Decode(&exBody)
	_ = exResp.Body.Close()
	if exBody["data"] != true {
		t.Fatalf("expected namespace prod to exist, got %+v", exBody)
	}

	// 3. Admin publish config (JSON body) + Client read config (/v3/client/cs/config)
	pubJSON := `{"namespaceId":"prod","groupName":"APP_GROUP","dataId":"app.yaml","type":"yaml","content":"env: prod\nport: 8080\n","desc":"v3 config"}`
	pubResp, err := http.Post(baseURL+"/nacos/v3/admin/cs/config", "application/json", strings.NewReader(pubJSON))
	if err != nil {
		t.Fatal(err)
	}
	_ = pubResp.Body.Close()
	if pubResp.StatusCode != http.StatusOK {
		t.Fatalf("v3 admin publish config failed: %d", pubResp.StatusCode)
	}

	clientGetResp, err := http.Get(baseURL + "/nacos/v3/client/cs/config?namespaceId=prod&groupName=APP_GROUP&dataId=app.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var clientGet map[string]any
	_ = json.NewDecoder(clientGetResp.Body).Decode(&clientGet)
	_ = clientGetResp.Body.Close()
	cfgData, _ := clientGet["data"].(map[string]any)
	if clientGetResp.StatusCode != http.StatusOK ||
		cfgData["content"] != "env: prod\nport: 8080\n" ||
		cfgData["contentType"] != "YAML" ||
		cfgData["md5"] != md5Hex("env: prod\nport: 8080\n") {
		t.Fatalf("v3 client config get unexpected: %+v", clientGet)
	}

	// 4. Admin list configs + history list + batchDelete
	listResp, err := http.Get(baseURL + "/nacos/v3/admin/cs/config/list?namespaceId=prod&groupName=APP_GROUP")
	if err != nil {
		t.Fatal(err)
	}
	var listBody map[string]any
	_ = json.NewDecoder(listResp.Body).Decode(&listBody)
	_ = listResp.Body.Close()
	listData := listBody["data"].(map[string]any)
	pageItems := listData["pageItems"].([]any)
	if len(pageItems) != 1 {
		t.Fatalf("v3 config list expected 1 item, got %+v", listBody)
	}
	cfgID := pageItems[0].(map[string]any)["id"].(string)

	histResp, err := http.Get(baseURL + "/nacos/v3/admin/cs/history/list?namespaceId=prod&groupName=APP_GROUP&dataId=app.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var histBody map[string]any
	_ = json.NewDecoder(histResp.Body).Decode(&histBody)
	_ = histResp.Body.Close()
	if int(histBody["data"].(map[string]any)["totalCount"].(float64)) != 1 {
		t.Fatalf("v3 history list unexpected: %+v", histBody)
	}

	delReq, _ := http.NewRequest(http.MethodDelete, baseURL+"/nacos/v3/console/cs/config/batchDelete?ids="+cfgID, nil)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK {
		t.Fatalf("v3 batchDelete failed: %d", delResp.StatusCode)
	}

	// 5. Client naming register (JSON body) + client list + admin service list
	instJSON := `{"namespaceId":"prod","groupName":"APP_GROUP","serviceName":"checkout","ip":"10.20.0.1","port":8443,"weight":1.5,"ephemeral":false,"metadata":{"v":"3"}}`
	regResp, err := http.Post(baseURL+"/nacos/v3/client/ns/instance", "application/json", strings.NewReader(instJSON))
	if err != nil {
		t.Fatal(err)
	}
	_ = regResp.Body.Close()
	if regResp.StatusCode != http.StatusOK {
		t.Fatalf("v3 client register instance failed: %d", regResp.StatusCode)
	}

	discResp, err := http.Get(baseURL + "/nacos/v3/client/ns/instance/list?namespaceId=prod&groupName=APP_GROUP&serviceName=checkout")
	if err != nil {
		t.Fatal(err)
	}
	var discBody map[string]any
	_ = json.NewDecoder(discResp.Body).Decode(&discBody)
	_ = discResp.Body.Close()
	hosts := discBody["data"].(map[string]any)["hosts"].([]any)
	if len(hosts) != 1 {
		t.Fatalf("v3 client instance list unexpected: %+v", discBody)
	}

	svcListResp, err := http.Get(baseURL + "/nacos/v3/admin/ns/service/list?namespaceId=prod")
	if err != nil {
		t.Fatal(err)
	}
	var svcListBody map[string]any
	_ = json.NewDecoder(svcListResp.Body).Decode(&svcListBody)
	_ = svcListResp.Body.Close()
	if int(svcListBody["data"].(map[string]any)["totalCount"].(float64)) != 1 {
		t.Fatalf("v3 admin service list unexpected: %+v", svcListBody)
	}
}

func TestNacosV3GRPCAbilityNegotiationAndFuzzyWatch(t *testing.T) {
	_, _, grpcPort := startTestNacos(t, t.TempDir(), nil)
	client := newH2CClient()

	// 1. ServerCheckRequest must advertise supportAbilityNegotiation: true
	respType, respBody := doGRPCUnary(t, client, grpcPort, "ServerCheckRequest", nil, map[string]any{"requestId": "v3-1"})
	if respType != "ServerCheckResponse" || respBody["supportAbilityNegotiation"] != true {
		t.Fatalf("expected supportAbilityNegotiation=true, got type=%s body=%+v", respType, respBody)
	}
	connID := respBody["connectionId"].(string)
	headers := map[string]string{"connectionId": connID}

	// Pre-publish one config and one service so FuzzyWatch initial sync finds them!
	doGRPCUnary(t, client, grpcPort, "ConfigPublishRequest", headers, map[string]any{
		"tenant":  "",
		"group":   "DEFAULT_GROUP",
		"dataId":  "app-initial.yaml",
		"content": "init: true\n",
	})
	doGRPCUnary(t, client, grpcPort, "InstanceRequest", headers, map[string]any{
		"type":        "registerInstance",
		"namespace":   "public",
		"groupName":   "DEFAULT_GROUP",
		"serviceName": "svc-initial",
		"instance": map[string]any{
			"ip": "10.0.0.1", "port": 8080, "ephemeral": false,
		},
	})

	// 2. Open bi-stream and send Nacos 3.x ConnectionSetupRequest with abilityTable -> expect SetupAckRequest!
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

	setupBody, _ := json.Marshal(map[string]any{
		"connectionId":  connID,
		"clientVersion": "Nacos-Java-Client:v3.0.0",
		"abilityTable": map[string]bool{
			"fuzzyWatch": true,
		},
	})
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

	// Expect SetupAckRequest carrying server abilityTable with fuzzyWatch: true
	ackFrame, err := readNextGRPCFrame(biResp.Body, "")
	if err != nil {
		t.Fatalf("expected SetupAckRequest on bi-stream: %v", err)
	}
	ackPayload, err := decodeGRPCPayload(ackFrame)
	if err != nil || ackPayload.Metadata.Type != "SetupAckRequest" {
		t.Fatalf("expected SetupAckRequest, got %q err=%v", ackPayload.Metadata.Type, err)
	}
	var ackBody map[string]any
	_ = json.Unmarshal(ackPayload.Body, &ackBody)
	if tbl, _ := ackBody["abilityTable"].(map[string]any); tbl["fuzzyWatch"] != true {
		t.Fatalf("expected fuzzyWatch=true in SetupAckRequest abilityTable, got %+v", ackBody)
	}

	// 3. ConfigFuzzyWatchRequest matching "public>>DEFAULT_GROUP>>app-*.yaml"
	fwt, fwb := doGRPCUnary(t, client, grpcPort, "ConfigFuzzyWatchRequest", headers, map[string]any{
		"groupKeyPattern": "public>>DEFAULT_GROUP>>app-*.yaml",
		"watchType":       "WATCH_TYPE_WATCH",
		"isInitializing":  true,
	})
	if fwt != "ConfigFuzzyWatchResponse" || fwb["resultCode"].(float64) != 200 {
		t.Fatalf("ConfigFuzzyWatchRequest failed: type=%s body=%+v", fwt, fwb)
	}

	// Expect ConfigFuzzyWatchSyncRequest containing app-initial.yaml+DEFAULT_GROUP
	syncFrame, err := readNextGRPCFrame(biResp.Body, "")
	if err != nil {
		t.Fatalf("expected ConfigFuzzyWatchSyncRequest: %v", err)
	}
	syncPayload, err := decodeGRPCPayload(syncFrame)
	if err != nil || syncPayload.Metadata.Type != "ConfigFuzzyWatchSyncRequest" {
		t.Fatalf("unexpected sync payload: %q err=%v", syncPayload.Metadata.Type, err)
	}
	if !bytes.Contains(syncPayload.Body, []byte("app-initial.yaml+DEFAULT_GROUP")) {
		t.Fatalf("expected app-initial.yaml in fuzzy sync payload, got %s", string(syncPayload.Body))
	}

	// Publish a newly matching config app-dynamic.yaml -> expect ConfigFuzzyWatchChangeNotifyRequest!
	doGRPCUnary(t, client, grpcPort, "ConfigPublishRequest", headers, map[string]any{
		"tenant":  "",
		"group":   "DEFAULT_GROUP",
		"dataId":  "app-dynamic.yaml",
		"content": "dynamic: true\n",
	})
	notifyFrame, err := readNextGRPCFrame(biResp.Body, "")
	if err != nil {
		t.Fatalf("expected ConfigFuzzyWatchChangeNotifyRequest: %v", err)
	}
	notifyPayload, err := decodeGRPCPayload(notifyFrame)
	if err != nil || notifyPayload.Metadata.Type != "ConfigFuzzyWatchChangeNotifyRequest" {
		t.Fatalf("unexpected fuzzy config notify: %q err=%v", notifyPayload.Metadata.Type, err)
	}
	if !bytes.Contains(notifyPayload.Body, []byte("app-dynamic.yaml+DEFAULT_GROUP")) ||
		!bytes.Contains(notifyPayload.Body, []byte("ADD_CONFIG")) {
		t.Fatalf("unexpected fuzzy config notify body: %s", string(notifyPayload.Body))
	}

	// 4. NamingFuzzyWatchRequest matching "public>>DEFAULT_GROUP>>svc-*"
	nft, nfb := doGRPCUnary(t, client, grpcPort, "NamingFuzzyWatchRequest", headers, map[string]any{
		"namespace":       "public",
		"groupKeyPattern": "public>>DEFAULT_GROUP>>svc-*",
		"watchType":       "WATCH_TYPE_WATCH",
		"isInitializing":  true,
	})
	if nft != "NamingFuzzyWatchResponse" || nfb["resultCode"].(float64) != 200 {
		t.Fatalf("NamingFuzzyWatchRequest failed: type=%s body=%+v", nft, nfb)
	}
	nsSyncFrame, err := readNextGRPCFrame(biResp.Body, "")
	if err != nil {
		t.Fatalf("expected NamingFuzzyWatchSyncRequest: %v", err)
	}
	nsSyncPayload, err := decodeGRPCPayload(nsSyncFrame)
	if err != nil || nsSyncPayload.Metadata.Type != "NamingFuzzyWatchSyncRequest" {
		t.Fatalf("unexpected naming fuzzy sync: %q err=%v", nsSyncPayload.Metadata.Type, err)
	}
	if !bytes.Contains(nsSyncPayload.Body, []byte("public>>DEFAULT_GROUP>>svc-initial")) {
		t.Fatalf("expected svc-initial in naming fuzzy sync, got %s", string(nsSyncPayload.Body))
	}

	// Register newly matching service svc-payment -> expect NamingFuzzyWatchChangeNotifyRequest!
	doGRPCUnary(t, client, grpcPort, "InstanceRequest", headers, map[string]any{
		"type":        "registerInstance",
		"namespace":   "public",
		"groupName":   "DEFAULT_GROUP",
		"serviceName": "svc-payment",
		"instance": map[string]any{
			"ip": "10.0.0.9", "port": 9090, "ephemeral": true,
		},
	})
	nsNotifyFrame, err := readNextGRPCFrame(biResp.Body, "")
	if err != nil {
		t.Fatalf("expected NamingFuzzyWatchChangeNotifyRequest: %v", err)
	}
	nsNotifyPayload, err := decodeGRPCPayload(nsNotifyFrame)
	if err != nil || nsNotifyPayload.Metadata.Type != "NamingFuzzyWatchChangeNotifyRequest" {
		t.Fatalf("unexpected naming fuzzy notify: %q err=%v", nsNotifyPayload.Metadata.Type, err)
	}
	if !bytes.Contains(nsNotifyPayload.Body, []byte("public>>DEFAULT_GROUP>>svc-payment")) {
		t.Fatalf("unexpected naming fuzzy notify body: %s", string(nsNotifyPayload.Body))
	}
}

func TestNacosHTTPCasMd5AcrossV1V2V3(t *testing.T) {
	_, baseURL, _ := startTestNacos(t, t.TempDir(), map[string]any{"grpc_port": -1})

	initial := "version: 1\n"
	seedResp, err := http.PostForm(baseURL+"/nacos/v3/admin/cs/config", url.Values{
		"namespaceId": {"prod"},
		"groupName":   {"DEFAULT_GROUP"},
		"dataId":      {"gateway.yaml"},
		"content":     {initial},
		"type":        {"yaml"},
	})
	if err != nil || seedResp.StatusCode != http.StatusOK {
		t.Fatalf("seed config failed: resp=%v err=%v", seedResp, err)
	}
	seedResp.Body.Close()

	staleMD5 := "00000000000000000000000000000000"
	curMD5 := md5Hex(initial)

	// 1. v3 form casMd5 conflict -> 409, header casMd5 conflict -> 409, valid casMd5 -> 200.
	resp, err := http.PostForm(baseURL+"/nacos/v3/admin/cs/config", url.Values{
		"namespaceId": {"prod"},
		"groupName":   {"DEFAULT_GROUP"},
		"dataId":      {"gateway.yaml"},
		"content":     {"version: stale\n"},
		"casMd5":      {staleMD5},
	})
	if err != nil {
		t.Fatalf("v3 stale casMd5 request failed: %v", err)
	}
	if resp.StatusCode != http.StatusConflict {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Fatalf("v3 stale casMd5 status = %d, want 409 (body=%s)", resp.StatusCode, string(body))
	}
	resp.Body.Close()

	v3HdrReq, _ := http.NewRequest(http.MethodPost, baseURL+"/nacos/v3/admin/cs/config", strings.NewReader(url.Values{
		"namespaceId": {"prod"},
		"groupName":   {"DEFAULT_GROUP"},
		"dataId":      {"gateway.yaml"},
		"content":     {"version: stale-hdr\n"},
	}.Encode()))
	v3HdrReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	v3HdrReq.Header.Set("casMd5", staleMD5)
	v3HdrResp, err := http.DefaultClient.Do(v3HdrReq)
	if err != nil {
		t.Fatalf("v3 header casMd5 request failed: %v", err)
	}
	if v3HdrResp.StatusCode != http.StatusConflict {
		v3HdrResp.Body.Close()
		t.Fatalf("v3 header casMd5 status = %d, want 409", v3HdrResp.StatusCode)
	}
	v3HdrResp.Body.Close()

	v2Content := "version: 2\n"
	okResp, err := http.PostForm(baseURL+"/nacos/v3/admin/cs/config", url.Values{
		"namespaceId": {"prod"},
		"groupName":   {"DEFAULT_GROUP"},
		"dataId":      {"gateway.yaml"},
		"content":     {v2Content},
		"casMd5":      {curMD5},
	})
	if err != nil || okResp.StatusCode != http.StatusOK {
		t.Fatalf("v3 valid casMd5 failed: resp=%v err=%v", okResp, err)
	}
	okResp.Body.Close()
	curMD5 = md5Hex(v2Content)

	// 2. v2 form casMd5 conflict -> 409, valid casMd5 -> 200.
	v2Bad, err := http.PostForm(baseURL+"/nacos/v2/cs/config", url.Values{
		"namespaceId": {"prod"},
		"group":       {"DEFAULT_GROUP"},
		"dataId":      {"gateway.yaml"},
		"content":     {"version: stale-v2\n"},
		"casMd5":      {staleMD5},
	})
	if err != nil || v2Bad.StatusCode != http.StatusConflict {
		t.Fatalf("v2 stale casMd5 status = %v err=%v, want 409", v2Bad, err)
	}
	v2Bad.Body.Close()

	v3Content := "version: 3\n"
	v2OK, err := http.PostForm(baseURL+"/nacos/v2/cs/config", url.Values{
		"namespaceId": {"prod"},
		"group":       {"DEFAULT_GROUP"},
		"dataId":      {"gateway.yaml"},
		"content":     {v3Content},
		"casMd5":      {curMD5},
	})
	if err != nil || v2OK.StatusCode != http.StatusOK {
		t.Fatalf("v2 valid casMd5 failed: resp=%v err=%v", v2OK, err)
	}
	v2OK.Body.Close()
	curMD5 = md5Hex(v3Content)

	// 3. v1 form casMd5 conflict -> 409, valid casMd5 -> 200.
	v1Bad, err := http.PostForm(baseURL+"/nacos/v1/cs/configs", url.Values{
		"tenant":  {"prod"},
		"group":   {"DEFAULT_GROUP"},
		"dataId":  {"gateway.yaml"},
		"content": {"version: stale-v1\n"},
		"casMd5":  {staleMD5},
	})
	if err != nil || v1Bad.StatusCode != http.StatusConflict {
		t.Fatalf("v1 stale casMd5 status = %v err=%v, want 409", v1Bad, err)
	}
	v1Bad.Body.Close()

	v4Content := "version: 4\n"
	v1OK, err := http.PostForm(baseURL+"/nacos/v1/cs/configs", url.Values{
		"tenant":  {"prod"},
		"group":   {"DEFAULT_GROUP"},
		"dataId":  {"gateway.yaml"},
		"content": {v4Content},
		"casMd5":  {curMD5},
	})
	if err != nil || v1OK.StatusCode != http.StatusOK {
		t.Fatalf("v1 valid casMd5 failed: resp=%v err=%v", v1OK, err)
	}
	v1OK.Body.Close()
}
