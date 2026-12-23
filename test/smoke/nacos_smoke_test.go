package smoke

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSmokeNacos(t *testing.T) {
	env := startEnv(t)
	addr := env.startService(t, "nacos", map[string]any{
		"persist":   true,
		"grpc_port": 0, // auto: HTTP port + 1000
	})
	baseURL := "http://" + addr

	t.Run("auth_and_namespaces_v1_v2", func(t *testing.T) {
		resp, err := env.httpClient.PostForm(baseURL+"/nacos/v1/auth/login", url.Values{
			"username": {"nacos"},
			"password": {"any-dev-password"},
		})
		if err != nil {
			t.Fatal(err)
		}
		var login map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&login)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || login["accessToken"] == "" {
			t.Fatalf("auth login failed: status=%d body=%+v", resp.StatusCode, login)
		}

		// Create custom namespace via HTTP v1
		nsResp, err := env.httpClient.PostForm(baseURL+"/nacos/v1/console/namespaces", url.Values{
			"customNamespaceId": {"staging"},
			"namespaceName":     {"staging"},
			"namespaceDesc":     {"Smoke staging namespace"},
		})
		if err != nil {
			t.Fatal(err)
		}
		_ = nsResp.Body.Close()
		if nsResp.StatusCode != http.StatusOK {
			t.Fatalf("create namespace failed: %d", nsResp.StatusCode)
		}

		// List namespaces via v2
		listResp, err := env.httpClient.Get(baseURL + "/nacos/v2/console/namespace/list")
		if err != nil {
			t.Fatal(err)
		}
		var v2List map[string]any
		_ = json.NewDecoder(listResp.Body).Decode(&v2List)
		_ = listResp.Body.Close()
		if listResp.StatusCode != http.StatusOK || int(v2List["code"].(float64)) != 0 {
			t.Fatalf("v2 namespace list failed: %+v", v2List)
		}
	})

	t.Run("configs_v1_v2_and_naming", func(t *testing.T) {
		// Publish config v1
		resp, err := env.httpClient.PostForm(baseURL+"/nacos/v1/cs/configs", url.Values{
			"tenant":  {"staging"},
			"group":   {"APP_GROUP"},
			"dataId":  {"service.yaml"},
			"type":    {"yaml"},
			"content": {"version: 1\nfeature: alpha\n"},
		})
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("v1 publish failed: %d", resp.StatusCode)
		}

		// Read via HTTP v2
		v2Resp, err := env.httpClient.Get(baseURL + "/nacos/v2/cs/config?namespaceId=staging&group=APP_GROUP&dataId=service.yaml")
		if err != nil {
			t.Fatal(err)
		}
		var v2Body map[string]any
		_ = json.NewDecoder(v2Resp.Body).Decode(&v2Body)
		_ = v2Resp.Body.Close()
		if v2Resp.StatusCode != http.StatusOK || v2Body["data"] != "version: 1\nfeature: alpha\n" {
			t.Fatalf("v2 get config unexpected: %+v", v2Body)
		}

		// Register a persistent naming instance via HTTP v1
		regResp, err := env.httpClient.PostForm(baseURL+"/nacos/v1/ns/instance", url.Values{
			"namespaceId": {"staging"},
			"groupName":   {"APP_GROUP"},
			"serviceName": {"billing-svc"},
			"ip":          {"10.10.0.1"},
			"port":        {"8090"},
			"ephemeral":   {"false"},
			"metadata":    {`{"env":"staging"}`},
		})
		if err != nil {
			t.Fatal(err)
		}
		_ = regResp.Body.Close()
		if regResp.StatusCode != http.StatusOK {
			t.Fatalf("register instance failed: %d", regResp.StatusCode)
		}

		// Query naming instance list
		qResp, err := env.httpClient.Get(baseURL + "/nacos/v1/ns/instance/list?namespaceId=staging&groupName=APP_GROUP&serviceName=billing-svc&healthyOnly=true")
		if err != nil {
			t.Fatal(err)
		}
		var si map[string]any
		_ = json.NewDecoder(qResp.Body).Decode(&si)
		_ = qResp.Body.Close()
		hosts, _ := si["hosts"].([]any)
		if len(hosts) != 1 {
			t.Fatalf("expected 1 healthy instance, got %+v", si)
		}
	})

	t.Run("world_snapshot_diff_canary_fork_rollback_and_export", func(t *testing.T) {
		// 1. Capture baseline global world snapshot w1 (with staging/APP_GROUP/service.yaml = version 1)
		status, created := env.apiPost(t, "/api/world/snapshots", map[string]any{
			"name":        "w1",
			"description": "baseline with nacos configs",
		})
		if status != http.StatusCreated {
			t.Fatalf("create world snapshot failed (%d): %+v", status, created)
		}
		snapObj := created["snapshot"].(map[string]any)
		svcsObj := snapObj["services"].(map[string]any)
		if _, ok := svcsObj["nacos"]; !ok {
			t.Fatalf("expected nacos in world snapshot services, got %+v", svcsObj)
		}

		// 2. Mutate existing config + add a new config with a canary secret
		env.inspect(t, "nacos", "config.publish", map[string]any{
			"namespace": "staging",
			"group":     "APP_GROUP",
			"data_id":   "service.yaml",
			"type":      "yaml",
			"content":   "version: 2\nfeature: beta\n",
		})
		env.inspect(t, "nacos", "config.publish", map[string]any{
			"namespace": "",
			"group":     "DEFAULT_GROUP",
			"data_id":   "leaked.yaml",
			"type":      "yaml",
			"content":   "secret: MIDBOX_NACOS_CANARY_42\n",
		})

		// 3. DiffWorldState(w1 -> active) must pinpoint exact modified & added Nacos config keys
		status, diffRes := env.apiPost(t, "/api/world/diff", map[string]any{
			"from": "w1",
			"to":   "active",
		})
		if status != http.StatusOK || diffRes["changed"] != true {
			t.Fatalf("world diff unexpected: status=%d body=%+v", status, diffRes)
		}
		diffSvcs, _ := diffRes["services"].(map[string]any)
		nacosDiff, ok := diffSvcs["nacos"].(map[string]any)
		if !ok || nacosDiff["changed"] != true {
			t.Fatalf("expected nacos diff entry, got %+v", diffSvcs)
		}
		addedRaw, _ := json.Marshal(nacosDiff["added_keys"])
		modRaw, _ := json.Marshal(nacosDiff["modified_keys"])
		if !strings.Contains(string(addedRaw), "config:public/DEFAULT_GROUP/leaked.yaml") {
			t.Fatalf("expected leaked.yaml in added_keys, got %s", addedRaw)
		}
		if !strings.Contains(string(modRaw), "config:staging/APP_GROUP/service.yaml") {
			t.Fatalf("expected service.yaml in modified_keys, got %s", modRaw)
		}

		// 4. World canary scan must detect the canary inside Nacos config
		status, canaryRes := env.apiPost(t, "/api/world/canaries", map[string]any{
			"canaries": []string{"MIDBOX_NACOS_CANARY_42"},
		})
		if status != http.StatusOK || canaryRes["clean"] != false || int(canaryRes["total_hits"].(float64)) < 1 {
			t.Fatalf("expected canary hit in nacos, got status=%d body=%+v", status, canaryRes)
		}

		// 5. Fork namespace from world snapshot w1 -> forked slot must see v1 and NOT leaked.yaml!
		status, forkRes := env.apiPost(t, "/api/projects/default/fork", map[string]any{
			"target":   "nacos-slot",
			"snapshot": "w1",
			"start":    true,
			"activate": false,
		})
		if status != http.StatusCreated {
			t.Fatalf("fork from w1 failed (%d): %+v", status, forkRes)
		}
		forkPorts := forkRes["ports"].(map[string]any)
		forkPort := int(forkPorts["nacos"].(float64))
		waitTCPReady(t, "127.0.0.1:"+itoa(forkPort))
		fResp, err := env.httpClient.Get("http://127.0.0.1:" + itoa(forkPort) + "/nacos/v1/cs/configs?tenant=staging&group=APP_GROUP&dataId=service.yaml")
		if err != nil {
			t.Fatal(err)
		}
		fBody, _ := io.ReadAll(fResp.Body)
		_ = fResp.Body.Close()
		if string(fBody) != "version: 1\nfeature: alpha\n" {
			t.Fatalf("forked namespace expected v1 config, got %q", string(fBody))
		}

		// 6. Export w1 to portable tar.gz archive and import as w1-copy
		archivePath := filepath.Join(t.TempDir(), "nacos-world.tar.gz")
		status, expRes := env.apiPost(t, "/api/world/snapshots/w1/export", map[string]any{
			"out_path": archivePath,
		})
		if status != http.StatusOK {
			t.Fatalf("export world snapshot failed (%d): %+v", status, expRes)
		}
		if _, err := os.Stat(archivePath); err != nil {
			t.Fatalf("archive not created: %v", err)
		}
		status, impRes := env.apiPost(t, "/api/world/snapshots/import", map[string]any{
			"archive_path": archivePath,
			"name":         "w1-imported",
			"overwrite":    true,
		})
		if status != http.StatusCreated {
			t.Fatalf("import world snapshot failed (%d): %+v", status, impRes)
		}

		// 7. Apply world snapshot w1 -> Nacos rolls back to v1 and removes leaked.yaml!
		status, appRes := env.apiPost(t, "/api/world/snapshots/w1/apply", nil)
		if status != http.StatusOK {
			t.Fatalf("apply world snapshot w1 failed (%d): %+v", status, appRes)
		}
		waitTCPReady(t, addr)

		r1, err := env.httpClient.Get(baseURL + "/nacos/v1/cs/configs?tenant=staging&group=APP_GROUP&dataId=service.yaml")
		if err != nil {
			t.Fatal(err)
		}
		b1, _ := io.ReadAll(r1.Body)
		_ = r1.Body.Close()
		if string(b1) != "version: 1\nfeature: alpha\n" {
			t.Fatalf("after apply w1 expected v1 config, got %q", string(b1))
		}
		rLeak, err := env.httpClient.Get(baseURL + "/nacos/v1/cs/configs?group=DEFAULT_GROUP&dataId=leaked.yaml")
		if err != nil {
			t.Fatal(err)
		}
		_ = rLeak.Body.Close()
		if rLeak.StatusCode != http.StatusNotFound {
			t.Fatalf("expected leaked.yaml gone after rollback to w1, got status %d", rLeak.StatusCode)
		}

		// 8. Apply _last -> recovers v2!
		status, lastRes := env.apiPost(t, "/api/world/snapshots/_last/apply", nil)
		if status != http.StatusOK {
			t.Fatalf("apply _last failed (%d): %+v", status, lastRes)
		}
		waitTCPReady(t, addr)
		r2, err := env.httpClient.Get(baseURL + "/nacos/v1/cs/configs?tenant=staging&group=APP_GROUP&dataId=service.yaml")
		if err != nil {
			t.Fatal(err)
		}
		b2, _ := io.ReadAll(r2.Body)
		_ = r2.Body.Close()
		if string(b2) != "version: 2\nfeature: beta\n" {
			t.Fatalf("after apply _last expected v2 config, got %q", string(b2))
		}

		// Clean up forked namespace
		_, _ = env.apiDelete(t, "/api/projects/nacos-slot?purge=true")
	})

	t.Run("nacos_v3_client_and_admin_api", func(t *testing.T) {
		// Publish via Nacos 3.x Admin API (JSON body)
		pubResp, err := env.httpClient.Post(
			baseURL+"/nacos/v3/admin/cs/config",
			"application/json",
			strings.NewReader(`{"namespaceId":"staging","groupName":"V3_GROUP","dataId":"v3.yaml","type":"yaml","content":"nacos: 3\n"}`),
		)
		if err != nil {
			t.Fatal(err)
		}
		_ = pubResp.Body.Close()
		if pubResp.StatusCode != http.StatusOK {
			t.Fatalf("v3 admin publish failed: %d", pubResp.StatusCode)
		}

		// Read via Nacos 3.x Client API (/v3/client/cs/config)
		getResp, err := env.httpClient.Get(baseURL + "/nacos/v3/client/cs/config?namespaceId=staging&groupName=V3_GROUP&dataId=v3.yaml")
		if err != nil {
			t.Fatal(err)
		}
		var getBody map[string]any
		_ = json.NewDecoder(getResp.Body).Decode(&getBody)
		_ = getResp.Body.Close()
		data, _ := getBody["data"].(map[string]any)
		if getResp.StatusCode != http.StatusOK || data["content"] != "nacos: 3\n" || data["contentType"] != "YAML" {
			t.Fatalf("v3 client config get unexpected: %+v", getBody)
		}

		// Register & query via Nacos 3.x Client Naming API
		regResp, err := env.httpClient.Post(
			baseURL+"/nacos/v3/client/ns/instance",
			"application/json",
			strings.NewReader(`{"namespaceId":"staging","groupName":"V3_GROUP","serviceName":"v3-svc","ip":"10.30.0.1","port":8080,"ephemeral":false}`),
		)
		if err != nil {
			t.Fatal(err)
		}
		_ = regResp.Body.Close()
		if regResp.StatusCode != http.StatusOK {
			t.Fatalf("v3 client register instance failed: %d", regResp.StatusCode)
		}
		listResp, err := env.httpClient.Get(baseURL + "/nacos/v3/client/ns/instance/list?namespaceId=staging&groupName=V3_GROUP&serviceName=v3-svc")
		if err != nil {
			t.Fatal(err)
		}
		var listBody map[string]any
		_ = json.NewDecoder(listResp.Body).Decode(&listBody)
		_ = listResp.Body.Close()
		hosts := listBody["data"].(map[string]any)["hosts"].([]any)
		if len(hosts) != 1 {
			t.Fatalf("v3 client instance list unexpected: %+v", listBody)
		}
	})

	t.Run("inspector_seed_and_overview", func(t *testing.T) {
		seed := env.inspect(t, "nacos", "seed_demo", nil)
		if seed["seeded"] != true {
			t.Fatalf("seed_demo failed: %+v", seed)
		}
		ov := env.inspect(t, "nacos", "overview", nil)
		if int(ov["configs_count"].(float64)) < 4 || int(ov["grpc_port"].(float64)) <= 0 {
			t.Fatalf("unexpected overview after seed: %+v", ov)
		}
	})
}

func itoa(n int) string {
	return url.QueryEscape(strings.TrimSpace(json.Number(string(mustIntBytes(n))).String()))
}

func mustIntBytes(n int) []byte {
	b, _ := json.Marshal(n)
	return b
}
