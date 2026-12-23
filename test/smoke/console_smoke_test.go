package smoke

import (
	"net/http"
	"os"
	"strings"
	"testing"
)

func TestSmokeConsole(t *testing.T) {
	env := startEnv(t)

	t.Run("control_plane/health_and_catalog", func(t *testing.T) {
		status, body := env.apiGet(t, "/api/health")
		if status != http.StatusOK || body["status"] != "ok" {
			t.Fatalf("GET /api/health unexpected: status=%d body=%+v", status, body)
		}

		status, cat := env.apiGet(t, "/api/catalog")
		if status != http.StatusOK {
			t.Fatalf("GET /api/catalog status=%d", status)
		}
		regList, ok := cat["registered"].([]any)
		if !ok || len(regList) != 16 {
			t.Fatalf("expected 16 registered middlewares, got %+v", cat["registered"])
		}
		seen := map[string]bool{}
		for _, item := range regList {
			m := item.(map[string]any)
			seen[m["type"].(string)] = true
		}
		for _, want := range []string{"es", "kafka", "livekit", "llmproxy", "mongo", "mqtt", "mysql", "nacos", "nats", "otlp", "postgres", "rabbitmq", "redis", "s3", "smtp", "webhook"} {
			if !seen[want] {
				t.Fatalf("missing middleware %q in catalog: %+v", want, seen)
			}
		}
		plannedList, ok := cat["planned"].([]any)
		if !ok {
			t.Fatalf("expected planned list in catalog, got %+v", cat["planned"])
		}
		for _, item := range plannedList {
			m := item.(map[string]any)
			typ, _ := m["type"].(string)
			if seen[typ] {
				t.Fatalf("registered middleware %q must not also appear in catalog.planned", typ)
			}
		}
	})

	t.Run("control_plane/overview", func(t *testing.T) {
		status, ov := env.apiGet(t, "/api/overview")
		if status != http.StatusOK {
			t.Fatalf("GET /api/overview status=%d", status)
		}
		if ov["active_project"] != "default" {
			t.Fatalf("expected active_project=default, got %v", ov["active_project"])
		}
		if int(ov["total_services"].(float64)) != 16 {
			t.Fatalf("expected total_services=16, got %v", ov["total_services"])
		}
		if !strings.HasPrefix(ov["data_dir"].(string), env.tempDir) {
			t.Fatalf("expected isolated data_dir under %s, got %v", env.tempDir, ov["data_dir"])
		}
	})

	t.Run("projects/create_activate_delete", func(t *testing.T) {
		status, created := env.apiPost(t, "/api/projects", map[string]any{
			"name":        "smoke-staging",
			"description": "Isolated staging workspace",
			"activate":    false,
		})
		if status != http.StatusCreated || created["name"] != "smoke-staging" {
			t.Fatalf("create project failed: status=%d body=%+v", status, created)
		}

		status, list := env.apiGet(t, "/api/projects")
		if status != http.StatusOK || list["active"] != "default" {
			t.Fatalf("list projects unexpected: status=%d body=%+v", status, list)
		}
		if len(list["projects"].([]any)) != 2 {
			t.Fatalf("expected 2 projects, got %+v", list["projects"])
		}

		status, act := env.apiPost(t, "/api/projects/smoke-staging/activate", nil)
		if status != http.StatusOK || act["active"] != "smoke-staging" {
			t.Fatalf("activate project failed: status=%d body=%+v", status, act)
		}

		// Update namespace description & remembered services via PUT /api/projects/{name}.
		status, updated := env.apiPut(t, "/api/projects/smoke-staging", map[string]any{
			"description":      "Updated staging namespace",
			"enabled_services": []string{"redis", "kafka"},
			"sync_running":     false,
		})
		if status != http.StatusOK || updated["status"] != "updated" {
			t.Fatalf("update project failed: status=%d body=%+v", status, updated)
		}

		_, ov := env.apiGet(t, "/api/overview")
		if ov["active_project"] != "smoke-staging" {
			t.Fatalf("overview active_project=%v want smoke-staging", ov["active_project"])
		}
		if nsCfg, ok := ov["namespace_config_path"].(string); !ok || !strings.HasSuffix(nsCfg, "smoke-staging.json") {
			t.Fatalf("expected namespace_config_path ending with smoke-staging.json, got %v", ov["namespace_config_path"])
		}

		// Default project cannot be deleted.
		status, _ = env.apiDelete(t, "/api/projects/default")
		if status != http.StatusBadRequest {
			t.Fatalf("expected 400 deleting default project, got %d", status)
		}

		// Delete created project; active workspace falls back to default.
		status, del := env.apiDelete(t, "/api/projects/smoke-staging?purge=true")
		if status != http.StatusOK || del["deleted"] != "smoke-staging" {
			t.Fatalf("delete project failed: status=%d body=%+v", status, del)
		}
		_, ovAfter := env.apiGet(t, "/api/overview")
		if ovAfter["active_project"] != "default" {
			t.Fatalf("expected fallback to default project, got %v", ovAfter["active_project"])
		}
	})

	t.Run("services/config_and_lifecycle", func(t *testing.T) {
		port := allocFreePort(t)
		env.ports["redis"] = port

		status, upd := env.apiPut(t, "/api/services/redis/config", map[string]any{
			"host": "127.0.0.1",
			"port": port,
			"options": map[string]any{
				"aof":       true,
				"fsync":     "no",
				"databases": 16,
			},
		})
		if status != http.StatusOK || upd["status"] != "updated" {
			t.Fatalf("update redis config failed: status=%d body=%+v", status, upd)
		}

		status, startRes := env.apiPost(t, "/api/services/redis/start", nil)
		if status != http.StatusOK || startRes["status"] != "running" {
			t.Fatalf("start redis failed: status=%d body=%+v", status, startRes)
		}

		_, ov := env.apiGet(t, "/api/overview")
		if int(ov["running_count"].(float64)) != 1 {
			t.Fatalf("expected running_count=1, got %v", ov["running_count"])
		}

		status, svcs := env.apiGet(t, "/api/services")
		if status != http.StatusOK {
			t.Fatalf("GET /api/services status=%d", status)
		}
		foundRunning := false
		for _, item := range svcs["services"].([]any) {
			m := item.(map[string]any)
			if m["meta"].(map[string]any)["type"] == "redis" {
				if m["state"] == "running" && int(m["port"].(float64)) == port {
					foundRunning = true
				}
			}
		}
		if !foundRunning {
			t.Fatalf("redis not listed as running on port %d", port)
		}

		env.restartService(t, "redis")
		env.stopService(t, "redis")

		_, ovStopped := env.apiGet(t, "/api/overview")
		if int(ovStopped["running_count"].(float64)) != 0 {
			t.Fatalf("expected running_count=0 after stop, got %v", ovStopped["running_count"])
		}
	})

	t.Run("services/start_all_and_stop_all", func(t *testing.T) {
		embeddedServices := []string{"es", "kafka", "llmproxy", "mongo", "mqtt", "nacos", "nats", "otlp", "rabbitmq", "redis", "s3", "smtp", "webhook"}
		allServices := []string{"es", "kafka", "livekit", "llmproxy", "mongo", "mqtt", "mysql", "nacos", "nats", "otlp", "postgres", "rabbitmq", "redis", "s3", "smtp", "webhook"}

		embeddedOnly := os.Getenv("MIDBOX_EMBEDDED_ONLY") == "1"
		targetServices := allServices
		if embeddedOnly {
			targetServices = embeddedServices
		}

		for _, svc := range targetServices {
			p := allocFreePort(t)
			env.ports[svc] = p
			body := map[string]any{
				"host": "127.0.0.1",
				"port": p,
			}
			switch svc {
			case "livekit":
				body["options"] = map[string]any{
					"rtc_tcp_port": allocFreePort(t),
					"rtc_udp_port": allocFreePort(t),
				}
			case "nacos":
				body["options"] = map[string]any{
					"grpc_port": allocFreePort(t),
				}
			case "otlp":
				body["options"] = map[string]any{
					"grpc_port": allocFreePort(t),
				}
			}
			status, _ := env.apiPut(t, "/api/services/"+svc+"/config", body)
			if status != http.StatusOK {
				t.Fatalf("assign free port for %s: status=%d", svc, status)
			}
		}

		startEndpoint := "/api/services/start-all"
		if embeddedOnly {
			status, updProj := env.apiPut(t, "/api/projects/default", map[string]any{
				"enabled_services": targetServices,
				"sync_running":     false,
			})
			if status != http.StatusOK {
				t.Fatalf("enable embedded services on default project: status=%d body=%+v", status, updProj)
			}
			startEndpoint = "/api/services/start-enabled"
		}
		status, startRes := env.apiPost(t, startEndpoint, nil)
		if status != http.StatusOK {
			t.Fatalf("%s status=%d body=%+v", startEndpoint, status, startRes)
		}
		if errs, _ := startRes["errors"].(map[string]any); len(errs) > 0 {
			t.Fatalf("%s had errors: %+v", startEndpoint, errs)
		}
		if started, _ := startRes["started"].([]any); len(started) != len(targetServices) {
			t.Fatalf("expected %d started services, got %+v", len(targetServices), startRes["started"])
		}
		_, ovRunning := env.apiGet(t, "/api/overview")
		if int(ovRunning["running_count"].(float64)) != len(targetServices) {
			t.Fatalf("expected running_count=%d after %s, got %v", len(targetServices), startEndpoint, ovRunning["running_count"])
		}

		status, stopAll := env.apiPost(t, "/api/services/stop-all", nil)
		if status != http.StatusOK {
			t.Fatalf("stop-all status=%d body=%+v", status, stopAll)
		}
		if stopped, _ := stopAll["stopped"].([]any); len(stopped) != len(targetServices) {
			t.Fatalf("expected %d stopped services, got %+v", len(targetServices), stopAll["stopped"])
		}
		_, ovStopped := env.apiGet(t, "/api/overview")
		if int(ovStopped["running_count"].(float64)) != 0 {
			t.Fatalf("expected running_count=0 after stop-all, got %v", ovStopped["running_count"])
		}
	})
}
