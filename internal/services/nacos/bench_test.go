package nacos

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/leo/midbox/internal/core"
)

func BenchmarkStoreGetConfig(b *testing.B) {
	store, err := OpenStore(b.TempDir(), false, DefaultMaxHistoryPerCfg, DefaultHeartbeatTimeout, DefaultIPDeleteTimeout, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	if _, err := store.PublishConfig(PublishConfigInput{
		Tenant:  "public",
		Group:   "DEFAULT_GROUP",
		DataID:  "app.yaml",
		Content: "server:\n  port: 8080\nfeature:\n  flag: true\n",
		Type:    "yaml",
	}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := store.GetConfig("public", "DEFAULT_GROUP", "app.yaml"); !ok {
			b.Fatal("expected config hit")
		}
	}
}

func BenchmarkStorePublishConfigMemory(b *testing.B) {
	store, err := OpenStore(b.TempDir(), false, DefaultMaxHistoryPerCfg, DefaultHeartbeatTimeout, DefaultIPDeleteTimeout, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	in := PublishConfigInput{
		Tenant:  "public",
		Group:   "DEFAULT_GROUP",
		DataID:  "app.yaml",
		Content: "server:\n  port: 8080\nfeature:\n  flag: true\n",
		Type:    "yaml",
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := store.PublishConfig(in); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFuzzyConfigKeyMatch(b *testing.B) {
	key := ConfigKey{
		Tenant: "prod",
		Group:  "ORDER_GROUP",
		DataID: "order-service.yaml",
	}
	pattern := "prod>>ORDER_*>>order-*.yaml"

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !matchFuzzyConfigKey(pattern, key) {
			b.Fatal("expected fuzzy pattern match")
		}
	}
}

func BenchmarkHTTPv3ConfigGet(b *testing.B) {
	store, err := OpenStore(b.TempDir(), false, DefaultMaxHistoryPerCfg, DefaultHeartbeatTimeout, DefaultIPDeleteTimeout, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	if _, err := store.PublishConfig(PublishConfigInput{
		Tenant:  "public",
		Group:   "DEFAULT_GROUP",
		DataID:  "app.yaml",
		Content: "server:\n  port: 8080\n",
		Type:    "yaml",
	}); err != nil {
		b.Fatal(err)
	}

	h := newHTTPHandler(store, nil, nil, nil)
	reqURL := "/nacos/v3/client/cs/config?namespaceId=public&groupName=DEFAULT_GROUP&dataId=app.yaml"

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, reqURL, nil)
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			b.Fatalf("v3 config get failed: %d", w.Code)
		}
	}
}

func BenchmarkHTTPv3ConfigGetTCP(b *testing.B) {
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: b.TempDir(),
		Options: map[string]any{
			"persist":   false,
			"grpc_port": -1,
		},
	}); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = svc.Stop(context.Background()) })

	if _, err := svc.Inspect(context.Background(), "config.publish", map[string]any{
		"namespace": "public",
		"group":     "DEFAULT_GROUP",
		"data_id":   "app.yaml",
		"content":   "server:\n  port: 8080\n",
		"type":      "yaml",
	}); err != nil {
		b.Fatal(err)
	}

	endpoint := "http://" + svc.listener.Addr().String() + "/nacos/v3/client/cs/config?namespaceId=public&groupName=DEFAULT_GROUP&dataId=app.yaml"
	client := &http.Client{}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := client.Get(endpoint)
		if err != nil {
			b.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			b.Fatalf("tcp v3 config get failed: %d", resp.StatusCode)
		}
	}
}
