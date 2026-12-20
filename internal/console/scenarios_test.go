package console

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/leo/midbox/internal/config"
	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/scenario"
)

func fixtureServer(t *testing.T) (*core.Supervisor, http.Handler) {
	t.Helper()
	cfg, err := config.Load(filepath.Join(t.TempDir(), "midbox.json"))
	if err != nil {
		t.Fatal(err)
	}
	sup := core.NewSupervisor(cfg, core.NewRegistry(), nil, "test")
	t.Cleanup(func() { sup.Shutdown(context.Background()) })
	if err = sup.CreateProject("other", ""); err != nil {
		t.Fatal(err)
	}
	return sup, NewServer("", sup).httpServer.Handler
}

func request(t *testing.T, h http.Handler, path string, body any, origin string) *httptest.ResponseRecorder {
	t.Helper()
	var rd io.Reader
	method := "GET"
	if body != nil {
		method = "POST"
		if raw, ok := body.(string); ok {
			rd = strings.NewReader(raw)
		} else {
			b, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			rd = bytes.NewReader(b)
		}
	}
	req := httptest.NewRequest(method, path, rd)
	req.Header.Set("Content-Type", "application/json")
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestScenarioConsole(t *testing.T) {
	sup, h := fixtureServer(t)
	const path = "/api/scenarios?project=other"
	var list struct {
		Generation string
		Project    string
		Runs       []scenario.Report
		Spec       scenario.Spec
	}
	index := request(t, h, path, nil, "")
	if index.Code != 200 || json.Unmarshal(index.Body.Bytes(), &list) != nil || list.Project != "other" || list.Generation == "" || len(list.Runs) != 0 {
		t.Fatal(index.Body)
	}
	if index.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatal("scenarios must be same-origin")
	}
	in := runRequest{list.Generation, "always", list.Spec}
	head := httptest.NewRecorder()
	h.ServeHTTP(head, httptest.NewRequest("HEAD", path, nil))
	if head.Code != 200 || head.Header().Get("Midbox-Generation") != list.Generation || head.Body.Len() != 0 {
		t.Fatal("expected a generation probe without evidence")
	}
	b, _ := json.Marshal(in)
	ambiguous := strings.Replace(string(b), `"strategy":`, `"strategy":"dedupe","strategy":`, 1)
	if r := request(t, h, path, ambiguous, ""); r.Code != http.StatusBadRequest {
		t.Fatal("duplicate property accepted")
	}
	for _, bad := range []string{"/api/scenarios", path + "&project=default", path + "&url=foo", path + "&bad=%3", "/api/scenarios?project=gone"} {
		if r := request(t, h, bad, in, ""); r.Code < 400 {
			t.Fatal("invalid scope accepted", bad)
		}
	}
	if r := request(t, h, path, in, "https://foreign.invalid"); r.Code != 403 {
		t.Fatal("foreign request", r.Code)
	}
	for _, bad := range []any{runRequest{"stale", "always", list.Spec}, runRequest{list.Generation, "custom", list.Spec}, strings.Repeat(" ", scenario.MaxBytes+1) + "{}", `{"url":"http://example.invalid"}`} {
		if r := request(t, h, path, bad, ""); r.Code < 400 {
			t.Fatal("invalid request accepted")
		}
	}
	for _, strategy := range []string{"always", "dedupe"} {
		in.Strategy = strategy
		rec := request(t, h, path, in, "http://example.com")
		var result struct{ Report scenario.Report }
		if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &result) != nil {
			t.Fatal(rec.Code, rec.Body)
		}
		if err := scenario.ValidateReport(result.Report); err != nil {
			t.Fatal(err)
		}
		if result.Report.Passed != (strategy == "dedupe") {
			t.Fatal(result)
		}
	}
	if err := json.Unmarshal(request(t, h, path, nil, "").Body.Bytes(), &list); err != nil || len(list.Runs) != 2 || !list.Runs[0].Passed {
		t.Fatal("missing comparison", err)
	}
	if sup.ConfigSnapshot().ActiveProject != "default" {
		t.Fatal("changed active project")
	}
	if r := request(t, h, "/api/scenarios?project=default", nil, ""); !strings.Contains(r.Body.String(), `"runs":[]`) {
		t.Fatal("wrong namespace")
	}
	if err := sup.DeleteProject(context.Background(), "other", false); err != nil {
		t.Fatal(err)
	}
	if err := sup.CreateProject("other", ""); err != nil {
		t.Fatal(err)
	}
	if r := request(t, h, path, in, ""); r.Code != 409 {
		t.Fatal("old tab accepted")
	}
	if err := json.Unmarshal(request(t, h, path, nil, "").Body.Bytes(), &list); err != nil || len(list.Runs) != 0 || list.Generation == in.Generation {
		t.Fatal("stale history")
	}
}

func TestStopAllConfirmation(t *testing.T) {
	_, h := fixtureServer(t)
	var snapshot struct {
		Revision string `json:"stop_revision"`
	}
	res := request(t, h, "/api/services?project=default", nil, "")
	if err := json.Unmarshal(res.Body.Bytes(), &snapshot); err != nil || snapshot.Revision == "" {
		t.Fatal(err, res.Body.String())
	}
	var other struct {
		Revision string `json:"stop_revision"`
	}
	res = request(t, h, "/api/services?project=other", nil, "")
	if err := json.Unmarshal(res.Body.Bytes(), &other); err != nil || other.Revision == "" {
		t.Fatal(err, res.Body.String())
	}
	for _, tc := range []struct {
		project, revision string
		code              int
	}{
		{"default", snapshot.Revision, http.StatusOK},
		{"other", snapshot.Revision, http.StatusConflict},
		{"other", other.Revision, http.StatusConflict},
		{"default", "stale", http.StatusConflict},
		{"default", "", http.StatusBadRequest},
	} {
		req := httptest.NewRequest("POST", "/api/services/stop-all?project="+tc.project, nil)
		req.Header.Set("Midbox-Stop-Revision", tc.revision)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.code {
			t.Error(tc.project, w.Code, w.Body.String())
		}
	}
	if r := request(t, h, "/api/services/stop-all?project=other", "{}", ""); r.Code != http.StatusOK {
		t.Fatal("legacy client", r.Code)
	}
}

func TestRunBoundAndGenerationChange(t *testing.T) {
	sup, _ := fixtureServer(t)
	gen, _ := sup.ProjectGeneration("other")
	api := &scenarioAPI{supervisor: sup, slots: make(chan struct{}, 1)}
	started, release := make(chan struct{}), make(chan struct{})
	api.run = func(context.Context, scenario.Spec, scenario.Options) (scenario.Report, error) {
		close(started)
		<-release
		return scenario.Report{}, nil
	}
	path := "/api/scenarios?project=other"
	body, _ := json.Marshal(runRequest{gen, "dedupe", scenario.Default()})
	invoke := func() int {
		r := httptest.NewRequest("POST", path, bytes.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		api.execute(w, r)
		return w.Code
	}
	done := make(chan int, 1)
	go func() { done <- invoke() }()
	<-started
	if code := invoke(); code != 429 {
		t.Errorf("expected busy, got %d", code)
	}
	if err := sup.DeleteProject(context.Background(), "other", false); err != nil {
		t.Error(err)
	}
	if err := sup.CreateProject("other", ""); err != nil {
		t.Error(err)
	}
	close(release)
	if code := <-done; code != 409 || len(api.history) > 0 {
		t.Fatal("late results retained", code)
	}
}

func TestMountedConsoleIndex(t *testing.T) {
	const index = `<meta name="midbox-base" content=""><script src="/assets/app.js"></script><link href="/favicon.svg">`
	fsys := fstest.MapFS{"index.html": &fstest.MapFile{Data: []byte(index)}, "assets/app.js": &fstest.MapFile{Data: []byte("fetch('/api/projects')")}}
	h := spaHandler(fsys, false)
	for _, test := range []struct{ path, prefix, contains string }{
		{"/", "", index}, {"/", "/tools/box/", `src="/tools/box/assets/app.js"`},
		{"/services/webhook/examples/notification-retry?project=other", "/box", `content="/box"`},
		{"/scenarios?project=other", "/box", `content="/box"`},
		{"/dashboard", "/box", `href="/box/favicon.svg"`},
		{"/assets/app.js", "/box", "fetch('/api/projects')"},
		{"/", "//other.invalid", index}, {"/", "/a/../b", index}, {"/", `/a" onclick="x`, index},
	} {
		r := httptest.NewRequest("GET", test.path, nil)
		r.Header.Set("X-Forwarded-Prefix", test.prefix)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		if rec.Code != 200 || !strings.Contains(rec.Body.String(), test.contains) {
			t.Errorf("%+v got %s", test, rec.Body)
		}
	}
}

func TestHomeReadinessIsPolicyOnly(t *testing.T) {
	_, h := fixtureServer(t)
	const path = "/api/home/readiness"
	r := request(t, h, path, nil, "https://example.org")
	if r.Code != http.StatusOK || r.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatal(r.Code, r.Header())
	}
	var fields map[string]json.RawMessage
	var gates []scenario.Gate
	if json.Unmarshal(r.Body.Bytes(), &fields) != nil || len(fields) != 1 ||
		json.Unmarshal(fields["gates"], &gates) != nil || len(gates) != 4 {
		t.Fatal(r.Body.String())
	}
	for i, key := range []string{"telemetry", "cache", "callback", "data"} {
		if gates[i].Service != key || len(gates[i].Required) == 0 || (gates[i].Status == "blocked") != (i >= 2) {
			t.Fatal(gates[i])
		}
	}
	if request(t, h, path+"?project=other", nil, "").Code != http.StatusBadRequest ||
		request(t, h, path, "{}", "").Code < 400 {
		t.Fatal("policy must be read-only and independent of the active workspace")
	}
}
