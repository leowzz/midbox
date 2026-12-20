package console

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/scenario"
)

const (
	maxRecentRuns  = 64
	maxProjectRuns = 8
)

type recentRun struct {
	generation string
	report     scenario.Report
}

type scenarioAPI struct {
	supervisor *core.Supervisor
	slots      chan struct{}
	mu         sync.Mutex
	history    []recentRun
	run        func(context.Context, scenario.Spec, scenario.Options) (scenario.Report, error)
}

func registerScenarios(mux *http.ServeMux, sup *core.Supervisor) {
	api := &scenarioAPI{supervisor: sup, slots: make(chan struct{}, 2), run: scenario.Run}
	mux.HandleFunc("GET /api/scenarios", api.list)
	mux.Handle("POST /api/scenarios", http.NewCrossOriginProtection().Handler(http.HandlerFunc(api.execute)))
}

// The checklist must also work in an empty development workspace. It has no
// access to runtime credentials, observations, captured requests or reports.
func homeReadiness(w http.ResponseWriter, r *http.Request) {
	if r.URL.RawQuery != "" {
		writeErr(w, http.StatusBadRequest, "unexpected query parameters")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"gates": scenario.HomeRequirements()})
}

// A namespace name can be reused. A stale tab may not submit work to the
// replacement workspace, and its old results must not reappear there.
func (a *scenarioAPI) scope(w http.ResponseWriter, r *http.Request) (string, string, bool) {
	w.Header().Set("Cache-Control", "no-store")
	query, err := url.ParseQuery(r.URL.RawQuery)
	names := query["project"]
	if err != nil || len(query) != 1 || len(names) != 1 || names[0] == "" {
		writeErr(w, http.StatusBadRequest, "specify exactly one project")
		return "", "", false
	}
	gen, ok := a.supervisor.ProjectGeneration(names[0])
	if !ok {
		writeErr(w, http.StatusNotFound, "project not found")
	}
	return names[0], gen, ok
}

func (a *scenarioAPI) recent(gen string) []scenario.Report {
	a.mu.Lock()
	defer a.mu.Unlock()
	reports := make([]scenario.Report, 0, maxProjectRuns)
	for i := len(a.history) - 1; i >= 0 && len(reports) < maxProjectRuns; i-- {
		if a.history[i].generation == gen {
			reports = append(reports, a.history[i].report)
		}
	}
	return reports
}

func (a *scenarioAPI) list(w http.ResponseWriter, r *http.Request) {
	project, gen, ok := a.scope(w, r)
	if !ok {
		return
	}
	// An open tab may outlive a namespace, even if its name still exists.
	// Let it revalidate that lifetime without transferring any run history.
	w.Header().Set("Midbox-Generation", gen)
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	spec := scenario.Default()
	plan, err := scenario.PlanFor(spec, "home")
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "cannot plan scenario")
		return
	}
	runs := a.recent(gen)
	if current, _ := a.supervisor.ProjectGeneration(project); current != gen {
		writeErr(w, http.StatusConflict, "project changed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"project": project, "generation": gen, "spec": spec, "plan": plan, "runs": runs})
}

type runRequest struct {
	Generation string        `json:"generation"`
	Strategy   string        `json:"strategy"`
	Spec       scenario.Spec `json:"spec"`
}

func (a *scenarioAPI) execute(w http.ResponseWriter, r *http.Request) {
	project, gen, ok := a.scope(w, r)
	if !ok {
		return
	}
	typ, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || typ != "application/json" {
		writeErr(w, http.StatusUnsupportedMediaType, "expected application/json")
		return
	}
	select {
	case a.slots <- struct{}{}:
		defer func() { <-a.slots }()
	default:
		w.Header().Set("Retry-After", "2")
		writeErr(w, http.StatusTooManyRequests, "scenario workers busy")
		return
	}
	rc := http.NewResponseController(w)
	if err := rc.SetReadDeadline(time.Now().Add(5 * time.Second)); err == nil {
		defer rc.SetReadDeadline(time.Time{})
	}
	var in runRequest
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, scenario.MaxBytes))
	if err != nil || json.Unmarshal(body, &in, json.RejectUnknownMembers(true)) != nil {
		writeErr(w, http.StatusBadRequest, "expected one bounded scenario request")
		return
	}
	if gen != in.Generation {
		writeErr(w, http.StatusConflict, "project changed; refresh before running")
		return
	}
	// Only the fixed, synthetic reference handler is exposed over HTTP. Never
	// pass workspace options, application code or native executables to it.
	if (in.Strategy != "always" && in.Strategy != "dedupe") || scenario.Fingerprint(in.Spec) != scenario.Fingerprint(scenario.Default()) {
		writeErr(w, http.StatusBadRequest, "expected the built-in synthetic scenario and a reference strategy")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	report, err := a.run(ctx, in.Spec, scenario.Options{Strategy: in.Strategy})
	if err != nil || ctx.Err() != nil {
		if errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			writeErr(w, http.StatusRequestTimeout, "scenario interrupted")
			return
		}
		writeErr(w, http.StatusServiceUnavailable, "isolated scenario failed to run")
		return
	}
	if current, _ := a.supervisor.ProjectGeneration(project); current != gen {
		writeErr(w, http.StatusConflict, "project changed; report discarded")
		return
	}
	a.mu.Lock()
	if len(a.history) == maxRecentRuns {
		a.history = append(a.history[:0], a.history[1:]...)
	}
	a.history = append(a.history, recentRun{gen, report})
	a.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"project": project, "generation": gen, "report": report})
}
