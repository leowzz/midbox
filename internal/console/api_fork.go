package console

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/leo/midbox/internal/core"
)

func (s *Server) handleForkProject(w http.ResponseWriter, r *http.Request) {
	srcName := strings.TrimSpace(r.PathValue("name"))
	var body struct {
		Target      string `json:"target"`
		Snapshot    string `json:"snapshot"`
		Description string `json:"description"`
		Start       bool   `json:"start"`
		Activate    bool   `json:"activate"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	res, err := s.supervisor.ForkProject(r.Context(), core.ForkProjectRequest{
		Source:       srcName,
		Target:       strings.TrimSpace(body.Target),
		SnapshotName: strings.TrimSpace(body.Snapshot),
		Description:  strings.TrimSpace(body.Description),
		Start:        body.Start,
		Activate:     body.Activate,
	})
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, res)
}

func (s *Server) handleStartEnabledServices(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	started, errs, err := s.supervisor.StartEnabledServices(r.Context(), project)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "ok",
		"project": project,
		"started": started,
		"errors":  errs,
	})
}
