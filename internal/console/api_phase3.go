package console

import (
	"encoding/json"
	"net/http"
)

func (s *Server) handleWorldDiff(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	var body struct {
		From string `json:"from"`
		To   string `json:"to"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	res, err := s.supervisor.DiffWorldState(r.Context(), project, body.From, body.To)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleWorldCanaries(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	var body struct {
		Canaries []string `json:"canaries"`
		Limit    int      `json:"limit"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	res, err := s.supervisor.ScanWorldCanaries(r.Context(), project, body.Canaries, body.Limit)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}
