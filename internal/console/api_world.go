package console

import (
	"encoding/json"
	"net/http"
	"strings"
)

func (s *Server) handleListWorldSnapshots(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	snaps, active, err := s.supervisor.ListWorldSnapshots(project)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"project":         project,
		"active_snapshot": active,
		"snapshots":       snaps,
	})
}

func (s *Server) handleCreateWorldSnapshot(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	var body struct {
		Name        string `json:"name"`
		Description string `json:"description"`
		Overwrite   bool   `json:"overwrite"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	meta, durationMs, err := s.supervisor.CreateWorldSnapshot(r.Context(), project, body.Name, body.Description, body.Overwrite)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"snapshot":    meta,
		"duration_ms": durationMs,
	})
}

func (s *Server) handleApplyWorldSnapshot(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	name := strings.TrimSpace(r.PathValue("name"))
	meta, backupName, durationMs, err := s.supervisor.ApplyWorldSnapshot(r.Context(), project, name)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"snapshot":        meta,
		"active_snapshot": name,
		"backup_name":     backupName,
		"duration_ms":     durationMs,
	})
}

func (s *Server) handleDeleteWorldSnapshot(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	name := strings.TrimSpace(r.PathValue("name"))
	if err := s.supervisor.DeleteWorldSnapshot(project, name); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"deleted": name,
		"project": project,
	})
}

func (s *Server) handleListProjectMounts(w http.ResponseWriter, r *http.Request) {
	project := strings.TrimSpace(r.PathValue("name"))
	mounts, err := s.supervisor.ListProjectMounts(project)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"project":      project,
		"mounted_dirs": mounts,
	})
}

func (s *Server) handleSetProjectMount(w http.ResponseWriter, r *http.Request) {
	project := strings.TrimSpace(r.PathValue("name"))
	alias := strings.TrimSpace(r.PathValue("alias"))
	var body struct {
		Path string `json:"path"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	absPath, err := s.supervisor.SetProjectMount(project, alias, body.Path)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"project": project,
		"alias":   alias,
		"path":    absPath,
	})
}

func (s *Server) handleDeleteProjectMount(w http.ResponseWriter, r *http.Request) {
	project := strings.TrimSpace(r.PathValue("name"))
	alias := strings.TrimSpace(r.PathValue("alias"))
	if err := s.supervisor.RemoveProjectMount(project, alias); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"project": project,
		"deleted": alias,
	})
}

func (s *Server) handleExportWorldSnapshot(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	name := strings.TrimSpace(r.PathValue("name"))
	var body struct {
		OutPath string `json:"out_path"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	manifest, err := s.supervisor.ExportWorldSnapshot(r.Context(), project, name, body.OutPath)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, manifest)
}

func (s *Server) handleImportWorldSnapshot(w http.ResponseWriter, r *http.Request) {
	project := s.resolveProject(r)
	var body struct {
		ArchivePath string `json:"archive_path"`
		Name        string `json:"name"`
		Overwrite   bool   `json:"overwrite"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json body")
		return
	}
	meta, err := s.supervisor.ImportWorldSnapshot(r.Context(), project, body.ArchivePath, body.Name, body.Overwrite)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"snapshot": meta,
		"project":  project,
	})
}
