package main

import (
	"context"
	"net/http"
	"net/url"
)

func (c *apiClient) ListWorldSnapshots(ctx context.Context, ns string) (map[string]any, error) {
	var out map[string]any
	err := c.doJSON(ctx, http.MethodGet, "/api/world/snapshots", projectQuery(ns), nil, &out)
	return out, err
}

func (c *apiClient) CreateWorldSnapshot(ctx context.Context, ns, name, desc string, overwrite bool) (map[string]any, error) {
	var out map[string]any
	body := map[string]any{
		"name":        name,
		"description": desc,
		"overwrite":   overwrite,
	}
	err := c.doJSON(ctx, http.MethodPost, "/api/world/snapshots", projectQuery(ns), body, &out)
	return out, err
}

func (c *apiClient) ApplyWorldSnapshot(ctx context.Context, ns, name string) (map[string]any, error) {
	var out map[string]any
	err := c.doJSON(ctx, http.MethodPost, "/api/world/snapshots/"+url.PathEscape(name)+"/apply", projectQuery(ns), nil, &out)
	return out, err
}

func (c *apiClient) DeleteWorldSnapshot(ctx context.Context, ns, name string) (map[string]any, error) {
	var out map[string]any
	err := c.doJSON(ctx, http.MethodDelete, "/api/world/snapshots/"+url.PathEscape(name), projectQuery(ns), nil, &out)
	return out, err
}

func (c *apiClient) ListProjectMounts(ctx context.Context, ns string) (map[string]any, error) {
	if ns == "" {
		ov, err := c.Overview(ctx)
		if err != nil {
			return nil, err
		}
		ns = ov.ActiveProject
	}
	var out map[string]any
	err := c.doJSON(ctx, http.MethodGet, "/api/projects/"+url.PathEscape(ns)+"/mounts", nil, nil, &out)
	return out, err
}

func (c *apiClient) SetProjectMount(ctx context.Context, ns, alias, dirPath string) (map[string]any, error) {
	if ns == "" {
		ov, err := c.Overview(ctx)
		if err != nil {
			return nil, err
		}
		ns = ov.ActiveProject
	}
	var out map[string]any
	body := map[string]any{"path": dirPath}
	err := c.doJSON(ctx, http.MethodPut, "/api/projects/"+url.PathEscape(ns)+"/mounts/"+url.PathEscape(alias), nil, body, &out)
	return out, err
}

func (c *apiClient) DeleteProjectMount(ctx context.Context, ns, alias string) (map[string]any, error) {
	if ns == "" {
		ov, err := c.Overview(ctx)
		if err != nil {
			return nil, err
		}
		ns = ov.ActiveProject
	}
	var out map[string]any
	err := c.doJSON(ctx, http.MethodDelete, "/api/projects/"+url.PathEscape(ns)+"/mounts/"+url.PathEscape(alias), nil, nil, &out)
	return out, err
}

func (c *apiClient) UpdateProjectEnabled(ctx context.Context, ns string, enabled []string, syncRunning bool) (map[string]any, error) {
	var out map[string]any
	body := map[string]any{
		"enabled_services": enabled,
		"sync_running":     syncRunning,
	}
	err := c.doJSON(ctx, http.MethodPut, "/api/projects/"+url.PathEscape(ns), nil, body, &out)
	return out, err
}
