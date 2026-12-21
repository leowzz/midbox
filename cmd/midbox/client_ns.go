package main

import (
	"context"
	"net/http"
	"net/url"
)

func (c *apiClient) CreateProjectWithOptions(ctx context.Context, name, desc string, enabled []string, activate, start bool) (map[string]any, error) {
	var out map[string]any
	body := map[string]any{
		"name":             name,
		"description":      desc,
		"activate":         activate,
		"start":            start,
		"enabled_services": enabled,
	}
	err := c.doJSON(ctx, http.MethodPost, "/api/projects", nil, body, &out)
	return out, err
}

func (c *apiClient) ForkProject(ctx context.Context, src, dst, snapshotName, desc string, start, activate bool) (map[string]any, error) {
	var out map[string]any
	body := map[string]any{
		"target":      dst,
		"snapshot":    snapshotName,
		"description": desc,
		"start":       start,
		"activate":    activate,
	}
	err := c.doJSON(ctx, http.MethodPost, "/api/projects/"+url.PathEscape(src)+"/fork", nil, body, &out)
	return out, err
}

func (c *apiClient) StartEnabled(ctx context.Context, ns string) (map[string]any, error) {
	var out map[string]any
	err := c.doJSON(ctx, http.MethodPost, "/api/services/start-enabled", projectQuery(ns), nil, &out)
	return out, err
}
