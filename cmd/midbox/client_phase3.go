package main

import (
	"context"
	"net/http"
	"net/url"
)

func (c *apiClient) ExportWorldSnapshot(ctx context.Context, ns, name, outPath string) (map[string]any, error) {
	var out map[string]any
	err := c.doJSON(ctx, http.MethodPost, "/api/world/snapshots/"+url.PathEscape(name)+"/export", projectQuery(ns), map[string]any{
		"out_path": outPath,
	}, &out)
	return out, err
}

func (c *apiClient) ImportWorldSnapshot(ctx context.Context, ns, archivePath, name string, overwrite bool) (map[string]any, error) {
	var out map[string]any
	err := c.doJSON(ctx, http.MethodPost, "/api/world/snapshots/import", projectQuery(ns), map[string]any{
		"archive_path": archivePath,
		"name":         name,
		"overwrite":    overwrite,
	}, &out)
	return out, err
}

func (c *apiClient) DiffWorldState(ctx context.Context, ns, fromSnap, toSnap string) (map[string]any, error) {
	var out map[string]any
	err := c.doJSON(ctx, http.MethodPost, "/api/world/diff", projectQuery(ns), map[string]any{
		"from": fromSnap,
		"to":   toSnap,
	}, &out)
	return out, err
}

func (c *apiClient) ScanWorldCanaries(ctx context.Context, ns string, canaries []string, limit int) (map[string]any, error) {
	var out map[string]any
	err := c.doJSON(ctx, http.MethodPost, "/api/world/canaries", projectQuery(ns), map[string]any{
		"canaries": canaries,
		"limit":    limit,
	}, &out)
	return out, err
}
