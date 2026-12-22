package main

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"text/tabwriter"
	"time"

	"github.com/leo/midbox/internal/core"
)

func runWorldSnapshotList(cf commonClientFlags, streams ioStreams) error {
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	res, err := api.ListWorldSnapshots(context.Background(), cf.resolveNS())
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}
	raw, err := json.Marshal(res)
	if err != nil {
		return runtimeError("%v", err)
	}
	var decoded struct {
		Project        string                   `json:"project"`
		ActiveSnapshot string                   `json:"active_snapshot"`
		Snapshots      []core.WorldSnapshotMeta `json:"snapshots"`
	}
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return runtimeError("decode world snapshot list: %v", err)
	}
	if len(decoded.Snapshots) == 0 {
		_, _ = fmt.Fprintf(streams.out, "(no world snapshots for namespace %s)\n", decoded.Project)
		return nil
	}
	tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAME\tACTIVE\tSERVICES\tDIRS\tSIZE\tCREATED\tDESCRIPTION")
	for _, s := range decoded.Snapshots {
		active := "-"
		if s.Active || (decoded.ActiveSnapshot != "" && s.Name == decoded.ActiveSnapshot) {
			active = "*"
		}
		created := "-"
		if !s.CreatedAt.IsZero() {
			created = s.CreatedAt.UTC().Format(time.RFC3339)
		}
		desc := s.Description
		if desc == "" {
			desc = "-"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%s\t%s\t%s\n",
			s.Name, active, len(s.Services), len(s.MountedDirs), formatHumanBytes(s.SizeBytes), created, desc)
	}
	return tw.Flush()
}

func runWorldSnapshotCreate(cf commonClientFlags, name, desc string, overwrite bool, streams ioStreams) error {
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	res, err := api.CreateWorldSnapshot(context.Background(), cf.resolveNS(), name, desc, overwrite)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}
	dur, _ := res["duration_ms"].(float64)
	_, _ = fmt.Fprintf(streams.out, "created world snapshot %s (%.2fms)\n", name, dur)
	return nil
}

func runWorldSnapshotApply(cf commonClientFlags, name string, streams ioStreams) error {
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	res, err := api.ApplyWorldSnapshot(context.Background(), cf.resolveNS(), name)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}
	dur, _ := res["duration_ms"].(float64)
	if backup, _ := res["backup_name"].(string); backup != "" {
		_, _ = fmt.Fprintf(streams.out, "applied world snapshot %s (backup=%s, %.2fms)\n", name, backup, dur)
		return nil
	}
	_, _ = fmt.Fprintf(streams.out, "applied world snapshot %s (%.2fms)\n", name, dur)
	return nil
}

func runWorldSnapshotDelete(cf commonClientFlags, name string, streams ioStreams) error {
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	res, err := api.DeleteWorldSnapshot(context.Background(), cf.resolveNS(), name)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}
	_, _ = fmt.Fprintf(streams.out, "deleted world snapshot %s\n", name)
	return nil
}

func runWorldSnapshotExport(cf commonClientFlags, name, outPath string, streams ioStreams) error {
	absOut, err := filepath.Abs(outPath)
	if err != nil {
		return runtimeError("resolve --out path: %v", err)
	}
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	res, err := api.ExportWorldSnapshot(context.Background(), cf.resolveNS(), name, absOut)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}
	var sz int64
	if f, ok := res["size_bytes"].(float64); ok {
		sz = int64(f)
	}
	_, _ = fmt.Fprintf(streams.out, "exported world snapshot %s -> %v (size=%s, sha256=%v)\n",
		name, res["archive_path"], formatHumanBytes(sz), res["sha256"])
	return nil
}

func runWorldSnapshotImport(cf commonClientFlags, fromPath, name string, overwrite bool, streams ioStreams) error {
	absFrom, err := filepath.Abs(fromPath)
	if err != nil {
		return runtimeError("resolve --from path: %v", err)
	}
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	res, err := api.ImportWorldSnapshot(context.Background(), cf.resolveNS(), absFrom, name, overwrite)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}
	snap, _ := res["snapshot"].(map[string]any)
	_, _ = fmt.Fprintf(streams.out, "imported world snapshot %v into namespace %v\n", snap["name"], res["project"])
	return nil
}
