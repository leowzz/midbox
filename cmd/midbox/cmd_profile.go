package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/profile"
)

func discoverDefaultManifestPath() string {
	return profile.DiscoverManifest(currentWorkDir())
}

func cmdApply(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("apply", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	manifestFlag := fs.String("manifest", "", "Path to midbox.yaml / midbox.yml / midbox.profile.json (auto-discovered if omitted)")
	profileFlag := fs.String("profile", "", "Profile name to apply from the manifest")
	skipInit := fs.Bool("skip-init", false, "Skip running init commands and automatic snapshot capture")
	waitDur := fs.Duration("wait", 30*time.Second, "Wait timeout for enabled services to reach running state")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox apply [--manifest <path>] [--profile <name>] [--ns <name>] [--skip-init] [--wait 30s] [--json]

Declaratively reconcile a MidBox namespace from midbox.yaml (services, options, mounted dirs, init hooks, and optional world snapshot).

Flags:
  --manifest <path>       Manifest file path (defaults to ./midbox.yaml, ./midbox.yml, or ./midbox.profile.json)
  --profile <name>        Profile name under 'profiles:' in the manifest
  --ns, --project <name>  Override target namespace
  --skip-init             Do not execute init commands or capture the post-init world snapshot
  --wait <duration>       Wait timeout for enabled services to start (default 30s)
  --addr, -i, --pid, --config, --timeout, --json
`)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	manifestPath := strings.TrimSpace(*manifestFlag)
	if manifestPath == "" {
		manifestPath = profile.DiscoverManifest(currentWorkDir())
	}
	if manifestPath == "" {
		return usageError("no manifest found (expected midbox.yaml, midbox.yml, or midbox.profile.json; pass --manifest <path>)")
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	res, err := applyProfile(context.Background(), api, manifestPath, *profileFlag, cf.resolveNS(), *waitDur, *skipInit, streams)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}
	_, _ = fmt.Fprintf(streams.out, "applied profile %s to namespace %s (enabled=%v, mounts=%d)\n",
		res["profile"], res["namespace"], res["enabled"], len(res["mounts"].(map[string]string)))
	if snap, _ := res["snapshot"].(string); snap != "" {
		_, _ = fmt.Fprintf(streams.out, "captured world snapshot: %s\n", snap)
	}
	return nil
}

func applyProfile(ctx context.Context, api *apiClient, manifestPath, profileName, overrideNS string, waitDur time.Duration, skipInit bool, streams ioStreams) (map[string]any, error) {
	absManifest, err := filepath.Abs(manifestPath)
	if err != nil {
		return nil, fmt.Errorf("resolve manifest path: %w", err)
	}
	manifestDir := filepath.Dir(absManifest)
	m, err := profile.LoadManifest(absManifest)
	if err != nil {
		return nil, err
	}
	resolvedName, spec, err := profile.ResolveProfile(m, profileName)
	if err != nil {
		return nil, err
	}

	targetNS := strings.TrimSpace(overrideNS)
	if targetNS == "" {
		targetNS = strings.TrimSpace(spec.Namespace)
	}
	if targetNS == "" {
		ov, err := api.Overview(ctx)
		if err != nil {
			return nil, fmt.Errorf("fetch overview: %w", err)
		}
		targetNS = ov.ActiveProject
	}

	var enabledSvcs []string
	for svc, sc := range spec.Services {
		if sc.IsEnabled() {
			enabledSvcs = append(enabledSvcs, svc)
		}
	}
	sort.Strings(enabledSvcs)

	// Ensure target namespace exists and persists exact enabled set.
	projs, err := api.ListProjects(ctx)
	if err != nil {
		return nil, fmt.Errorf("list namespaces: %w", err)
	}
	exists := false
	for _, p := range projs.Projects {
		if p.Name == targetNS {
			exists = true
			break
		}
	}
	if !exists {
		if _, err := api.CreateProjectWithOptions(ctx, targetNS, spec.Description, enabledSvcs, false, false); err != nil {
			return nil, fmt.Errorf("create namespace %q: %w", targetNS, err)
		}
	} else {
		if _, err := api.UpdateProjectEnabled(ctx, targetNS, enabledSvcs, false); err != nil {
			return nil, fmt.Errorf("update enabled services for %q: %w", targetNS, err)
		}
	}

	// Apply per-service host/port/options cleanly before starting.
	svcList, err := api.ListServices(ctx, targetNS)
	if err != nil {
		return nil, fmt.Errorf("list services for %q: %w", targetNS, err)
	}
	svcNames := make([]string, 0, len(spec.Services))
	for k := range spec.Services {
		svcNames = append(svcNames, k)
	}
	sort.Strings(svcNames)

	for _, svcName := range svcNames {
		desired := spec.Services[svcName]
		snap, ok := findServiceSnapshot(svcList.Services, svcName)
		if !ok {
			return nil, fmt.Errorf("unknown service %q in profile %q", svcName, resolvedName)
		}
		host := snap.Host
		if strings.TrimSpace(desired.Host) != "" {
			host = strings.TrimSpace(desired.Host)
		}
		port := snap.Port
		if desired.Port > 0 {
			port = desired.Port
		}
		mergedOpts := make(map[string]any, len(snap.Options)+len(desired.Options))
		for k, v := range snap.Options {
			mergedOpts[k] = v
		}
		specByKey := make(map[string]core.OptionSpec, len(snap.Meta.Options))
		for _, ospec := range snap.Meta.Options {
			specByKey[ospec.Key] = ospec
		}
		for k, v := range desired.Options {
			if ospec, known := specByKey[k]; known && ospec.Type == "string" {
				mergedOpts[k] = fmt.Sprint(v)
			} else if rawStr, isStr := v.(string); isStr {
				coerced, cErr := coerceOptionValue(k, rawStr, specByKey)
				if cErr != nil {
					return nil, fmt.Errorf("service %s option %s: %w", svcName, k, cErr)
				}
				mergedOpts[k] = coerced
			} else {
				mergedOpts[k] = v
			}
		}
		if len(desired.Extensions) > 0 {
			mergedOpts["extensions"] = mergeExtensionCSV(mergedOpts["extensions"], desired.Extensions)
		}
		if _, err := api.UpdateServiceConfig(ctx, targetNS, svcName, host, port, mergedOpts); err != nil {
			return nil, fmt.Errorf("configure service %s: %w", svcName, err)
		}
		if desired.IsEnabled() && len(desired.Extensions) > 0 {
			if err := ensureDeclaredServiceExtensions(ctx, api, targetNS, svcName, desired.Extensions); err != nil {
				return nil, fmt.Errorf("install declared extensions for %s: %w", svcName, err)
			}
		}
	}

	// Register mounted directories relative to the manifest directory.
	resolvedMounts := make(map[string]string, len(spec.Mounts))
	for alias, rawPath := range spec.Mounts {
		targetPath := strings.TrimSpace(rawPath)
		if targetPath == "" {
			continue
		}
		if !filepath.IsAbs(targetPath) {
			targetPath = filepath.Join(manifestDir, targetPath)
		}
		targetPath = filepath.Clean(targetPath)
		_ = os.MkdirAll(targetPath, 0o755)
		res, err := api.SetProjectMount(ctx, targetNS, alias, targetPath)
		if err != nil {
			return nil, fmt.Errorf("mount %s (%s): %w", alias, targetPath, err)
		}
		if abs, ok := res["path"].(string); ok {
			resolvedMounts[alias] = abs
		} else {
			resolvedMounts[alias] = targetPath
		}
	}

	// Start enabled services and wait until running.
	if len(enabledSvcs) > 0 {
		if res, err := api.StartEnabled(ctx, targetNS); err != nil {
			return nil, fmt.Errorf("start enabled services: %w", err)
		} else if errs, ok := res["errors"].(map[string]any); ok && len(errs) > 0 {
			return nil, fmt.Errorf("some enabled services failed to start: %v", errs)
		}
		if err := waitForServicesRunning(ctx, api, targetNS, enabledSvcs, waitDur); err != nil {
			return nil, err
		}
	}

	snapshotCreated := ""
	if !skipInit && len(spec.Init) > 0 {
		latestSvcs, err := api.ListServices(ctx, targetNS)
		if err != nil {
			return nil, fmt.Errorf("list services before init: %w", err)
		}
		entries := buildEnvEntries(api.baseURL, latestSvcs.Services, nil, false)
		entries = appendMountEnvEntries(entries, latestSvcs.MountedDirs)
		vars := buildEnvTemplateVars(targetNS, entries)
		addrVal := strings.TrimSpace(api.displayAddr)
		if addrVal == "" {
			addrVal = stripURLScheme(api.baseURL)
		}
		if addrVal != "" {
			vars["MIDBOX_ADDR"] = addrVal
		}
		if targetNS != "" {
			vars["MIDBOX_NS"] = targetNS
		}

		cmdEnv := mergeProcessEnv(os.Environ(), vars, "MIDBOX_INSTANCE")
		for _, line := range spec.Init {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			var c *exec.Cmd
			if runtime.GOOS == "windows" {
				c = exec.CommandContext(ctx, "cmd", "/C", line)
			} else {
				c = exec.CommandContext(ctx, "sh", "-c", line)
			}
			c.Dir = manifestDir
			c.Env = cmdEnv
			c.Stdout = streams.err
			c.Stderr = streams.err
			if err := c.Run(); err != nil {
				return nil, fmt.Errorf("init command %q failed: %w", line, err)
			}
		}
	}

	if !skipInit && strings.TrimSpace(spec.Snapshot) != "" {
		snapName := strings.TrimSpace(spec.Snapshot)
		if _, err := api.CreateWorldSnapshot(ctx, targetNS, snapName, "Captured by profile "+resolvedName, true); err != nil {
			return nil, fmt.Errorf("capture profile world snapshot %q: %w", snapName, err)
		}
		snapshotCreated = snapName
	}

	return map[string]any{
		"status":    "applied",
		"manifest":  absManifest,
		"profile":   resolvedName,
		"namespace": targetNS,
		"enabled":   enabledSvcs,
		"mounts":    resolvedMounts,
		"snapshot":  snapshotCreated,
	}, nil
}

func waitForServicesRunning(ctx context.Context, api *apiClient, ns string, required []string, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	deadline := time.Now().Add(timeout)
	for {
		resp, err := api.ListServices(ctx, ns)
		if err == nil {
			byType := make(map[string]core.ServiceState, len(resp.Services))
			for _, s := range resp.Services {
				byType[s.Meta.Type] = s.State
			}
			var pending []string
			for _, svc := range required {
				if byType[svc] != core.StateRunning {
					pending = append(pending, fmt.Sprintf("%s=%s", svc, byType[svc]))
				}
			}
			if len(pending) == 0 {
				return nil
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("timed out waiting for services in %q: %s", ns, strings.Join(pending, ", "))
			}
		} else if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for services in %q: %w", ns, err)
		}
		time.Sleep(150 * time.Millisecond)
	}
}

func mergeExtensionCSV(existing any, extra []string) string {
	seen := make(map[string]struct{})
	var out []string
	add := func(raw string) {
		for _, tok := range strings.Split(raw, ",") {
			name := strings.ToLower(strings.TrimSpace(tok))
			if name == "" {
				continue
			}
			if _, dup := seen[name]; dup {
				continue
			}
			seen[name] = struct{}{}
			out = append(out, name)
		}
	}
	if existing != nil {
		add(fmt.Sprint(existing))
	}
	for _, item := range extra {
		add(item)
	}
	return strings.Join(out, ",")
}

func ensureDeclaredServiceExtensions(ctx context.Context, api *apiClient, ns, svcName string, extensions []string) error {
	raw, err := api.Inspect(ctx, ns, svcName, "extensions", nil)
	if err != nil {
		return err
	}
	var resp struct {
		Extensions []struct {
			Name string `json:"name"`
		} `json:"extensions"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("decode extensions list: %w", err)
	}
	avail := make(map[string]struct{}, len(resp.Extensions))
	for _, e := range resp.Extensions {
		if n := strings.ToLower(strings.TrimSpace(e.Name)); n != "" {
			avail[n] = struct{}{}
		}
	}
	for _, ext := range extensions {
		name := strings.ToLower(strings.TrimSpace(ext))
		if name == "" {
			continue
		}
		if _, ok := avail[name]; ok {
			continue
		}
		if _, err := api.Inspect(ctx, ns, svcName, "extensions.install", map[string]any{"name": name}); err != nil {
			return fmt.Errorf("extension %q: %w", name, err)
		}
	}
	return nil
}

func mergeProcessEnv(base []string, overrides map[string]string, unsetKeys ...string) []string {
	skip := make(map[string]struct{}, len(overrides)+len(unsetKeys))
	for k := range overrides {
		skip[k] = struct{}{}
	}
	for _, k := range unsetKeys {
		skip[k] = struct{}{}
	}
	out := make([]string, 0, len(base)+len(overrides))
	for _, entry := range base {
		k := entry
		if eq := strings.IndexByte(entry, '='); eq >= 0 {
			k = entry[:eq]
		}
		if _, omit := skip[k]; omit {
			continue
		}
		out = append(out, entry)
	}
	keys := make([]string, 0, len(overrides))
	for k := range overrides {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		out = append(out, k+"="+overrides[k])
	}
	return out
}
