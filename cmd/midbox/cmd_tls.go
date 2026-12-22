package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/leo/midbox/internal/core"
)

func cmdTLS(args []string, streams ioStreams) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printTLSHelp(streams.out)
		return nil
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "trust", "install":
		return cmdTLSTrust(rest, streams)
	case "untrust", "uninstall", "remove":
		return cmdTLSUntrust(rest, streams)
	case "status":
		return cmdTLSStatus(rest, streams)
	case "ca", "path":
		return cmdTLSCA(rest, streams)
	default:
		return usageError("unknown tls subcommand %q (expected: trust, untrust, status, ca)", sub)
	}
}

func printTLSHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox tls <trust|untrust|status|ca> [flags]

Manage MidBox's local Dev Root CA (<data_dir>/_tls/ca.crt) and OS certificate trust store.
Installing the Dev Root CA lets strict TLS clients (browsers, curl, rustls, Node, Python)
trust MidBox auto-TLS endpoints such as mqtts://localhost:1883 and https://localhost:20480.

Subcommands:
  trust     Install MidBox Dev Root CA into the OS trust store (idempotent)
  untrust   Remove MidBox Dev Root CA from the OS trust store (idempotent)
  status    Show Dev Root CA metadata and whether it is currently trusted
  ca        Print the Dev Root CA file path (or raw PEM with --pem)

Flags:
  --system                 Use machine-wide trust store (macOS System Keychain / Windows LocalMachine / Linux system CA)
  --cert <path>            Explicit CA PEM file path (overrides --data/--config/instance lookup)
  --data <dir>             Override MidBox data directory (default: from midbox.json or ./.midbox/data)
  --config <path>          Path to midbox.json (env: MIDBOX_CONFIG / MIDBOX_HOME)
  --addr <host:port|url>   Resolve CA from a running MidBox instance
  -i, --instance <sel>     Resolve CA from a running MidBox instance by selector
  --pid <pid>              Resolve CA from a running MidBox instance by PID
  --pem                    (ca only) Print raw PEM certificate contents instead of file path
  --json                   Emit machine-readable JSON

Examples:
  midbox tls trust
  midbox tls trust --system
  midbox tls status --json
  midbox tls untrust
  export SSL_CERT_FILE="$(midbox tls ca)"
`)
}

type tlsCLIOptions struct {
	cf     commonClientFlags
	system bool
	cert   string
	data   string
	pemOut bool
}

func (o *tlsCLIOptions) register(fs *flag.FlagSet, allowSystem, allowPEM bool) {
	o.cf.register(fs)
	if allowSystem {
		fs.BoolVar(&o.system, "system", false, "Use system/machine trust store instead of per-user store")
	}
	fs.StringVar(&o.cert, "cert", "", "Explicit CA PEM certificate path")
	fs.StringVar(&o.data, "data", "", "Override MidBox data directory")
	if allowPEM {
		fs.BoolVar(&o.pemOut, "pem", false, "Print PEM certificate bytes instead of file path")
	}
}

type rootTLSConfigMeta struct {
	DataDir string `json:"data_dir"`
	TLSCert string `json:"tls_cert"`
	TLSKey  string `json:"tls_key"`
}

var discoverTLSInstances = discoverGlobalInstances

func readRootTLSConfig(path string) (rootTLSConfigMeta, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return rootTLSConfigMeta{}, false
	}
	var meta rootTLSConfigMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return rootTLSConfigMeta{}, false
	}
	return meta, true
}

func resolveCAFromInstance(inst discoveredInstance, timeout time.Duration, createIfMissing bool) (string, error) {
	if inst.Healthy && strings.TrimSpace(inst.ConsoleURL) != "" {
		api := newAPIClient(inst.ConsoleURL, inst.Addr, timeout)
		if ov, err := api.Overview(context.Background()); err == nil {
			if p := strings.TrimSpace(ov.TLSCACertPath); p != "" {
				if _, statErr := os.Stat(p); statErr == nil {
					return p, nil
				}
			}
			if d := strings.TrimSpace(ov.DataDir); d != "" {
				return resolveOrCreateCAInDataDir(d, "", "", createIfMissing)
			}
		}
	}
	if d := strings.TrimSpace(inst.DataDir); d != "" {
		return resolveOrCreateCAInDataDir(d, "", "", createIfMissing)
	}
	if cfgPath := strings.TrimSpace(inst.ConfigPath); cfgPath != "" {
		return resolveCAFromConfigPath(cfgPath, createIfMissing)
	}
	return "", runtimeError("running MidBox instance (pid %d) has no local data_dir; pass --cert or --data", inst.PID)
}

func resolveCAFromConfigPath(cfgPath string, createIfMissing bool) (string, error) {
	absCfg, err := filepath.Abs(cfgPath)
	if err != nil {
		return "", runtimeError("resolve config path: %v", err)
	}
	baseDir := filepath.Dir(absCfg)
	dataDir := filepath.Join(baseDir, "data")
	var tlsCert, tlsKey string
	if meta, ok := readRootTLSConfig(absCfg); ok {
		if d := strings.TrimSpace(meta.DataDir); d != "" {
			if filepath.IsAbs(d) {
				dataDir = filepath.Clean(d)
			} else {
				dataDir = filepath.Join(baseDir, d)
			}
		}
		tlsCert = strings.TrimSpace(meta.TLSCert)
		tlsKey = strings.TrimSpace(meta.TLSKey)
	}
	return resolveOrCreateCAInDataDir(dataDir, tlsCert, tlsKey, createIfMissing)
}

func hasLocalWorkspaceState(cfgPath string) bool {
	absCfg, err := filepath.Abs(cfgPath)
	if err != nil {
		return false
	}
	if _, err := os.Stat(absCfg); err == nil {
		return true
	}
	dataDir := filepath.Join(filepath.Dir(absCfg), "data")
	if _, err := os.Stat(filepath.Join(dataDir, "_tls", "ca.crt")); err == nil {
		return true
	}
	if _, err := os.Stat(filepath.Join(dataDir, "tls", "ca.crt")); err == nil {
		return true
	}
	return false
}

func resolveTLSCACertPath(opts *tlsCLIOptions, createIfMissing bool) (string, error) {
	if p := strings.TrimSpace(opts.cert); p != "" {
		abs, err := filepath.Abs(p)
		if err != nil {
			return "", runtimeError("resolve --cert path: %v", err)
		}
		if _, err := os.Stat(abs); err != nil {
			return "", runtimeError("CA certificate not found at %s: %v", abs, err)
		}
		return abs, nil
	}

	addrSet, instSet, pidSet := opts.cf.visitedTargetFlags()
	if addrSet || instSet || pidSet {
		api, err := opts.cf.newClient()
		if err != nil {
			return "", err
		}
		ov, err := api.Overview(context.Background())
		if err != nil {
			return "", runtimeError("query target instance overview: %v", err)
		}
		if p := strings.TrimSpace(ov.TLSCACertPath); p != "" {
			if _, statErr := os.Stat(p); statErr == nil {
				return p, nil
			}
		}
		if d := strings.TrimSpace(ov.DataDir); d != "" {
			return resolveOrCreateCAInDataDir(d, "", "", createIfMissing)
		}
		return "", runtimeError("target instance did not report a local TLS CA path (pass --cert <path>)")
	}

	if d := strings.TrimSpace(opts.data); d != "" {
		abs, err := filepath.Abs(d)
		if err != nil {
			return "", runtimeError("resolve --data path: %v", err)
		}
		return resolveOrCreateCAInDataDir(abs, "", "", createIfMissing)
	}

	// Explicit --config flag or MIDBOX_CONFIG / MIDBOX_HOME env takes precedence.
	if explicitCfg := strings.TrimSpace(opts.cf.config); explicitCfg != "" {
		return resolveCAFromConfigPath(explicitCfg, createIfMissing)
	}
	if strings.TrimSpace(os.Getenv("MIDBOX_CONFIG")) != "" || strings.TrimSpace(os.Getenv("MIDBOX_HOME")) != "" {
		return resolveCAFromConfigPath(defaultConfigPath(), createIfMissing)
	}

	// Default workspace resolution:
	// 1) If current directory has an existing MidBox workspace/CA, use it.
	cfgPath := defaultConfigPath()
	if hasLocalWorkspaceState(cfgPath) {
		return resolveCAFromConfigPath(cfgPath, createIfMissing)
	}

	// 2) Otherwise check running MidBox instances so running `midbox tls trust`
	// from another directory reuses the active instance's CA instead of silently
	// minting an unrelated CA in the current working directory.
	instances := discoverTLSInstances(context.Background())
	if len(instances) > 0 {
		for _, inst := range instances {
			if inst.Current {
				return resolveCAFromInstance(inst, opts.cf.timeout, createIfMissing)
			}
		}
		if len(instances) == 1 {
			return resolveCAFromInstance(instances[0], opts.cf.timeout, createIfMissing)
		}
		var desc []string
		for _, inst := range instances {
			label := fmt.Sprintf("pid=%d", inst.PID)
			if inst.Addr != "" {
				label += " addr=" + inst.Addr
			}
			if inst.WorkDir != "" {
				label += " dir=" + inst.WorkDir
			}
			desc = append(desc, label)
		}
		return "", usageError("multiple running MidBox instances found and no local .midbox/ workspace in current directory; specify -i <selector>, --pid <pid>, or --data <dir> (%s)", strings.Join(desc, "; "))
	}

	// 3) No running instances anywhere: fall back to local workspace default.
	return resolveCAFromConfigPath(cfgPath, createIfMissing)
}

func resolveOrCreateCAInDataDir(dataDir, tlsCert, tlsKey string, createIfMissing bool) (string, error) {
	if tlsCert != "" && tlsKey != "" {
		if _, err := os.Stat(tlsCert); err != nil {
			return "", runtimeError("configured tls_cert not found at %s: %v", tlsCert, err)
		}
		return tlsCert, nil
	}
	if !createIfMissing {
		modern := filepath.Join(dataDir, "_tls", "ca.crt")
		if _, err := os.Stat(modern); err == nil {
			return modern, nil
		}
		legacy := filepath.Join(dataDir, "tls", "ca.crt")
		if _, err := os.Stat(legacy); err == nil {
			return legacy, nil
		}
		return "", nil
	}
	mgr, err := core.NewTLSManager(dataDir, tlsCert, tlsKey)
	if err != nil {
		return "", runtimeError("initialize MidBox Dev Root CA: %v", err)
	}
	caPath := strings.TrimSpace(mgr.CACertPath())
	if caPath == "" {
		return "", runtimeError("MidBox Dev Root CA path unavailable for data dir %s", dataDir)
	}
	return caPath, nil
}

func cmdTLSTrust(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("tls trust", flag.ContinueOnError)
	var opts tlsCLIOptions
	opts.register(fs, true, false)

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printTLSHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	caPath, err := resolveTLSCACertPath(&opts, true)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	res, err := core.TrustCACert(ctx, caPath, core.TrustOptions{System: opts.system})
	if err != nil {
		return runtimeError("%v", err)
	}
	if opts.cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}

	if res.Action == "already_trusted" {
		_, _ = fmt.Fprintf(streams.out, "already trusted in %s\n", res.Store)
	} else {
		_, _ = fmt.Fprintf(streams.out, "trusted MidBox Dev Root CA in %s\n", res.Store)
	}
	_, _ = fmt.Fprintf(streams.out, "  cert:    %s\n", res.CertPath)
	_, _ = fmt.Fprintf(streams.out, "  subject: %s\n", res.Subject)
	_, _ = fmt.Fprintf(streams.out, "  sha256:  %s\n", res.FingerprintSHA256)
	return nil
}

func cmdTLSUntrust(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("tls untrust", flag.ContinueOnError)
	var opts tlsCLIOptions
	opts.register(fs, true, false)

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printTLSHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	caPath, err := resolveTLSCACertPath(&opts, false)
	if err != nil {
		return err
	}
	if caPath == "" {
		if opts.cf.jsonOut {
			return writePrettyJSON(streams.out, map[string]any{
				"action":  "not_trusted",
				"trusted": false,
				"exists":  false,
			})
		}
		_, _ = fmt.Fprintln(streams.out, "no MidBox Dev Root CA found on disk; nothing to untrust")
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	res, err := core.UntrustCACert(ctx, caPath, core.TrustOptions{System: opts.system})
	if err != nil {
		return runtimeError("%v", err)
	}
	if opts.cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}

	if res.Action == "not_trusted" {
		_, _ = fmt.Fprintf(streams.out, "MidBox Dev Root CA is not currently trusted in %s\n", res.Store)
	} else {
		_, _ = fmt.Fprintf(streams.out, "removed MidBox Dev Root CA trust from %s\n", res.Store)
	}
	_, _ = fmt.Fprintf(streams.out, "  cert:    %s\n", res.CertPath)
	_, _ = fmt.Fprintf(streams.out, "  sha256:  %s\n", res.FingerprintSHA256)
	return nil
}

func cmdTLSStatus(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("tls status", flag.ContinueOnError)
	var opts tlsCLIOptions
	opts.register(fs, true, false)

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printTLSHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	caPath, err := resolveTLSCACertPath(&opts, false)
	if err != nil {
		return err
	}
	if caPath == "" {
		if opts.cf.jsonOut {
			return writePrettyJSON(streams.out, map[string]any{
				"exists":  false,
				"trusted": false,
			})
		}
		_, _ = fmt.Fprintln(streams.out, "status: not generated yet (run 'midbox tls trust' or 'midbox up' to initialize Dev Root CA)")
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	status, err := core.CheckTrustStatus(ctx, caPath, core.TrustOptions{System: opts.system})
	if err != nil {
		return runtimeError("%v", err)
	}
	if opts.cf.jsonOut {
		return writePrettyJSON(streams.out, status)
	}

	state := "not trusted"
	if status.Trusted {
		state = "trusted"
	}
	_, _ = fmt.Fprintf(streams.out, "status:  %s (%s)\n", state, status.Store)
	_, _ = fmt.Fprintf(streams.out, "cert:    %s\n", status.CertPath)
	_, _ = fmt.Fprintf(streams.out, "subject: %s\n", status.Subject)
	_, _ = fmt.Fprintf(streams.out, "valid:   %s -> %s\n", status.NotBefore.Format(time.RFC3339), status.NotAfter.Format(time.RFC3339))
	_, _ = fmt.Fprintf(streams.out, "sha256:  %s\n", status.FingerprintSHA256)
	return nil
}

func cmdTLSCA(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("tls ca", flag.ContinueOnError)
	var opts tlsCLIOptions
	opts.register(fs, false, true)

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printTLSHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	caPath, err := resolveTLSCACertPath(&opts, true)
	if err != nil {
		return err
	}
	if opts.pemOut {
		raw, err := os.ReadFile(caPath)
		if err != nil {
			return runtimeError("read CA certificate %s: %v", caPath, err)
		}
		_, err = streams.out.Write(raw)
		return err
	}
	if opts.cf.jsonOut {
		info, _, err := core.LoadCertInfo(caPath)
		if err != nil {
			return runtimeError("%v", err)
		}
		return writePrettyJSON(streams.out, info)
	}
	_, _ = fmt.Fprintln(streams.out, caPath)
	return nil
}
