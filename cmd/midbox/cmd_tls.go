package main

import (
	"context"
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

Manage MidBox's machine-wide Dev Root CA (~/.midbox/tls/ca.crt, env: MIDBOX_TLS_DIR)
and OS certificate trust store. Installing the Dev Root CA once lets strict TLS clients
(browsers, curl, rustls, Node, Python) trust every MidBox workspace, worktree, and
ephemeral sandbox on this machine (e.g. mqtts://localhost:1883, https://localhost:20480).

Subcommands:
  trust     Install MidBox Dev Root CA into the OS trust store (idempotent)
  untrust   Remove MidBox Dev Root CA from the OS trust store (idempotent)
  status    Show Dev Root CA metadata and whether it is currently trusted
  ca        Print the Dev Root CA file path (or raw PEM with --pem)

Flags:
  --system                 Use machine-wide trust store (macOS System Keychain / Windows LocalMachine / Linux system CA)
  --tls-dir <dir>          Override Dev Root CA directory (default: MIDBOX_TLS_DIR or ~/.midbox/tls)
  --cert <path>            Explicit CA PEM file path (overrides --tls-dir/instance lookup)
  --data <dir>             Inspect or trust a legacy workspace <data_dir>/_tls/ca.crt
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
	tlsDir string
	data   string
	pemOut bool
}

func (o *tlsCLIOptions) register(fs *flag.FlagSet, allowSystem, allowPEM bool) {
	o.cf.register(fs)
	if allowSystem {
		fs.BoolVar(&o.system, "system", false, "Use system/machine trust store instead of per-user store")
	}
	fs.StringVar(&o.tlsDir, "tls-dir", "", "Override Dev Root CA directory (default: MIDBOX_TLS_DIR or ~/.midbox/tls)")
	fs.StringVar(&o.cert, "cert", "", "Explicit CA PEM certificate path")
	fs.StringVar(&o.data, "data", "", "Legacy workspace data directory (<data>/_tls/ca.crt)")
	if allowPEM {
		fs.BoolVar(&o.pemOut, "pem", false, "Print PEM certificate bytes instead of file path")
	}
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
		return "", runtimeError("target instance did not report a local TLS CA path (pass --cert <path>)")
	}

	if d := strings.TrimSpace(opts.tlsDir); d != "" {
		abs, err := filepath.Abs(d)
		if err != nil {
			return "", runtimeError("resolve --tls-dir path: %v", err)
		}
		return resolveOrCreateCAInTLSDir(abs, createIfMissing)
	}

	if d := strings.TrimSpace(opts.data); d != "" {
		abs, err := filepath.Abs(d)
		if err != nil {
			return "", runtimeError("resolve --data path: %v", err)
		}
		return resolveOrCreateCAInDataDir(abs, createIfMissing)
	}

	return resolveOrCreateCAInTLSDir(core.DefaultTLSDir(), createIfMissing)
}

func resolveOrCreateCAInTLSDir(tlsDir string, createIfMissing bool) (string, error) {
	if !createIfMissing {
		caPath := filepath.Join(tlsDir, "ca.crt")
		if _, err := os.Stat(caPath); err == nil {
			return caPath, nil
		}
		return "", nil
	}
	mgr, err := core.NewTLSManagerInDir(tlsDir, "", "")
	if err != nil {
		return "", runtimeError("initialize MidBox Dev Root CA: %v", err)
	}
	caPath := strings.TrimSpace(mgr.CACertPath())
	if caPath == "" {
		return "", runtimeError("MidBox Dev Root CA path unavailable for tls dir %s", tlsDir)
	}
	return caPath, nil
}

func resolveOrCreateCAInDataDir(dataDir string, createIfMissing bool) (string, error) {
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
	mgr, err := core.NewTLSManager(dataDir, "", "")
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
