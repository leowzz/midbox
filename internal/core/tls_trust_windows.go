//go:build windows

package core

import (
	"context"
	"fmt"
	"strings"
)

func windowsStoreMeta(opts TrustOptions) (storeLabel, scope string) {
	if opts.System {
		return "Windows LocalMachine Root Store", "system"
	}
	return "Windows CurrentUser Root Store", "user"
}

func windowsVerifyCert(ctx context.Context, runner trustCmdRunner, system bool, sha1Hex string) bool {
	args := []string{"-verifystore", "Root", sha1Hex}
	if !system {
		args = append([]string{"-user"}, args...)
	}
	out, err := runner(ctx, false, "certutil", args...)
	if err != nil {
		return false
	}
	return strings.Contains(normalizeHexFingerprint(string(out)), strings.ToUpper(sha1Hex))
}

func checkTrustStatusWithRunner(ctx context.Context, certPath string, opts TrustOptions, runner trustCmdRunner) (*TrustStatus, error) {
	info, _, err := LoadCertInfo(certPath)
	if err != nil {
		return nil, err
	}
	storeLabel, scope := windowsStoreMeta(opts)

	trusted := false
	if opts.System {
		trusted = windowsVerifyCert(ctx, runner, true, info.FingerprintSHA1)
	} else if windowsVerifyCert(ctx, runner, false, info.FingerprintSHA1) {
		trusted = true
	} else if windowsVerifyCert(ctx, runner, true, info.FingerprintSHA1) {
		trusted = true
		storeLabel, scope = windowsStoreMeta(TrustOptions{System: true})
	}

	return &TrustStatus{
		CertInfo: *info,
		Store:    storeLabel,
		Scope:    scope,
		Trusted:  trusted,
	}, nil
}

func trustCACertWithRunner(ctx context.Context, certPath string, opts TrustOptions, runner trustCmdRunner) (*TrustActionResult, error) {
	status, err := checkTrustStatusWithRunner(ctx, certPath, opts, runner)
	if err != nil {
		return nil, err
	}
	if !status.IsCA {
		return nil, fmt.Errorf("certificate %s is not a CA certificate (IsCA=false)", certPath)
	}
	if status.Trusted {
		return &TrustActionResult{
			TrustStatus: *status,
			Action:      "already_trusted",
		}, nil
	}

	args := []string{"-addstore", "-f", "Root", status.CertPath}
	if !opts.System {
		args = append([]string{"-user"}, args...)
	}
	cmdStr := formatCommandLine("certutil", args...)
	out, err := runner(ctx, false, "certutil", args...)
	if err != nil {
		detail := strings.TrimSpace(string(out))
		if detail != "" {
			return nil, fmt.Errorf("trust CA via %s failed: %w: %s", cmdStr, err, detail)
		}
		return nil, fmt.Errorf("trust CA via %s failed: %w", cmdStr, err)
	}

	storeLabel, scope := windowsStoreMeta(opts)
	status.Store = storeLabel
	status.Scope = scope
	status.Trusted = true
	return &TrustActionResult{
		TrustStatus: *status,
		Action:      "trusted",
		Command:     cmdStr,
	}, nil
}

func untrustCACertWithRunner(ctx context.Context, certPath string, opts TrustOptions, runner trustCmdRunner) (*TrustActionResult, error) {
	status, err := checkTrustStatusWithRunner(ctx, certPath, opts, runner)
	if err != nil {
		return nil, err
	}
	if !status.Trusted {
		return &TrustActionResult{
			TrustStatus: *status,
			Action:      "not_trusted",
		}, nil
	}

	useSystem := opts.System || status.Scope == "system"
	args := []string{"-delstore", "Root", status.FingerprintSHA1}
	if !useSystem {
		args = append([]string{"-user"}, args...)
	}
	cmdStr := formatCommandLine("certutil", args...)
	out, err := runner(ctx, false, "certutil", args...)
	if err != nil {
		detail := strings.TrimSpace(string(out))
		if detail != "" {
			return nil, fmt.Errorf("remove trust via %s failed: %w: %s", cmdStr, err, detail)
		}
		return nil, fmt.Errorf("remove trust via %s failed: %w", cmdStr, err)
	}

	storeLabel, scope := windowsStoreMeta(TrustOptions{System: useSystem})
	status.Store = storeLabel
	status.Scope = scope
	status.Trusted = false
	return &TrustActionResult{
		TrustStatus: *status,
		Action:      "untrusted",
		Command:     cmdStr,
	}, nil
}
