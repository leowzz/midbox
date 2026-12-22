//go:build linux

package core

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

type linuxTrustBackend struct {
	name      string
	anchorDir string
	updateCmd []string
}

func detectLinuxTrustBackend() (*linuxTrustBackend, error) {
	candidates := []linuxTrustBackend{
		{
			name:      "Linux update-ca-certificates",
			anchorDir: "/usr/local/share/ca-certificates",
			updateCmd: []string{"update-ca-certificates"},
		},
		{
			name:      "Linux update-ca-trust",
			anchorDir: "/etc/pki/ca-trust/source/anchors",
			updateCmd: []string{"update-ca-trust", "extract"},
		},
		{
			name:      "Linux p11-kit trust",
			anchorDir: "/etc/ca-certificates/trust-source/anchors",
			updateCmd: []string{"trust", "extract-compat"},
		},
	}
	for i := range candidates {
		if _, err := exec.LookPath(candidates[i].updateCmd[0]); err == nil {
			return &candidates[i], nil
		}
	}
	return nil, fmt.Errorf("no supported Linux CA trust manager found (tried update-ca-certificates, update-ca-trust, trust)")
}

func linuxAnchorFilePath(backend *linuxTrustBackend, sha256Hex string) string {
	short := sha256Hex
	if len(short) > 12 {
		short = short[:12]
	}
	return filepath.Join(backend.anchorDir, fmt.Sprintf("midbox-dev-ca-%s.crt", strings.ToLower(short)))
}

func checkTrustStatusWithRunner(_ context.Context, certPath string, _ TrustOptions, _ trustCmdRunner) (*TrustStatus, error) {
	info, _, err := LoadCertInfo(certPath)
	if err != nil {
		return nil, err
	}
	backend, err := detectLinuxTrustBackend()
	if err != nil {
		return &TrustStatus{
			CertInfo: *info,
			Store:    "Linux system CA trust store (unavailable)",
			Scope:    "system",
			Trusted:  false,
		}, nil
	}
	anchorPath := linuxAnchorFilePath(backend, info.FingerprintSHA256)
	trusted := false
	if existing, err := os.ReadFile(anchorPath); err == nil {
		if src, srcErr := os.ReadFile(info.CertPath); srcErr == nil && strings.TrimSpace(string(existing)) == strings.TrimSpace(string(src)) {
			trusted = true
		}
	}
	return &TrustStatus{
		CertInfo: *info,
		Store:    backend.name,
		Scope:    "system",
		Trusted:  trusted,
	}, nil
}

func runLinuxPrivileged(ctx context.Context, runner trustCmdRunner, name string, args ...string) (string, []byte, error) {
	if os.Geteuid() == 0 {
		out, err := runner(ctx, false, name, args...)
		return formatCommandLine(name, args...), out, err
	}
	sudoArgs := append([]string{name}, args...)
	out, err := runner(ctx, true, "sudo", sudoArgs...)
	return formatCommandLine("sudo", sudoArgs...), out, err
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

	backend, err := detectLinuxTrustBackend()
	if err != nil {
		return nil, err
	}
	anchorPath := linuxAnchorFilePath(backend, status.FingerprintSHA256)

	if os.Geteuid() == 0 {
		pemBytes, err := os.ReadFile(status.CertPath)
		if err != nil {
			return nil, fmt.Errorf("read CA certificate %s: %w", status.CertPath, err)
		}
		if err := os.MkdirAll(backend.anchorDir, 0o755); err != nil {
			return nil, fmt.Errorf("create CA anchor dir %s: %w", backend.anchorDir, err)
		}
		if err := os.WriteFile(anchorPath, pemBytes, 0o644); err != nil {
			return nil, fmt.Errorf("write CA anchor %s: %w", anchorPath, err)
		}
	} else {
		if _, out, err := runLinuxPrivileged(ctx, runner, "mkdir", "-p", backend.anchorDir); err != nil {
			return nil, fmt.Errorf("create CA anchor dir %s: %w: %s", backend.anchorDir, err, strings.TrimSpace(string(out)))
		}
		// Copy directly from certPath so stdin remains free for sudo password prompts.
		if _, out, err := runLinuxPrivileged(ctx, runner, "cp", status.CertPath, anchorPath); err != nil {
			return nil, fmt.Errorf("copy CA anchor to %s: %w: %s", anchorPath, err, strings.TrimSpace(string(out)))
		}
		if _, out, err := runLinuxPrivileged(ctx, runner, "chmod", "0644", anchorPath); err != nil {
			return nil, fmt.Errorf("chmod CA anchor %s: %w: %s", anchorPath, err, strings.TrimSpace(string(out)))
		}
	}

	cmdStr, out, err := runLinuxPrivileged(ctx, runner, backend.updateCmd[0], backend.updateCmd[1:]...)
	if err != nil {
		detail := strings.TrimSpace(string(out))
		if detail != "" {
			return nil, fmt.Errorf("update Linux trust store via %s failed: %w: %s", cmdStr, err, detail)
		}
		return nil, fmt.Errorf("update Linux trust store via %s failed: %w", cmdStr, err)
	}

	status.Store = backend.name
	status.Scope = "system"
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

	backend, err := detectLinuxTrustBackend()
	if err != nil {
		return nil, err
	}
	anchorPath := linuxAnchorFilePath(backend, status.FingerprintSHA256)
	if os.Geteuid() == 0 {
		if err := os.Remove(anchorPath); err != nil && !os.IsNotExist(err) {
			return nil, fmt.Errorf("remove CA anchor %s: %w", anchorPath, err)
		}
	} else {
		if _, out, err := runLinuxPrivileged(ctx, runner, "rm", "-f", anchorPath); err != nil {
			return nil, fmt.Errorf("remove CA anchor %s: %w: %s", anchorPath, err, strings.TrimSpace(string(out)))
		}
	}

	cmdStr, out, err := runLinuxPrivileged(ctx, runner, backend.updateCmd[0], backend.updateCmd[1:]...)
	if err != nil {
		detail := strings.TrimSpace(string(out))
		if detail != "" {
			return nil, fmt.Errorf("update Linux trust store via %s failed: %w: %s", cmdStr, err, detail)
		}
		return nil, fmt.Errorf("update Linux trust store via %s failed: %w", cmdStr, err)
	}

	status.Store = backend.name
	status.Scope = "system"
	status.Trusted = false
	return &TrustActionResult{
		TrustStatus: *status,
		Action:      "untrusted",
		Command:     cmdStr,
	}, nil
}
