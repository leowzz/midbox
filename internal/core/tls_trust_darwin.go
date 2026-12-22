//go:build darwin

package core

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const darwinSystemKeychain = "/Library/Keychains/System.keychain"

func darwinTargetKeychain(opts TrustOptions) (keychainPath, storeLabel, scope string, err error) {
	if opts.System {
		return darwinSystemKeychain, "macOS System Keychain", "system", nil
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return "", "", "", fmt.Errorf("resolve user home directory for login keychain: %w", err)
	}
	loginDB := filepath.Join(home, "Library", "Keychains", "login.keychain-db")
	if _, statErr := os.Stat(loginDB); statErr == nil {
		return loginDB, "macOS login Keychain", "user", nil
	}
	legacy := filepath.Join(home, "Library", "Keychains", "login.keychain")
	if _, statErr := os.Stat(legacy); statErr == nil {
		return legacy, "macOS login Keychain", "user", nil
	}
	return loginDB, "macOS login Keychain", "user", nil
}

// darwinVerifyCertTrusted runs macOS Security.framework trust evaluation against certPath.
// Unlike substring checks on dump-trust-settings, verify-cert rejects certificates that
// are untrusted, expired, or explicitly set to Deny / Never Trust.
func darwinVerifyCertTrusted(ctx context.Context, runner trustCmdRunner, certPath string) bool {
	_, err := runner(ctx, false, "security", "verify-cert", "-c", certPath)
	return err == nil
}

func darwinKeychainHasCert(ctx context.Context, runner trustCmdRunner, keychainPath, subject, sha1Hex string) bool {
	args := []string{"find-certificate", "-a", "-Z"}
	if strings.TrimSpace(subject) != "" {
		args = append(args, "-c", subject)
	}
	if strings.TrimSpace(keychainPath) != "" {
		args = append(args, keychainPath)
	}
	out, err := runner(ctx, false, "security", args...)
	if err != nil {
		return false
	}
	return strings.Contains(strings.ToUpper(string(out)), strings.ToUpper(sha1Hex))
}

func checkTrustStatusWithRunner(ctx context.Context, certPath string, opts TrustOptions, runner trustCmdRunner) (*TrustStatus, error) {
	info, _, err := LoadCertInfo(certPath)
	if err != nil {
		return nil, err
	}
	keychainPath, storeLabel, scope, err := darwinTargetKeychain(opts)
	if err != nil {
		return nil, err
	}

	verified := darwinVerifyCertTrusted(ctx, runner, info.CertPath)
	trusted := false
	if verified {
		if opts.System {
			trusted = darwinKeychainHasCert(ctx, runner, keychainPath, info.Subject, info.FingerprintSHA1)
		} else if darwinKeychainHasCert(ctx, runner, keychainPath, info.Subject, info.FingerprintSHA1) {
			trusted = true
		} else if darwinKeychainHasCert(ctx, runner, darwinSystemKeychain, info.Subject, info.FingerprintSHA1) {
			trusted = true
			storeLabel = "macOS System Keychain"
			scope = "system"
		}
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

	keychainPath, storeLabel, scope, err := darwinTargetKeychain(opts)
	if err != nil {
		return nil, err
	}

	var (
		cmdName     string
		cmdArgs     []string
		interactive bool
	)
	if opts.System {
		if os.Geteuid() == 0 {
			cmdName = "security"
			cmdArgs = []string{"add-trusted-cert", "-d", "-r", "trustRoot", "-k", keychainPath, status.CertPath}
		} else {
			cmdName = "sudo"
			cmdArgs = []string{"security", "add-trusted-cert", "-d", "-r", "trustRoot", "-k", keychainPath, status.CertPath}
			interactive = true
		}
	} else {
		cmdName = "security"
		cmdArgs = []string{"add-trusted-cert", "-r", "trustRoot", "-k", keychainPath, status.CertPath}
	}

	cmdStr := formatCommandLine(cmdName, cmdArgs...)
	out, err := runner(ctx, interactive, cmdName, cmdArgs...)
	if err != nil {
		detail := strings.TrimSpace(string(out))
		hint := ""
		if !opts.System {
			hint = " (in headless/SSH sessions without GUI keychain approval, retry with 'midbox tls trust --system')"
		}
		if detail != "" {
			return nil, fmt.Errorf("trust CA via %s failed: %w: %s%s", cmdStr, err, detail, hint)
		}
		return nil, fmt.Errorf("trust CA via %s failed: %w%s", cmdStr, err, hint)
	}

	status.Store = storeLabel
	status.Scope = scope
	status.Trusted = darwinVerifyCertTrusted(ctx, runner, status.CertPath)
	if !status.Trusted {
		return nil, fmt.Errorf("command %s completed but macOS still does not trust %s", cmdStr, status.CertPath)
	}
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

	useSystem := opts.System || status.Scope == "system"
	keychainPath, storeLabel, scope, err := darwinTargetKeychain(TrustOptions{System: useSystem})
	if err != nil {
		return nil, err
	}
	inKeychain := darwinKeychainHasCert(ctx, runner, keychainPath, status.Subject, status.FingerprintSHA1)
	if !status.Trusted && !inKeychain {
		return &TrustActionResult{
			TrustStatus: *status,
			Action:      "not_trusted",
		}, nil
	}

	var (
		cmdName     string
		cmdArgs     []string
		interactive bool
	)
	if useSystem {
		if os.Geteuid() == 0 {
			cmdName = "security"
			cmdArgs = []string{"remove-trusted-cert", "-d", status.CertPath}
		} else {
			cmdName = "sudo"
			cmdArgs = []string{"security", "remove-trusted-cert", "-d", status.CertPath}
			interactive = true
		}
	} else {
		cmdName = "security"
		cmdArgs = []string{"remove-trusted-cert", status.CertPath}
	}

	cmdStr := formatCommandLine(cmdName, cmdArgs...)
	if status.Trusted {
		if out, err := runner(ctx, interactive, cmdName, cmdArgs...); err != nil {
			detail := strings.TrimSpace(string(out))
			if detail != "" {
				return nil, fmt.Errorf("remove trust via %s failed: %w: %s", cmdStr, err, detail)
			}
			return nil, fmt.Errorf("remove trust via %s failed: %w", cmdStr, err)
		}
	}

	// Best-effort cleanup of the certificate record from the keychain itself.
	if inKeychain {
		if useSystem && os.Geteuid() != 0 {
			_, _ = runner(ctx, true, "sudo", "security", "delete-certificate", "-Z", status.FingerprintSHA1, keychainPath)
		} else {
			_, _ = runner(ctx, false, "security", "delete-certificate", "-Z", status.FingerprintSHA1, keychainPath)
		}
	}

	status.Store = storeLabel
	status.Scope = scope
	status.Trusted = false
	return &TrustActionResult{
		TrustStatus: *status,
		Action:      "untrusted",
		Command:     cmdStr,
	}, nil
}
