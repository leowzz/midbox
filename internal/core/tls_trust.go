package core

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
)

// TrustOptions controls how the Dev Root CA is checked, installed, or removed
// from the operating system certificate trust store.
type TrustOptions struct {
	// System installs into or removes from the machine-wide trust store
	// (macOS System Keychain, Windows LocalMachine Root, Linux system CA store)
	// instead of the per-user trust store where applicable.
	System bool
}

// CertInfo describes parsed metadata of a local Dev Root CA PEM certificate.
type CertInfo struct {
	CertPath          string    `json:"cert_path"`
	Subject           string    `json:"subject"`
	Issuer            string    `json:"issuer"`
	IsCA              bool      `json:"is_ca"`
	NotBefore         time.Time `json:"not_before"`
	NotAfter          time.Time `json:"not_after"`
	FingerprintSHA256 string    `json:"fingerprint_sha256"`
	FingerprintSHA1   string    `json:"fingerprint_sha1"`
}

// TrustStatus reports whether a certificate is currently trusted by the OS store.
type TrustStatus struct {
	CertInfo
	Store   string `json:"store"`
	Scope   string `json:"scope"` // "user" | "system"
	Trusted bool   `json:"trusted"`
}

// TrustActionResult summarizes a trust or untrust operation.
type TrustActionResult struct {
	TrustStatus
	Action  string `json:"action"`            // "trusted" | "already_trusted" | "untrusted" | "not_trusted"
	Command string `json:"command,omitempty"` // primary OS command invoked, if any
}

// trustCmdRunner executes OS trust store commands.
// When interactive is true, stdin/stdout/stderr are attached directly to the user's
// terminal so privilege prompts (such as sudo password or Touch ID) are never buffered.
type trustCmdRunner func(ctx context.Context, interactive bool, name string, args ...string) ([]byte, error)

var defaultTrustRunner trustCmdRunner = func(ctx context.Context, interactive bool, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	if interactive {
		cmd.Stdin = os.Stdin
		cmd.Stdout = os.Stderr
		cmd.Stderr = os.Stderr
		return nil, cmd.Run()
	}
	return cmd.CombinedOutput()
}

// LoadCertInfo reads a PEM certificate from certPath and parses its metadata and fingerprints.
func LoadCertInfo(certPath string) (*CertInfo, *x509.Certificate, error) {
	cleanPath := strings.TrimSpace(certPath)
	if cleanPath == "" {
		return nil, nil, fmt.Errorf("certificate path is required")
	}
	pemBytes, err := os.ReadFile(cleanPath)
	if err != nil {
		return nil, nil, fmt.Errorf("read certificate %s: %w", cleanPath, err)
	}
	block, _ := pem.Decode(pemBytes)
	if block == nil || block.Type != "CERTIFICATE" {
		return nil, nil, fmt.Errorf("invalid PEM certificate in %s", cleanPath)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return nil, nil, fmt.Errorf("parse X.509 certificate %s: %w", cleanPath, err)
	}

	sum256 := sha256.Sum256(cert.Raw)
	sum1 := sha1.Sum(cert.Raw)
	subject := strings.TrimSpace(cert.Subject.CommonName)
	if subject == "" {
		subject = cert.Subject.String()
	}
	issuer := strings.TrimSpace(cert.Issuer.CommonName)
	if issuer == "" {
		issuer = cert.Issuer.String()
	}

	info := &CertInfo{
		CertPath:          cleanPath,
		Subject:           subject,
		Issuer:            issuer,
		IsCA:              cert.IsCA,
		NotBefore:         cert.NotBefore.UTC(),
		NotAfter:          cert.NotAfter.UTC(),
		FingerprintSHA256: strings.ToUpper(hex.EncodeToString(sum256[:])),
		FingerprintSHA1:   strings.ToUpper(hex.EncodeToString(sum1[:])),
	}
	return info, cert, nil
}

// CheckTrustStatus inspects whether the certificate at certPath is currently trusted
// in the operating system trust store.
func CheckTrustStatus(ctx context.Context, certPath string, opts TrustOptions) (*TrustStatus, error) {
	return checkTrustStatusWithRunner(ctx, certPath, opts, defaultTrustRunner)
}

// TrustCACert installs the Dev Root CA at certPath into the OS certificate trust store.
// It is idempotent: if already trusted, no store mutation is performed.
func TrustCACert(ctx context.Context, certPath string, opts TrustOptions) (*TrustActionResult, error) {
	return trustCACertWithRunner(ctx, certPath, opts, defaultTrustRunner)
}

// UntrustCACert removes the Dev Root CA at certPath from the OS certificate trust store.
// It is idempotent: if not present/trusted, it succeeds with action="not_trusted".
func UntrustCACert(ctx context.Context, certPath string, opts TrustOptions) (*TrustActionResult, error) {
	return untrustCACertWithRunner(ctx, certPath, opts, defaultTrustRunner)
}

func formatCommandLine(name string, args ...string) string {
	parts := make([]string, 0, len(args)+1)
	parts = append(parts, name)
	for _, a := range args {
		if strings.ContainsAny(a, " \t'\"") {
			parts = append(parts, fmt.Sprintf("%q", a))
		} else {
			parts = append(parts, a)
		}
	}
	return strings.Join(parts, " ")
}

func normalizeHexFingerprint(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') {
			if c >= 'a' && c <= 'f' {
				c = c - 'a' + 'A'
			}
			b.WriteByte(c)
		}
	}
	return b.String()
}
