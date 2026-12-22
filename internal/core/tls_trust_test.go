package core

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestLoadCertInfo(t *testing.T) {
	tlsDir := t.TempDir()
	t.Setenv("MIDBOX_TLS_DIR", tlsDir)
	if got := DefaultTLSDir(); got != tlsDir {
		t.Fatalf("DefaultTLSDir=%q want %q", got, tlsDir)
	}
	mgr, err := NewTLSManagerInDir(tlsDir, "", "")
	if err != nil {
		t.Fatalf("NewTLSManagerInDir: %v", err)
	}
	// Reloading from the same global dir must reuse the exact same CA cert.
	mgr2, err := NewTLSManagerInDir(tlsDir, "", "")
	if err != nil {
		t.Fatalf("reload NewTLSManagerInDir: %v", err)
	}
	if string(mgr.CACertPEM()) != string(mgr2.CACertPEM()) {
		t.Fatalf("expected reloaded global CA PEM to match")
	}
	info, cert, err := LoadCertInfo(mgr.CACertPath())
	if err != nil {
		t.Fatalf("LoadCertInfo: %v", err)
	}
	if !info.IsCA || !cert.IsCA {
		t.Fatalf("expected IsCA=true")
	}
	if info.Subject != "MidBox Local Dev Root CA" {
		t.Fatalf("unexpected subject: %q", info.Subject)
	}
	if len(info.FingerprintSHA256) != 64 {
		t.Fatalf("expected 64-char sha256 hex, got %q", info.FingerprintSHA256)
	}
	if len(info.FingerprintSHA1) != 40 {
		t.Fatalf("expected 40-char sha1 hex, got %q", info.FingerprintSHA1)
	}
}

func TestTrustCACertRejectsNonCA(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(42),
		Subject:               pkix.Name{CommonName: "leaf.localhost"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		BasicConstraintsValid: true,
		IsCA:                  false,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	leafPath := filepath.Join(t.TempDir(), "leaf.crt")
	if err := os.WriteFile(leafPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		t.Fatalf("write leaf cert: %v", err)
	}

	noopRunner := func(_ context.Context, _ bool, _ string, _ ...string) ([]byte, error) {
		return nil, errors.New("not found")
	}
	_, err = trustCACertWithRunner(context.Background(), leafPath, TrustOptions{}, noopRunner)
	if err == nil || !strings.Contains(err.Error(), "not a CA certificate") {
		t.Fatalf("expected non-CA error, got %v", err)
	}
}

func TestTrustAndUntrustLifecycleWithMockRunner(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "windows" {
		t.Skip("mock keychain/certutil runner test targets darwin/windows")
	}

	mgr, err := NewTLSManager(t.TempDir(), "", "")
	if err != nil {
		t.Fatalf("NewTLSManager: %v", err)
	}
	info, _, err := LoadCertInfo(mgr.CACertPath())
	if err != nil {
		t.Fatalf("LoadCertInfo: %v", err)
	}

	inKeychain := false
	verifiedTrusted := false
	var sawInteractiveSudo bool
	runner := func(_ context.Context, interactive bool, name string, args ...string) ([]byte, error) {
		cmdLine := formatCommandLine(name, args...)
		if name == "sudo" && interactive {
			sawInteractiveSudo = true
		}

		switch {
		case name == "security" && len(args) > 0 && args[0] == "verify-cert":
			if verifiedTrusted {
				return []byte("...certificate verification successful.\n"), nil
			}
			return []byte("Cert Verify Result: CSSMERR_TP_NOT_TRUSTED\n"), errors.New("exit status 1")
		case name == "security" && len(args) > 0 && args[0] == "find-certificate":
			if inKeychain {
				return []byte("SHA-1 hash: " + info.FingerprintSHA1 + "\n"), nil
			}
			return nil, errors.New("exit status 44")
		case (name == "security" && len(args) > 0 && args[0] == "add-trusted-cert") ||
			(name == "sudo" && len(args) > 1 && args[1] == "add-trusted-cert"):
			inKeychain = true
			verifiedTrusted = true
			return nil, nil
		case (name == "security" && len(args) > 0 && args[0] == "remove-trusted-cert") ||
			(name == "sudo" && len(args) > 1 && args[1] == "remove-trusted-cert"):
			verifiedTrusted = false
			return nil, nil
		case (name == "security" && len(args) > 0 && args[0] == "delete-certificate") ||
			(name == "sudo" && len(args) > 1 && args[1] == "delete-certificate"):
			inKeychain = false
			return nil, nil
		case name == "certutil" && strings.Contains(cmdLine, "-verifystore"):
			if verifiedTrusted {
				return []byte("Cert Hash(sha1): " + info.FingerprintSHA1 + "\n"), nil
			}
			return nil, errors.New("not found")
		case name == "certutil" && strings.Contains(cmdLine, "-addstore"):
			inKeychain = true
			verifiedTrusted = true
			return []byte("CertUtil: -addstore command completed successfully."), nil
		case name == "certutil" && strings.Contains(cmdLine, "-delstore"):
			inKeychain = false
			verifiedTrusted = false
			return []byte("CertUtil: -delstore command completed successfully."), nil
		default:
			return nil, nil
		}
	}

	ctx := context.Background()

	// 1. Initial status is not trusted.
	st, err := checkTrustStatusWithRunner(ctx, mgr.CACertPath(), TrustOptions{}, runner)
	if err != nil {
		t.Fatalf("initial status: %v", err)
	}
	if st.Trusted {
		t.Fatalf("expected Trusted=false initially")
	}

	// 1b. On macOS, a cert present in keychain but denied/unverified MUST report Trusted=false.
	if runtime.GOOS == "darwin" {
		inKeychain = true
		verifiedTrusted = false
		stDenied, err := checkTrustStatusWithRunner(ctx, mgr.CACertPath(), TrustOptions{}, runner)
		if err != nil {
			t.Fatalf("denied status: %v", err)
		}
		if stDenied.Trusted {
			t.Fatalf("expected Trusted=false when verify-cert fails even if cert is in keychain")
		}
		inKeychain = false
	}

	// 2. First trust installs into store.
	res, err := trustCACertWithRunner(ctx, mgr.CACertPath(), TrustOptions{}, runner)
	if err != nil {
		t.Fatalf("first trust: %v", err)
	}
	if res.Action != "trusted" || !res.Trusted {
		t.Fatalf("expected action=trusted trusted=true, got %+v", res)
	}

	// 3. Second trust is idempotent.
	res2, err := trustCACertWithRunner(ctx, mgr.CACertPath(), TrustOptions{}, runner)
	if err != nil {
		t.Fatalf("second trust: %v", err)
	}
	if res2.Action != "already_trusted" || !res2.Trusted {
		t.Fatalf("expected action=already_trusted, got %+v", res2)
	}

	// 4. Untrust removes from store.
	unres, err := untrustCACertWithRunner(ctx, mgr.CACertPath(), TrustOptions{}, runner)
	if err != nil {
		t.Fatalf("untrust: %v", err)
	}
	if unres.Action != "untrusted" || unres.Trusted {
		t.Fatalf("expected action=untrusted trusted=false, got %+v", unres)
	}

	// 5. Second untrust is idempotent.
	unres2, err := untrustCACertWithRunner(ctx, mgr.CACertPath(), TrustOptions{}, runner)
	if err != nil {
		t.Fatalf("second untrust: %v", err)
	}
	if unres2.Action != "not_trusted" || unres2.Trusted {
		t.Fatalf("expected action=not_trusted, got %+v", unres2)
	}

	// 6. On macOS non-root, System trust must run sudo interactively so TTY prompts work.
	if runtime.GOOS == "darwin" && os.Geteuid() != 0 {
		if _, err := trustCACertWithRunner(ctx, mgr.CACertPath(), TrustOptions{System: true}, runner); err != nil {
			t.Fatalf("system trust: %v", err)
		}
		if !sawInteractiveSudo {
			t.Fatalf("expected sudo to run in interactive mode on macOS --system")
		}
	}
}
