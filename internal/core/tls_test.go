package core

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestTLSManagerPersistenceAndDynamicSNI(t *testing.T) {
	dir := t.TempDir()

	mgr1, err := NewTLSManager(dir, "", "")
	if err != nil {
		t.Fatalf("NewTLSManager: %v", err)
	}
	if mgr1.CACertPath() == "" || len(mgr1.CACertPEM()) == 0 {
		t.Fatalf("expected persisted Dev CA cert")
	}
	wantCAPath := filepath.Join(dir, "_tls", "ca.crt")
	if mgr1.CACertPath() != wantCAPath {
		t.Fatalf("expected Dev CA path %q, got %q", wantCAPath, mgr1.CACertPath())
	}
	caPEM1 := string(mgr1.CACertPEM())

	// Reloading from the same DataDir reuses the exact same Root CA.
	mgr2, err := NewTLSManager(dir, "", "")
	if err != nil {
		t.Fatalf("reload NewTLSManager: %v", err)
	}
	if string(mgr2.CACertPEM()) != caPEM1 {
		t.Fatalf("expected Dev CA to persist across reloads")
	}

	// Dynamic SNI leaf cert validates strictly against Dev Root CA for arbitrary dev hostnames.
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(mgr2.CACertPEM()) {
		t.Fatalf("failed to append Dev CA PEM")
	}
	cfg := mgr2.ServerTLSConfig()
	leaf, err := cfg.GetCertificate(&tls.ClientHelloInfo{ServerName: "redis.dev.internal"})
	if err != nil {
		t.Fatalf("GetCertificate: %v", err)
	}
	parsedLeaf, err := x509.ParseCertificate(leaf.Certificate[0])
	if err != nil {
		t.Fatalf("parse leaf: %v", err)
	}
	if _, err := parsedLeaf.Verify(x509.VerifyOptions{
		DNSName: "redis.dev.internal",
		Roots:   pool,
	}); err != nil {
		t.Fatalf("leaf verification for custom SNI failed: %v", err)
	}

	// Verify static cert/key pair loading also works.
	staticCertPath := filepath.Join(dir, "static.crt")
	staticKeyPath := filepath.Join(dir, "static.key")
	leafKeyDER, err := x509.MarshalECPrivateKey(leaf.PrivateKey.(*ecdsa.PrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(staticCertPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf.Certificate[0]}), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(staticKeyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	staticMgr, err := NewTLSManager("", staticCertPath, staticKeyPath)
	if err != nil {
		t.Fatalf("static NewTLSManager: %v", err)
	}
	if staticMgr.CACertPath() != staticCertPath {
		t.Fatalf("unexpected static cert path: %q", staticMgr.CACertPath())
	}
}

func TestTLSManagerMigratesLegacyTLSDir(t *testing.T) {
	dir := t.TempDir()
	_, _, certPEM, keyPEM, err := generateDevCA()
	if err != nil {
		t.Fatalf("generateDevCA: %v", err)
	}
	legacyDir := filepath.Join(dir, "tls")
	if err := os.MkdirAll(legacyDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacyDir, "ca.crt"), certPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacyDir, "ca.key"), keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	mgr, err := NewTLSManager(dir, "", "")
	if err != nil {
		t.Fatalf("NewTLSManager migration: %v", err)
	}
	wantPath := filepath.Join(dir, "_tls", "ca.crt")
	if mgr.CACertPath() != wantPath {
		t.Fatalf("expected migrated CA path %q, got %q", wantPath, mgr.CACertPath())
	}
	if string(mgr.CACertPEM()) != string(certPEM) {
		t.Fatalf("expected migrated CA PEM to match legacy CA")
	}
	if _, err := os.Stat(wantPath); err != nil {
		t.Fatalf("expected migrated ca.crt on disk: %v", err)
	}
	if _, err := os.Stat(legacyDir); !os.IsNotExist(err) {
		t.Fatalf("expected empty legacy tls dir to be removed, stat err=%v", err)
	}
}

func TestAutoTLSListenerPlaintextTLSAndMTLS(t *testing.T) {
	mgr, err := NewTLSManager(t.TempDir(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(mgr.CACertPEM())

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln := WrapAutoTLSListener(rawLn, mgr.ServerTLSConfig())
	defer ln.Close()

	// Simple line-echo server handling both plaintext and TLS transparently.
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				r := bufio.NewReader(conn)
				line, err := r.ReadString('\n')
				if err != nil {
					return
				}
				_, _ = io.WriteString(conn, "ECHO:"+line)
			}(c)
		}
	}()

	addr := ln.Addr().String()

	// 1. Short plaintext command (< 6 bytes: "INFO\n" is 5 bytes) must never hang.
	plainConn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = plainConn.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = io.WriteString(plainConn, "INFO\n")
	plainResp, err := bufio.NewReader(plainConn).ReadString('\n')
	plainConn.Close()
	if err != nil || plainResp != "ECHO:INFO\n" {
		t.Fatalf("plaintext short command failed: resp=%q err=%v", plainResp, err)
	}

	// 2. Strict TLS connection with custom SNI verified against Dev Root CA.
	tlsConn, err := tls.Dial("tcp", addr, &tls.Config{
		RootCAs:    pool,
		ServerName: "custom.dev.local",
	})
	if err != nil {
		t.Fatalf("TLS dial failed: %v", err)
	}
	_ = tlsConn.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = io.WriteString(tlsConn, "PING\n")
	tlsResp, err := bufio.NewReader(tlsConn).ReadString('\n')
	tlsConn.Close()
	if err != nil || tlsResp != "ECHO:PING\n" {
		t.Fatalf("TLS echo failed: resp=%q err=%v", tlsResp, err)
	}

	// 3. Untrusted client mTLS certificate is permissively accepted (zero-auth dev mode).
	clientCert := generateSelfSignedClientCert(t)
	mtlsConn, err := tls.Dial("tcp", addr, &tls.Config{
		RootCAs:      pool,
		ServerName:   "localhost",
		Certificates: []tls.Certificate{clientCert},
	})
	if err != nil {
		t.Fatalf("mTLS dial with arbitrary client cert failed: %v", err)
	}
	_ = mtlsConn.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = io.WriteString(mtlsConn, "MTLS\n")
	mtlsResp, err := bufio.NewReader(mtlsConn).ReadString('\n')
	mtlsConn.Close()
	if err != nil || mtlsResp != "ECHO:MTLS\n" {
		t.Fatalf("mTLS echo failed: resp=%q err=%v", mtlsResp, err)
	}
}

func TestAutoTLSListenerWithHTTPServer(t *testing.T) {
	mgr, err := NewTLSManager(t.TempDir(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(mgr.CACertPEM())

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln := WrapAutoTLSListener(rawLn, mgr.ServerTLSConfig("http/1.1"))
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "ok-dual")
		}),
	}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	addr := ln.Addr().String()
	client := &http.Client{
		Timeout: 3 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: pool},
		},
	}

	for _, scheme := range []string{"http", "https"} {
		resp, err := client.Get(scheme + "://" + addr + "/ping")
		if err != nil {
			t.Fatalf("%s GET failed: %v", scheme, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || string(body) != "ok-dual" {
			t.Fatalf("%s GET unexpected: status=%d body=%q", scheme, resp.StatusCode, body)
		}
	}
}

func generateSelfSignedClientCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(999),
		Subject:      pkix.Name{CommonName: "random-dev-client"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
	}
}
