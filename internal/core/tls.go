package core

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/fsutil"
)

const (
	tlsClientHelloHeaderLen = 6
	maxLeafCertCacheEntries = 512
	tlsInternalDirName      = "_tls"
	legacyTLSDirName        = "tls"
)

// DefaultTLSDir returns the user-global directory storing MidBox's machine-wide Dev Root CA.
// It honors MIDBOX_TLS_DIR and defaults to ~/.midbox/tls (matching ~/.midbox/runtimes).
func DefaultTLSDir() string {
	if envDir := strings.TrimSpace(os.Getenv("MIDBOX_TLS_DIR")); envDir != "" {
		return filepath.Clean(envDir)
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return filepath.Join(os.TempDir(), "midbox-tls")
	}
	return filepath.Join(home, ".midbox", "tls")
}

// NewTLSManagerInDir initializes a TLSManager backed directly by <tlsDir>/ca.crt and <tlsDir>/ca.key
// (used for the user-global ~/.midbox/tls Dev Root CA so a single `midbox tls trust` works across
// every workspace, worktree, and ephemeral sandbox on the machine).
func NewTLSManagerInDir(tlsDir, certFile, keyFile string) (*TLSManager, error) {
	certFile = strings.TrimSpace(certFile)
	keyFile = strings.TrimSpace(keyFile)
	if certFile != "" || keyFile != "" {
		return NewTLSManager("", certFile, keyFile)
	}
	dir := strings.TrimSpace(tlsDir)
	if dir == "" {
		return NewTLSManager("", "", "")
	}
	return loadOrCreatePersistentCA(filepath.Clean(dir))
}

func loadOrCreatePersistentCA(tlsDir string) (*TLSManager, error) {
	m := &TLSManager{
		cache: make(map[string]*tls.Certificate),
	}
	caCertPath := filepath.Join(tlsDir, "ca.crt")
	caKeyPath := filepath.Join(tlsDir, "ca.key")
	if cert, key, certPEM, _, err := loadCAFromDisk(caCertPath, caKeyPath); err == nil {
		m.caCert = cert
		m.caKey = key
		m.caCertPEM = certPEM
		m.caCertPath = caCertPath
		return m, nil
	}

	if err := os.MkdirAll(tlsDir, 0o755); err != nil {
		return nil, fmt.Errorf("create tls dir %s: %w", tlsDir, err)
	}

	// Coordinate first-time CA generation across concurrent MidBox processes on the same machine.
	unlock := acquireCALock(filepath.Join(tlsDir, ".ca.lock"))
	defer unlock()

	if cert, key, certPEM, _, err := loadCAFromDisk(caCertPath, caKeyPath); err == nil {
		m.caCert = cert
		m.caKey = key
		m.caCertPEM = certPEM
		m.caCertPath = caCertPath
		return m, nil
	}

	cert, key, certPEM, keyPEM, err := generateDevCA()
	if err != nil {
		return nil, fmt.Errorf("generate dev CA: %w", err)
	}
	if err := writeFileAtomic(caKeyPath, keyPEM, 0o600); err != nil {
		return nil, fmt.Errorf("write dev CA key: %w", err)
	}
	if err := writeFileAtomic(caCertPath, certPEM, 0o644); err != nil {
		return nil, fmt.Errorf("write dev CA cert: %w", err)
	}
	m.caCert = cert
	m.caKey = key
	m.caCertPEM = certPEM
	m.caCertPath = caCertPath
	return m, nil
}

func acquireCALock(lockPath string) func() {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err == nil {
			_ = f.Close()
			return func() { _ = os.Remove(lockPath) }
		}
		if info, statErr := os.Stat(lockPath); statErr == nil && time.Since(info.ModTime()) > 10*time.Second {
			_ = os.Remove(lockPath)
			continue
		}
		time.Sleep(25 * time.Millisecond)
	}
	return func() {}
}

// TLSManager manages a persistent local Dev Root CA (or optional static cert/key pair)
// and dynamically mints SNI-matched leaf certificates on demand so every middleware and
// the console can accept both plaintext and TLS connections on the same port.
type TLSManager struct {
	staticCert *tls.Certificate

	caCert     *x509.Certificate
	caKey      *ecdsa.PrivateKey
	caCertPEM  []byte
	caCertPath string

	cacheMu sync.RWMutex
	cache   map[string]*tls.Certificate
}

// NewTLSManager initializes a TLSManager.
// If certFile and keyFile are both non-empty, that static certificate pair is loaded.
// Otherwise, a persistent ECDSA Dev Root CA is loaded from (or created under) <dataDir>/_tls/
// (automatically migrating legacy <dataDir>/tls/ when present) when dataDir is non-empty,
// or generated purely in memory when dataDir is empty.
func NewTLSManager(dataDir, certFile, keyFile string) (*TLSManager, error) {
	certFile = strings.TrimSpace(certFile)
	keyFile = strings.TrimSpace(keyFile)
	if certFile != "" || keyFile != "" {
		if certFile == "" || keyFile == "" {
			return nil, fmt.Errorf("tls_cert and tls_key must both be specified")
		}
		pair, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("load static tls keypair: %w", err)
		}
		pemBytes, _ := os.ReadFile(certFile)
		return &TLSManager{
			staticCert: &pair,
			caCertPEM:  pemBytes,
			caCertPath: certFile,
		}, nil
	}

	m := &TLSManager{
		cache: make(map[string]*tls.Certificate),
	}

	if strings.TrimSpace(dataDir) != "" {
		tlsDir := filepath.Join(dataDir, tlsInternalDirName)
		caCertPath := filepath.Join(tlsDir, "ca.crt")
		caKeyPath := filepath.Join(tlsDir, "ca.key")
		if cert, key, certPEM, _, err := loadCAFromDisk(caCertPath, caKeyPath); err == nil {
			m.caCert = cert
			m.caKey = key
			m.caCertPEM = certPEM
			m.caCertPath = caCertPath
			return m, nil
		}
		// Migrate legacy <dataDir>/tls/ CA so namespaces can safely use "tls" without collisions.
		legacyDir := filepath.Join(dataDir, legacyTLSDirName)
		legacyCertPath := filepath.Join(legacyDir, "ca.crt")
		legacyKeyPath := filepath.Join(legacyDir, "ca.key")
		if cert, key, certPEM, keyPEM, err := loadCAFromDisk(legacyCertPath, legacyKeyPath); err == nil {
			m.caCert = cert
			m.caKey = key
			m.caCertPEM = certPEM
			m.caCertPath = legacyCertPath
			if err := os.MkdirAll(tlsDir, 0o755); err == nil {
				if writeFileAtomic(caCertPath, certPEM, 0o644) == nil && writeFileAtomic(caKeyPath, keyPEM, 0o600) == nil {
					_ = os.Remove(legacyCertPath)
					_ = os.Remove(legacyKeyPath)
					_ = os.Remove(legacyDir) // only removes if empty
					m.caCertPath = caCertPath
				}
			}
			return m, nil
		}
		cert, key, certPEM, keyPEM, err := generateDevCA()
		if err != nil {
			return nil, fmt.Errorf("generate dev CA: %w", err)
		}
		if err := os.MkdirAll(tlsDir, 0o755); err == nil {
			_ = writeFileAtomic(caCertPath, certPEM, 0o644)
			_ = writeFileAtomic(caKeyPath, keyPEM, 0o600)
			m.caCertPath = caCertPath
		}
		m.caCert = cert
		m.caKey = key
		m.caCertPEM = certPEM
		return m, nil
	}

	cert, key, certPEM, _, err := generateDevCA()
	if err != nil {
		return nil, fmt.Errorf("generate in-memory dev CA: %w", err)
	}
	m.caCert = cert
	m.caKey = key
	m.caCertPEM = certPEM
	return m, nil
}

// CACertPath returns the on-disk PEM path of the Dev Root CA (or custom cert), if persisted.
func (m *TLSManager) CACertPath() string {
	if m == nil {
		return ""
	}
	return m.caCertPath
}

// CACertPEM returns the PEM-encoded Dev Root CA certificate bytes.
func (m *TLSManager) CACertPEM() []byte {
	if m == nil || len(m.caCertPEM) == 0 {
		return nil
	}
	cp := make([]byte, len(m.caCertPEM))
	copy(cp, m.caCertPEM)
	return cp
}

// ServerTLSConfig returns a permissive dev *tls.Config that accepts TLS 1.2+,
// dynamically mints SNI-matched leaf certificates, and accepts (without verifying)
// optional mTLS client certificates.
func (m *TLSManager) ServerTLSConfig(nextProtos ...string) *tls.Config {
	if m == nil {
		return DefaultServerTLSConfig(nextProtos...)
	}
	cfg := &tls.Config{
		MinVersion:     tls.VersionTLS12,
		ClientAuth:     tls.RequestClientCert,
		GetCertificate: m.getCertificate,
	}
	if len(nextProtos) > 0 {
		cfg.NextProtos = append([]string(nil), nextProtos...)
	}
	return cfg
}

func (m *TLSManager) getCertificate(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	if m.staticCert != nil {
		return m.staticCert, nil
	}

	sni := ""
	if hello != nil {
		sni = strings.ToLower(strings.TrimSpace(hello.ServerName))
	}
	cacheKey := sni
	if cacheKey == "" {
		cacheKey = "_default"
	}

	m.cacheMu.RLock()
	if cached, ok := m.cache[cacheKey]; ok {
		m.cacheMu.RUnlock()
		return cached, nil
	}
	m.cacheMu.RUnlock()

	cert, err := m.mintLeafCert(sni)
	if err != nil {
		return nil, err
	}

	m.cacheMu.Lock()
	if len(m.cache) >= maxLeafCertCacheEntries {
		clear(m.cache)
	}
	m.cache[cacheKey] = cert
	m.cacheMu.Unlock()
	return cert, nil
}

func (m *TLSManager) mintLeafCert(sni string) (*tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate leaf key: %w", err)
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, err
	}

	now := time.Now().UTC()
	cn := sni
	if cn == "" {
		cn = "localhost"
	}

	dnsSet := map[string]struct{}{
		"localhost":   {},
		"*.localhost": {},
	}
	ipList := []net.IP{
		net.ParseIP("127.0.0.1"),
		net.ParseIP("::1"),
	}
	if sni != "" {
		if ip := net.ParseIP(sni); ip != nil {
			if !ip.Equal(ipList[0]) && !ip.Equal(ipList[1]) {
				ipList = append(ipList, ip)
			}
		} else {
			dnsSet[sni] = struct{}{}
		}
	}
	dnsNames := make([]string, 0, len(dnsSet))
	for d := range dnsSet {
		dnsNames = append(dnsNames, d)
	}

	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   cn,
			Organization: []string{"MidBox Dev"},
		},
		NotBefore:             now.Add(-1 * time.Hour),
		NotAfter:              now.Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		DNSNames:              dnsNames,
		IPAddresses:           ipList,
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, m.caCert, &key.PublicKey, m.caKey)
	if err != nil {
		return nil, fmt.Errorf("sign leaf cert: %w", err)
	}

	return &tls.Certificate{
		Certificate: [][]byte{der, m.caCert.Raw},
		PrivateKey:  key,
	}, nil
}

var (
	defaultTLSOnce sync.Once
	defaultTLSMgr  *TLSManager
)

// DefaultServerTLSConfig returns a process-wide fallback *tls.Config backed by an
// in-memory Dev CA (used when a middleware is started directly without a Supervisor).
func DefaultServerTLSConfig(nextProtos ...string) *tls.Config {
	defaultTLSOnce.Do(func() {
		mgr, err := NewTLSManager("", "", "")
		if err == nil {
			defaultTLSMgr = mgr
		}
	})
	if defaultTLSMgr == nil {
		return nil
	}
	return defaultTLSMgr.ServerTLSConfig(nextProtos...)
}

// ResolveServerTLSConfig clones base if non-nil (applying optional nextProtos),
// or falls back to DefaultServerTLSConfig when base is nil.
func ResolveServerTLSConfig(base *tls.Config, nextProtos ...string) *tls.Config {
	if base == nil {
		return DefaultServerTLSConfig(nextProtos...)
	}
	cloned := base.Clone()
	if len(nextProtos) > 0 {
		cloned.NextProtos = append([]string(nil), nextProtos...)
	}
	return cloned
}

func generateDevCA() (*x509.Certificate, *ecdsa.PrivateKey, []byte, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, nil, nil, nil, err
	}

	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   "MidBox Local Dev Root CA",
			Organization: []string{"MidBox Dev"},
		},
		NotBefore:             now.Add(-1 * time.Hour),
		NotAfter:              now.Add(10 * 365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            1,
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, nil, nil, err
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return cert, key, certPEM, keyPEM, nil
}

func loadCAFromDisk(certPath, keyPath string) (*x509.Certificate, *ecdsa.PrivateKey, []byte, []byte, error) {
	certPEM, err := os.ReadFile(certPath)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	keyPEM, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	cBlock, _ := pem.Decode(certPEM)
	if cBlock == nil {
		return nil, nil, nil, nil, errors.New("invalid CA cert pem")
	}
	cert, err := x509.ParseCertificate(cBlock.Bytes)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if !cert.IsCA || time.Now().Add(30*24*time.Hour).After(cert.NotAfter) {
		return nil, nil, nil, nil, errors.New("CA cert expired or invalid")
	}
	kBlock, _ := pem.Decode(keyPEM)
	if kBlock == nil {
		return nil, nil, nil, nil, errors.New("invalid CA key pem")
	}
	key, err := x509.ParseECPrivateKey(kBlock.Bytes)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	return cert, key, certPEM, keyPEM, nil
}

func randomSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	n, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, err
	}
	if n.Sign() == 0 {
		return big.NewInt(1), nil
	}
	return n, nil
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	return fsutil.AtomicWriteFile(path, data, perm)
}

// IsTLSClientHello inspects the first 6 bytes of a TCP stream and returns true
// when they match a TLS record header carrying a ClientHello handshake message.
func IsTLSClientHello(b []byte) bool {
	if len(b) < tlsClientHelloHeaderLen {
		return false
	}
	// ContentType Handshake (22 = 0x16), Legacy Version 0x03 0x00..0x04
	if b[0] != 0x16 || b[1] != 0x03 || b[2] > 0x04 {
		return false
	}
	recLen := binary.BigEndian.Uint16(b[3:5])
	if recLen < 38 || recLen > 16384 {
		return false
	}
	// HandshakeType ClientHello (1)
	return b[5] == 0x01
}

// PrefixConn replays an already-read byte prefix before reading from the underlying net.Conn.
type PrefixConn struct {
	net.Conn
	prefix []byte
}

// NewPrefixConn wraps conn so Reads first drain prefix before reading from conn.
func NewPrefixConn(conn net.Conn, prefix []byte) net.Conn {
	if len(prefix) == 0 {
		return conn
	}
	cp := make([]byte, len(prefix))
	copy(cp, prefix)
	return &PrefixConn{Conn: conn, prefix: cp}
}

func (c *PrefixConn) Read(p []byte) (int, error) {
	if len(c.prefix) > 0 {
		n := copy(p, c.prefix)
		c.prefix = c.prefix[n:]
		return n, nil
	}
	return c.Conn.Read(p)
}

// AutoTLSListener wraps a TCP net.Listener so every accepted connection transparently
// auto-detects TLS vs plaintext on its first Read without blocking Accept().
type AutoTLSListener struct {
	net.Listener
	tlsCfg *tls.Config
}

// WrapAutoTLSListener wraps ln to accept both plaintext and TLS connections on the same port.
// If tlsCfg is nil, ln is returned unchanged.
func WrapAutoTLSListener(ln net.Listener, tlsCfg *tls.Config) net.Listener {
	if ln == nil || tlsCfg == nil {
		return ln
	}
	return &AutoTLSListener{
		Listener: ln,
		tlsCfg:   tlsCfg,
	}
}

func (l *AutoTLSListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	return &autoTLSConn{
		raw:    conn,
		tlsCfg: l.tlsCfg,
	}, nil
}

type autoTLSConn struct {
	raw    net.Conn
	tlsCfg *tls.Config

	detectOnce sync.Once
	detectErr  error
	active     atomic.Pointer[net.Conn]
}

func (c *autoTLSConn) ensureDetected() (net.Conn, error) {
	c.detectOnce.Do(func() {
		var buf [tlsClientHelloHeaderLen]byte
		// Single Read returns immediately on >= 1 byte so short plaintext commands
		// (e.g. 5-byte Redis inline "INFO\n") never block waiting for 6 bytes.
		n, err := c.raw.Read(buf[:])
		if n == 0 {
			c.detectErr = err
			return
		}
		// Fast path: first byte is not 0x16 -> guaranteed plaintext.
		if buf[0] != 0x16 {
			pc := NewPrefixConn(c.raw, buf[:n])
			c.active.Store(&pc)
			return
		}
		// Byte 0 is 0x16 (potential TLS Handshake): collect up to 6 bytes to confirm ClientHello.
		total := n
		for total < tlsClientHelloHeaderLen && err == nil {
			var k int
			k, err = c.raw.Read(buf[total:])
			total += k
		}
		pc := NewPrefixConn(c.raw, buf[:total])
		if IsTLSClientHello(buf[:total]) {
			var wrapped net.Conn = tls.Server(pc, c.tlsCfg)
			c.active.Store(&wrapped)
			return
		}
		c.active.Store(&pc)
	})

	if ptr := c.active.Load(); ptr != nil {
		return *ptr, nil
	}
	if c.detectErr != nil {
		return nil, c.detectErr
	}
	return nil, io.EOF
}

func (c *autoTLSConn) Read(p []byte) (int, error) {
	conn, err := c.ensureDetected()
	if err != nil {
		return 0, err
	}
	return conn.Read(p)
}

func (c *autoTLSConn) Write(p []byte) (int, error) {
	if ptr := c.active.Load(); ptr != nil {
		return (*ptr).Write(p)
	}
	return c.raw.Write(p)
}

func (c *autoTLSConn) Close() error {
	if ptr := c.active.Load(); ptr != nil {
		return (*ptr).Close()
	}
	return c.raw.Close()
}

func (c *autoTLSConn) IsTLS() bool {
	if ptr := c.active.Load(); ptr != nil {
		_, ok := (*ptr).(*tls.Conn)
		return ok
	}
	return false
}

// IsTLSConn reports whether conn is a TLS connection, including lazy AutoTLSListener connections
// once their first Read has completed.
func IsTLSConn(conn net.Conn) bool {
	if conn == nil {
		return false
	}
	if _, ok := conn.(*tls.Conn); ok {
		return true
	}
	if detector, ok := conn.(interface{ IsTLS() bool }); ok {
		return detector.IsTLS()
	}
	return false
}

func (c *autoTLSConn) LocalAddr() net.Addr                { return c.raw.LocalAddr() }
func (c *autoTLSConn) RemoteAddr() net.Addr               { return c.raw.RemoteAddr() }
func (c *autoTLSConn) SetDeadline(t time.Time) error      { return c.raw.SetDeadline(t) }
func (c *autoTLSConn) SetReadDeadline(t time.Time) error  { return c.raw.SetReadDeadline(t) }
func (c *autoTLSConn) SetWriteDeadline(t time.Time) error { return c.raw.SetWriteDeadline(t) }
