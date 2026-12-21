package postgres

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/fsutil"
)

const (
	pgDurabilitySafe = "safe"
	pgDurabilityFast = "fast"
)

func normalizePGDurability(v string) string {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case pgDurabilityFast:
		return pgDurabilityFast
	default:
		return pgDurabilitySafe
	}
}

type pgConfParams struct {
	Host                   string
	Port                   int
	SharedBuffers          string
	MaxConnections         int
	Durability             string
	SSLEnabled             bool
	SharedPreloadLibraries []string
	DynamicLibraryPath     string
	ExtensionControlPath   string
	CustomConf             []pgConfKV
}

func renderPostgresConf(p pgConfParams) string {
	listenAddr := strings.TrimSpace(p.Host)
	if listenAddr == "" || listenAddr == "0.0.0.0" || listenAddr == "::" {
		listenAddr = "*"
	}
	port := p.Port
	if port <= 0 {
		port = 5432
	}
	sharedBuffers := strings.TrimSpace(p.SharedBuffers)
	if sharedBuffers == "" {
		sharedBuffers = "32MB"
	}
	maxConns := p.MaxConnections
	if maxConns < 5 {
		maxConns = 50
	}

	durability := normalizePGDurability(p.Durability)

	var b strings.Builder
	b.WriteString("# MidBox managed PostgreSQL configuration\n")
	fmt.Fprintf(&b, "listen_addresses = '%s'\n", escapePGConfString(listenAddr))
	fmt.Fprintf(&b, "port = %d\n", port)
	b.WriteString("unix_socket_directories = ''\n")
	fmt.Fprintf(&b, "shared_buffers = '%s'\n", escapePGConfString(sharedBuffers))
	fmt.Fprintf(&b, "max_connections = %d\n", maxConns)
	if durability == pgDurabilityFast {
		b.WriteString("fsync = off\n")
		b.WriteString("synchronous_commit = off\n")
		b.WriteString("full_page_writes = off\n")
	} else {
		b.WriteString("fsync = on\n")
		b.WriteString("synchronous_commit = on\n")
		b.WriteString("full_page_writes = on\n")
	}
	b.WriteString("logging_collector = off\n")
	b.WriteString("log_min_messages = warning\n")
	b.WriteString("log_checkpoints = off\n")
	b.WriteString("log_connections = off\n")
	b.WriteString("log_disconnections = off\n")
	b.WriteString("lc_messages = 'C'\n")
	if p.SSLEnabled {
		b.WriteString("ssl = on\n")
		b.WriteString("ssl_cert_file = 'server.crt'\n")
		b.WriteString("ssl_key_file = 'server.key'\n")
	} else {
		b.WriteString("ssl = off\n")
	}
	if len(p.SharedPreloadLibraries) > 0 {
		fmt.Fprintf(&b, "shared_preload_libraries = '%s'\n", escapePGConfString(strings.Join(p.SharedPreloadLibraries, ",")))
	}
	if strings.TrimSpace(p.DynamicLibraryPath) != "" {
		fmt.Fprintf(&b, "dynamic_library_path = '%s'\n", escapePGConfString(p.DynamicLibraryPath))
	}
	if strings.TrimSpace(p.ExtensionControlPath) != "" {
		fmt.Fprintf(&b, "extension_control_path = '%s'\n", escapePGConfString(p.ExtensionControlPath))
	}
	for _, kv := range p.CustomConf {
		fmt.Fprintf(&b, "%s = %s\n", kv.Key, formatCustomConfValue(kv.Value))
	}
	return b.String()
}

func renderPGHBA() string {
	return strings.Join([]string{
		"# MidBox managed pg_hba.conf (zero-auth local dev contract)",
		"# TYPE  DATABASE        USER            ADDRESS                 METHOD",
		"local   all             all                                     trust",
		"host    all             all             127.0.0.1/32            trust",
		"host    all             all             ::1/128                 trust",
		"host    all             all             0.0.0.0/0               trust",
		"host    all             all             ::/0                    trust",
		"",
	}, "\n")
}

func writeConfigFiles(activeDir string, p pgConfParams, tlsCfg *tls.Config) (bool, error) {
	sslEnabled := false
	resolvedTLS := core.ResolveServerTLSConfig(tlsCfg)
	if resolvedTLS != nil {
		if ok, err := exportTLSMaterial(resolvedTLS, p.Host, activeDir); err == nil && ok {
			sslEnabled = true
		}
	}
	p.SSLEnabled = sslEnabled

	confPath := filepath.Join(activeDir, "postgresql.conf")
	if err := writeFileAtomic(confPath, []byte(renderPostgresConf(p)), 0o600); err != nil {
		return false, fmt.Errorf("write postgresql.conf: %w", err)
	}

	hbaPath := filepath.Join(activeDir, "pg_hba.conf")
	if err := writeFileAtomic(hbaPath, []byte(renderPGHBA()), 0o600); err != nil {
		return false, fmt.Errorf("write pg_hba.conf: %w", err)
	}
	return sslEnabled, nil
}

func exportTLSMaterial(tlsCfg *tls.Config, host, activeDir string) (bool, error) {
	cert, err := resolveLeafCertificate(tlsCfg, host)
	if err != nil || cert == nil || len(cert.Certificate) == 0 || cert.PrivateKey == nil {
		return false, err
	}

	var certBuf bytes.Buffer
	for _, der := range cert.Certificate {
		if err := pem.Encode(&certBuf, &pem.Block{Type: "CERTIFICATE", Bytes: der}); err != nil {
			return false, fmt.Errorf("encode server certificate PEM: %w", err)
		}
	}

	keyDER, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		return false, fmt.Errorf("marshal TLS private key: %w", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})

	certPath := filepath.Join(activeDir, "server.crt")
	keyPath := filepath.Join(activeDir, "server.key")

	if err := writeFileAtomic(certPath, certBuf.Bytes(), 0o644); err != nil {
		return false, fmt.Errorf("write server.crt: %w", err)
	}
	if err := writeFileAtomic(keyPath, keyPEM, 0o600); err != nil {
		return false, fmt.Errorf("write server.key: %w", err)
	}
	// Ensure strict 0600 permissions required by PostgreSQL for server.key.
	_ = os.Chmod(keyPath, 0o600)
	return true, nil
}

func resolveLeafCertificate(tlsCfg *tls.Config, host string) (*tls.Certificate, error) {
	if tlsCfg == nil {
		return nil, errors.New("nil tls config")
	}
	if len(tlsCfg.Certificates) > 0 {
		c := tlsCfg.Certificates[0]
		return &c, nil
	}
	if tlsCfg.GetCertificate != nil {
		sni := strings.TrimSpace(host)
		if sni == "" || sni == "0.0.0.0" || sni == "::" {
			sni = "localhost"
		}
		return tlsCfg.GetCertificate(&tls.ClientHelloInfo{ServerName: sni})
	}
	return nil, errors.New("tls config has no certificate source")
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	return fsutil.AtomicWriteFile(path, data, perm)
}

func escapePGConfString(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `'`, `''`)
	s = strings.ReplaceAll(s, "\n", "")
	s = strings.ReplaceAll(s, "\r", "")
	return s
}
