package mysql

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"

	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/fsutil"
)

const (
	mysqlDurabilitySafe = "safe"
	mysqlDurabilityFast = "fast"
)

type mysqlConfKV struct {
	Key   string
	Value string
}

var validMySQLConfKeyRe = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_-]{0,63}$`)

func normalizeMySQLDurability(v string) string {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case mysqlDurabilityFast:
		return mysqlDurabilityFast
	default:
		return mysqlDurabilitySafe
	}
}

func parseCustomMySQLConf(raw string) ([]mysqlConfKV, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	// Split on newlines or semicolons.
	lines := strings.FieldsFunc(trimmed, func(r rune) bool {
		return r == '\n' || r == '\r' || r == ';'
	})
	out := make([]mysqlConfKV, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		eq := strings.IndexByte(line, '=')
		if eq <= 0 {
			return nil, fmt.Errorf("invalid custom_conf directive %q (expected key = value)", line)
		}
		key := strings.TrimSpace(line[:eq])
		val := strings.TrimSpace(line[eq+1:])
		if !validMySQLConfKeyRe.MatchString(key) {
			return nil, fmt.Errorf("invalid custom_conf key %q", key)
		}
		if strings.ContainsAny(val, "\r\n") {
			return nil, fmt.Errorf("invalid custom_conf value for %q", key)
		}
		out = append(out, mysqlConfKV{Key: key, Value: val})
	}
	return out, nil
}

type mysqlConfParams struct {
	BaseDir        string
	DataDir        string
	LcMessagesDir  string
	SocketPath     string
	PIDPath        string
	Host           string
	Port           int
	BufferPoolSize string
	MaxConnections int
	Durability     string
	SQLMode        string
	SSLEnabled     bool
	CustomConf     []mysqlConfKV
}

// shortSocketPath computes a deterministic Unix socket path under os.TempDir()
// that stays strictly below macOS's 104-byte sun_path limit regardless of how
// deeply nested activeDir is.
func shortSocketPath(activeDir string) string {
	if runtime.GOOS == "windows" {
		return ""
	}
	sum := sha256.Sum256([]byte(filepath.Clean(activeDir)))
	return filepath.Join(os.TempDir(), "midbox-mysql-"+hex.EncodeToString(sum[:8])+".sock")
}

// detectLcMessagesDir locates the directory containing english/errmsg.sys
// inside a MySQL runtime installation (official tarball or system package).
func detectLcMessagesDir(baseDir string) string {
	candidates := []string{
		filepath.Join(baseDir, "share"),
		filepath.Join(baseDir, "share", "mysql"),
		filepath.Join(baseDir, "share", "mysql-8.4"),
		filepath.Join(baseDir, "share", "mysql-8.0"),
		filepath.Join(baseDir, "share", "mysql-5.7"),
	}
	for _, dir := range candidates {
		if _, err := os.Stat(filepath.Join(dir, "english", "errmsg.sys")); err == nil {
			return dir
		}
		if _, err := os.Stat(filepath.Join(dir, "errmsg.sys")); err == nil {
			return dir
		}
	}
	return ""
}

func renderMySQLConf(p mysqlConfParams) string {
	bindAddr := strings.TrimSpace(p.Host)
	if bindAddr == "" {
		bindAddr = "127.0.0.1"
	}
	port := p.Port
	if port <= 0 {
		port = 3306
	}
	bufPool := strings.TrimSpace(p.BufferPoolSize)
	if bufPool == "" {
		bufPool = defaultMySQLBufferPool
	}
	maxConns := p.MaxConnections
	if maxConns < 5 {
		maxConns = defaultMySQLMaxConns
	}
	durability := normalizeMySQLDurability(p.Durability)

	var b strings.Builder
	b.WriteString("# MidBox managed MySQL configuration\n")
	b.WriteString("[mysqld]\n")
	if p.BaseDir != "" {
		fmt.Fprintf(&b, "basedir = %s\n", formatMySQLPath(p.BaseDir))
	}
	fmt.Fprintf(&b, "datadir = %s\n", formatMySQLPath(p.DataDir))
	if p.LcMessagesDir != "" {
		fmt.Fprintf(&b, "lc-messages-dir = %s\n", formatMySQLPath(p.LcMessagesDir))
	}
	if p.SocketPath != "" {
		fmt.Fprintf(&b, "socket = %s\n", formatMySQLPath(p.SocketPath))
	}
	if p.PIDPath != "" {
		fmt.Fprintf(&b, "pid-file = %s\n", formatMySQLPath(p.PIDPath))
	}
	fmt.Fprintf(&b, "bind-address = %s\n", bindAddr)
	fmt.Fprintf(&b, "port = %d\n", port)
	b.WriteString("skip-name-resolve = ON\n")
	b.WriteString("character-set-server = utf8mb4\n")
	b.WriteString("collation-server = utf8mb4_unicode_ci\n")
	b.WriteString("performance_schema = OFF\n")
	b.WriteString("loose_mysqlx = OFF\n")
	b.WriteString("loose_skip_log_bin = ON\n")
	b.WriteString("loose_mysql_native_password = ON\n")
	b.WriteString("explicit_defaults_for_timestamp = ON\n")
	b.WriteString("log_error_verbosity = 2\n")
	fmt.Fprintf(&b, "innodb_buffer_pool_size = %s\n", bufPool)
	fmt.Fprintf(&b, "max_connections = %d\n", maxConns)

	if durability == mysqlDurabilityFast {
		b.WriteString("innodb_flush_log_at_trx_commit = 0\n")
		b.WriteString("innodb_doublewrite = 0\n")
	} else {
		b.WriteString("innodb_flush_log_at_trx_commit = 1\n")
	}

	if strings.TrimSpace(p.SQLMode) != "" {
		fmt.Fprintf(&b, "sql_mode = %s\n", strings.TrimSpace(p.SQLMode))
	}

	if p.SSLEnabled {
		fmt.Fprintf(&b, "ssl-cert = %s\n", formatMySQLPath(filepath.Join(p.DataDir, "server.crt")))
		fmt.Fprintf(&b, "ssl-key = %s\n", formatMySQLPath(filepath.Join(p.DataDir, "server.key")))
	} else {
		b.WriteString("loose_skip_ssl = ON\n")
	}

	for _, kv := range p.CustomConf {
		fmt.Fprintf(&b, "%s = %s\n", kv.Key, kv.Value)
	}
	return b.String()
}

// renderInitSQL generates an idempotent bootstrap SQL script passed to mysqld
// via --init-file so zero-auth local dev access and the default database are
// guaranteed before any client connects (even with skip-name-resolve = ON).
func renderInitSQL(username, database string) string {
	var b strings.Builder
	b.WriteString("CREATE USER IF NOT EXISTS 'root'@'%' IDENTIFIED BY '';\n")
	b.WriteString("GRANT ALL PRIVILEGES ON *.* TO 'root'@'%' WITH GRANT OPTION;\n")
	if username != "" && !strings.EqualFold(username, "root") {
		uLit := quoteLiteral(username)
		fmt.Fprintf(&b, "CREATE USER IF NOT EXISTS %s@'%%' IDENTIFIED BY '';\n", uLit)
		fmt.Fprintf(&b, "GRANT ALL PRIVILEGES ON *.* TO %s@'%%' WITH GRANT OPTION;\n", uLit)
		fmt.Fprintf(&b, "CREATE USER IF NOT EXISTS %s@'localhost' IDENTIFIED BY '';\n", uLit)
		fmt.Fprintf(&b, "GRANT ALL PRIVILEGES ON *.* TO %s@'localhost' WITH GRANT OPTION;\n", uLit)
	}
	b.WriteString("FLUSH PRIVILEGES;\n")
	if database != "" {
		fmt.Fprintf(&b, "CREATE DATABASE IF NOT EXISTS %s CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;\n", quoteIdent(database))
	}
	return b.String()
}

func writeConfigFiles(activeDir string, p mysqlConfParams, tlsCfg *tls.Config, username, database string) (bool, error) {
	sslEnabled := false
	resolvedTLS := core.ResolveServerTLSConfig(tlsCfg)
	if resolvedTLS != nil {
		if ok, err := exportTLSMaterial(resolvedTLS, p.Host, activeDir); err == nil && ok {
			sslEnabled = true
		}
	}
	p.SSLEnabled = sslEnabled

	confPath := filepath.Join(activeDir, "my.cnf")
	if err := writeFileAtomic(confPath, []byte(renderMySQLConf(p)), 0o600); err != nil {
		return false, fmt.Errorf("write my.cnf: %w", err)
	}

	initPath := filepath.Join(activeDir, "midbox-init.sql")
	if err := writeFileAtomic(initPath, []byte(renderInitSQL(username, database)), 0o600); err != nil {
		return false, fmt.Errorf("write midbox-init.sql: %w", err)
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

func formatMySQLPath(p string) string {
	// MySQL option files interpret backslashes as escape sequences on Windows;
	// forward slashes are universally supported across Unix and Windows.
	return filepath.ToSlash(filepath.Clean(p))
}
