package postgres

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

const (
	pgProtocolVersion30 uint32 = 196608   // 3.0 (0x00030000)
	pgSSLRequestCode    uint32 = 80877103 // 1234.5679 (0x04D2162F)

	defaultWireTimeout = 10 * time.Second
	maxWireMessageSize = 64 * 1024 * 1024 // 64 MiB safety cap
)

// WireConfig configures a lightweight PG Wire v3 client connection.
type WireConfig struct {
	Host            string
	Port            int
	User            string
	Password        string
	Database        string
	Timeout         time.Duration
	TLSMode         string // "prefer" (default) | "disable" | "require"
	ApplicationName string
}

// ColumnInfo describes a result column returned by PostgreSQL RowDescription.
type ColumnInfo struct {
	Name     string `json:"name"`
	TypeOID  uint32 `json:"type_oid"`
	TypeName string `json:"type_name"`
}

// QueryResult holds the parsed result of a PG Wire v3 Simple Query.
type QueryResult struct {
	Columns    []ColumnInfo `json:"columns"`
	Rows       [][]any      `json:"rows"`
	CommandTag string       `json:"command_tag"`
	Truncated  bool         `json:"truncated"`
}

// WireClient is a lightweight pure-Go PostgreSQL Wire v3 client.
type WireClient struct {
	conn       net.Conn
	r          *bufio.Reader
	w          *bufio.Writer
	params     map[string]string
	backendPID int32
	backendKey int32
	tlsActive  bool
}

// Dial connects to a PostgreSQL server using PG Wire v3 and completes startup/authentication.
func Dial(ctx context.Context, cfg WireConfig) (*WireClient, error) {
	if cfg.Host == "" {
		cfg.Host = "127.0.0.1"
	}
	if cfg.Port <= 0 {
		cfg.Port = 5432
	}
	if cfg.User == "" {
		cfg.User = "postgres"
	}
	if cfg.Database == "" {
		cfg.Database = "postgres"
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultWireTimeout
	}
	if cfg.TLSMode == "" {
		cfg.TLSMode = "prefer"
	}
	if cfg.ApplicationName == "" {
		cfg.ApplicationName = "midbox"
	}

	dialer := &net.Dialer{Timeout: cfg.Timeout}
	addr := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	rawConn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("dial postgres %s: %w", addr, err)
	}

	deadline := deadlineFromContext(ctx, cfg.Timeout)
	_ = rawConn.SetDeadline(deadline)

	conn := rawConn
	tlsActive := false

	mode := strings.ToLower(strings.TrimSpace(cfg.TLSMode))
	if mode == "prefer" || mode == "require" {
		upgraded, usedTLS, sslErr := negotiateSSL(rawConn, cfg.Host, mode == "require")
		if sslErr != nil {
			_ = rawConn.Close()
			return nil, sslErr
		}
		conn = upgraded
		tlsActive = usedTLS
	}

	client := &WireClient{
		conn:      conn,
		r:         bufio.NewReaderSize(conn, 32*1024),
		w:         bufio.NewWriterSize(conn, 16*1024),
		params:    make(map[string]string),
		tlsActive: tlsActive,
	}

	if err := client.startup(cfg); err != nil {
		_ = client.conn.Close()
		return nil, err
	}

	_ = client.conn.SetDeadline(time.Time{})
	return client, nil
}

// Ping connects to PostgreSQL, executes a lightweight wire check, and closes cleanly.
func Ping(ctx context.Context, cfg WireConfig) error {
	c, err := Dial(ctx, cfg)
	if err != nil {
		return err
	}
	defer c.Close()
	_, err = c.Query(ctx, "SELECT 1")
	return err
}

// Query opens a one-shot connection, runs a Simple Query, and closes the connection.
func Query(ctx context.Context, cfg WireConfig, sql string) (*QueryResult, error) {
	return QueryLimit(ctx, cfg, sql, 0)
}

// QueryLimit opens a one-shot connection, runs a Simple Query capping returned rows at limit (0 = unlimited).
func QueryLimit(ctx context.Context, cfg WireConfig, sql string, limit int) (*QueryResult, error) {
	c, err := Dial(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	return c.QueryLimit(ctx, sql, limit)
}

// ServerParam returns a ParameterStatus value received during startup (e.g. "server_version").
func (c *WireClient) ServerParam(key string) string {
	if c == nil || c.params == nil {
		return ""
	}
	return c.params[key]
}

// TLSActive reports whether this wire connection negotiated TLS.
func (c *WireClient) TLSActive() bool {
	return c != nil && c.tlsActive
}

// Close sends the PG Wire Terminate ('X') message and closes the underlying socket.
func (c *WireClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
	var term [5]byte
	term[0] = 'X'
	binary.BigEndian.PutUint32(term[1:5], 4)
	_, _ = c.conn.Write(term[:])
	return c.conn.Close()
}

// Query runs a Simple Query ('Q') and returns all rows.
func (c *WireClient) Query(ctx context.Context, sql string) (*QueryResult, error) {
	return c.QueryLimit(ctx, sql, 0)
}

// QueryLimit runs a Simple Query ('Q') and keeps at most limit rows (limit <= 0 means unlimited).
func (c *WireClient) QueryLimit(ctx context.Context, sql string, limit int) (*QueryResult, error) {
	if c == nil || c.conn == nil {
		return nil, errors.New("postgres wire client is closed")
	}

	_ = c.conn.SetDeadline(deadlineFromContext(ctx, 30*time.Second))
	defer c.conn.SetDeadline(time.Time{})

	if err := writeSimpleQuery(c.w, sql); err != nil {
		return nil, fmt.Errorf("send query: %w", err)
	}
	if err := c.w.Flush(); err != nil {
		return nil, fmt.Errorf("flush query: %w", err)
	}

	res := &QueryResult{
		Columns: []ColumnInfo{},
		Rows:    [][]any{},
	}
	var queryErr error

	for {
		msgType, payload, err := readMessage(c.r)
		if err != nil {
			if queryErr != nil {
				return nil, queryErr
			}
			return nil, fmt.Errorf("read query response: %w", err)
		}

		switch msgType {
		case 'T': // RowDescription
			cols, parseErr := parseRowDescription(payload)
			if parseErr != nil {
				return nil, parseErr
			}
			res.Columns = cols
			res.Rows = [][]any{}
			res.Truncated = false

		case 'D': // DataRow
			if limit > 0 && len(res.Rows) >= limit {
				res.Truncated = true
				continue
			}
			row, parseErr := parseDataRow(payload, res.Columns)
			if parseErr != nil {
				return nil, parseErr
			}
			res.Rows = append(res.Rows, row)

		case 'C': // CommandComplete
			res.CommandTag = parseCString(payload)

		case 'I': // EmptyQueryResponse
			// No-op

		case 'S': // ParameterStatus
			k, v := parseParamStatus(payload)
			if k != "" {
				c.params[k] = v
			}

		case 'N', 'A': // NoticeResponse, NotificationResponse
			// Ignore informational notices

		case 'E': // ErrorResponse
			queryErr = parseErrorResponse(payload)

		case 'Z': // ReadyForQuery
			if queryErr != nil {
				return nil, queryErr
			}
			return res, nil
		}
	}
}

func negotiateSSL(conn net.Conn, host string, required bool) (net.Conn, bool, error) {
	var req [8]byte
	binary.BigEndian.PutUint32(req[0:4], 8)
	binary.BigEndian.PutUint32(req[4:8], pgSSLRequestCode)
	if _, err := conn.Write(req[:]); err != nil {
		return nil, false, fmt.Errorf("send SSLRequest: %w", err)
	}

	var resp [1]byte
	if _, err := io.ReadFull(conn, resp[:]); err != nil {
		return nil, false, fmt.Errorf("read SSLRequest response: %w", err)
	}

	switch resp[0] {
	case 'S':
		tlsConn := tls.Client(conn, &tls.Config{
			InsecureSkipVerify: true, // Dev Root CA / self-signed local certs
			ServerName:         host,
			MinVersion:         tls.VersionTLS12,
		})
		if err := tlsConn.Handshake(); err != nil {
			return nil, false, fmt.Errorf("postgres TLS handshake: %w", err)
		}
		return tlsConn, true, nil
	case 'N':
		if required {
			return nil, false, errors.New("postgres server refused SSL connection")
		}
		return conn, false, nil
	default:
		return nil, false, fmt.Errorf("unexpected SSLRequest response byte: 0x%02x", resp[0])
	}
}

func (c *WireClient) startup(cfg WireConfig) error {
	pkt := encodeStartupMessage(cfg.User, cfg.Database, cfg.ApplicationName)
	if _, err := c.w.Write(pkt); err != nil {
		return fmt.Errorf("write startup message: %w", err)
	}
	if err := c.w.Flush(); err != nil {
		return fmt.Errorf("flush startup message: %w", err)
	}

	for {
		msgType, payload, err := readMessage(c.r)
		if err != nil {
			return fmt.Errorf("read startup response: %w", err)
		}

		switch msgType {
		case 'R': // Authentication
			if err := c.handleAuth(payload, cfg); err != nil {
				return err
			}
		case 'K': // BackendKeyData
			if len(payload) >= 8 {
				c.backendPID = int32(binary.BigEndian.Uint32(payload[0:4]))
				c.backendKey = int32(binary.BigEndian.Uint32(payload[4:8]))
			}
		case 'S': // ParameterStatus
			k, v := parseParamStatus(payload)
			if k != "" {
				c.params[k] = v
			}
		case 'N': // NoticeResponse
			// ignore
		case 'E': // ErrorResponse
			return parseErrorResponse(payload)
		case 'Z': // ReadyForQuery
			return nil
		}
	}
}

func (c *WireClient) handleAuth(payload []byte, cfg WireConfig) error {
	if len(payload) < 4 {
		return errors.New("malformed authentication message")
	}
	authType := binary.BigEndian.Uint32(payload[0:4])
	switch authType {
	case 0: // AuthenticationOk
		return nil
	case 3: // AuthenticationCleartextPassword
		if err := writePasswordMessage(c.w, cfg.Password); err != nil {
			return err
		}
		return c.w.Flush()
	case 5: // AuthenticationMD5Password
		if len(payload) < 8 {
			return errors.New("malformed MD5 authentication salt")
		}
		salt := payload[4:8]
		hash := computeMD5Password(cfg.User, cfg.Password, salt)
		if err := writePasswordMessage(c.w, hash); err != nil {
			return err
		}
		return c.w.Flush()
	default:
		return fmt.Errorf("unsupported postgres authentication method %d", authType)
	}
}

func deadlineFromContext(ctx context.Context, fallback time.Duration) time.Time {
	if ctx != nil {
		if dl, ok := ctx.Deadline(); ok {
			return dl
		}
	}
	return time.Now().Add(fallback)
}
