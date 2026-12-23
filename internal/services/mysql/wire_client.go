package mysql

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

// WireConfig configures a pure-Go MySQL Wire Protocol v10 connection.
type WireConfig struct {
	Host     string
	Port     int
	User     string
	Password string
	Database string
	Timeout  time.Duration
	// TLSMode controls SSL upgrade: "require", "prefer" (default), or "disable".
	TLSMode string
}

// ColumnMeta describes a column in a QueryResult.
type ColumnMeta struct {
	Name     string `json:"name"`
	TypeOID  uint32 `json:"type_oid"`
	TypeName string `json:"type_name"`
}

// QueryResult holds the tabular rows or command tag returned by a MySQL query.
type QueryResult struct {
	Columns      []ColumnMeta `json:"columns"`
	Rows         [][]any      `json:"rows"`
	CommandTag   string       `json:"command_tag"`
	AffectedRows uint64       `json:"affected_rows"`
	Truncated    bool         `json:"truncated"`
}

// WireClient is a lightweight zero-CGO MySQL Wire Protocol v10 client.
type WireClient struct {
	conn          net.Conn
	r             *bufio.Reader
	w             *bufio.Writer
	serverVersion string
	connID        uint32
	tlsActive     bool
	closed        bool
}

// Dial connects to a MySQL server and completes the v10 handshake (+ optional TLS upgrade).
func Dial(ctx context.Context, cfg WireConfig) (*WireClient, error) {
	host := strings.TrimSpace(cfg.Host)
	if host == "" {
		host = "127.0.0.1"
	}
	port := cfg.Port
	if port <= 0 {
		port = 3306
	}
	user := strings.TrimSpace(cfg.User)
	if user == "" {
		user = defaultMySQLUsername
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	tlsMode := strings.ToLower(strings.TrimSpace(cfg.TLSMode))
	if tlsMode == "" {
		tlsMode = "prefer"
	}

	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var d net.Dialer
	rawConn, err := d.DialContext(dialCtx, "tcp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		return nil, fmt.Errorf("dial mysql %s:%d: %w", host, port, err)
	}
	if deadline, ok := dialCtx.Deadline(); ok {
		_ = rawConn.SetDeadline(deadline)
	}

	c := &WireClient{
		conn: rawConn,
		r:    bufio.NewReaderSize(rawConn, 16*1024),
		w:    bufio.NewWriterSize(rawConn, 16*1024),
	}

	if err := c.handshake(dialCtx, host, user, cfg.Password, cfg.Database, tlsMode); err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	_ = c.conn.SetDeadline(time.Time{})
	return c, nil
}

func (c *WireClient) handshake(ctx context.Context, host, user, password, database, tlsMode string) error {
	pkt, seq, err := readPacket(c.r)
	if err != nil {
		return fmt.Errorf("read mysql handshake: %w", err)
	}
	hs, err := parseHandshakeV10(pkt)
	if err != nil {
		return err
	}
	c.serverVersion = hs.ServerVersion
	c.connID = hs.ConnID

	clientCaps := capLongPassword |
		capFoundRows |
		capLongFlag |
		capProtocol41 |
		capTransactions |
		capSecureConnection |
		capMultiStatements |
		capMultiResults |
		capPluginAuth |
		capPluginAuthLenEncData
	if database != "" {
		clientCaps |= capConnectWithDB
	}
	// Intersect with server capabilities for universal 5.7/8.0/8.4 compatibility.
	clientCaps &= hs.Capabilities

	nextSeq := seq + 1

	wantTLS := tlsMode == "require" || (tlsMode == "prefer" && hs.Capabilities&capSSL != 0)
	if tlsMode == "require" && hs.Capabilities&capSSL == 0 {
		return errors.New("mysql server does not support TLS (CLIENT_SSL not advertised)")
	}
	if wantTLS {
		clientCaps |= capSSL
		sslReq := buildSSLRequest(clientCaps)
		nextSeq, err = writePacket(c.w, nextSeq, sslReq)
		if err != nil {
			return fmt.Errorf("write mysql SSLRequest: %w", err)
		}
		if err := c.w.Flush(); err != nil {
			return fmt.Errorf("flush mysql SSLRequest: %w", err)
		}
		tlsConn := tls.Client(c.conn, &tls.Config{
			ServerName:         host,
			InsecureSkipVerify: true, // MidBox local dev CA / self-signed cert
			MinVersion:         tls.VersionTLS12,
		})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			return fmt.Errorf("mysql TLS handshake: %w", err)
		}
		c.conn = tlsConn
		c.r = bufio.NewReaderSize(tlsConn, 16*1024)
		c.w = bufio.NewWriterSize(tlsConn, 16*1024)
		c.tlsActive = true
	}

	plugin := hs.AuthPlugin
	authResp := scrambleAuthResponse(plugin, password, hs.AuthData)
	respPayload := buildHandshakeResponse41(clientCaps, user, authResp, database, plugin)
	nextSeq, err = writePacket(c.w, nextSeq, respPayload)
	if err != nil {
		return fmt.Errorf("write mysql handshake response: %w", err)
	}
	if err := c.w.Flush(); err != nil {
		return fmt.Errorf("flush mysql handshake response: %w", err)
	}

	return c.completeAuth(plugin, password, hs.AuthData, nextSeq)
}

func (c *WireClient) completeAuth(plugin, password string, scramble []byte, _ byte) error {
	for step := 0; step < 6; step++ {
		pkt, seq, err := readPacket(c.r)
		if err != nil {
			return fmt.Errorf("read mysql auth response: %w", err)
		}
		if len(pkt) == 0 {
			return errors.New("empty mysql auth packet")
		}
		switch pkt[0] {
		case pktOK:
			return nil
		case pktERR:
			return parseERRPacket(pkt)
		case pktEOF:
			// AuthSwitchRequest: 0xfe + plugin_name\0 + auth_plugin_data
			rest := pkt[1:]
			nul := bytesIndexZero(rest)
			if nul < 0 {
				return errors.New("malformed mysql AuthSwitchRequest")
			}
			plugin = string(rest[:nul])
			newScramble := rest[nul+1:]
			if len(newScramble) > 0 && newScramble[len(newScramble)-1] == 0 {
				newScramble = newScramble[:len(newScramble)-1]
			}
			scramble = newScramble
			resp := scrambleAuthResponse(plugin, password, scramble)
			if _, err := writePacket(c.w, seq+1, resp); err != nil {
				return fmt.Errorf("write mysql auth switch response: %w", err)
			}
			if err := c.w.Flush(); err != nil {
				return fmt.Errorf("flush mysql auth switch response: %w", err)
			}
		case pktAuthMoreData:
			if len(pkt) < 2 {
				return errors.New("short mysql AuthMoreData packet")
			}
			switch pkt[1] {
			case 0x03: // caching_sha2_password fast auth success; OK follows
				continue
			case 0x04: // caching_sha2_password perform full authentication
				if c.tlsActive {
					pw := append([]byte(password), 0)
					if _, err := writePacket(c.w, seq+1, pw); err != nil {
						return err
					}
					if err := c.w.Flush(); err != nil {
						return err
					}
					continue
				}
				// Request server RSA public key (0x02).
				if _, err := writePacket(c.w, seq+1, []byte{0x02}); err != nil {
					return err
				}
				if err := c.w.Flush(); err != nil {
					return err
				}
				keyPkt, keySeq, err := readPacket(c.r)
				if err != nil {
					return err
				}
				if len(keyPkt) < 2 || keyPkt[0] != pktAuthMoreData {
					if len(keyPkt) > 0 && keyPkt[0] == pktERR {
						return parseERRPacket(keyPkt)
					}
					return errors.New("unexpected mysql RSA public key packet")
				}
				enc, err := encryptPasswordRSA(password, scramble, keyPkt[1:])
				if err != nil {
					return err
				}
				if _, err := writePacket(c.w, keySeq+1, enc); err != nil {
					return err
				}
				if err := c.w.Flush(); err != nil {
					return err
				}
			default:
				return fmt.Errorf("unsupported mysql AuthMoreData status 0x%02x", pkt[1])
			}
		default:
			return fmt.Errorf("unexpected mysql auth packet 0x%02x", pkt[0])
		}
	}
	return errors.New("mysql authentication exceeded max round trips")
}

func bytesIndexZero(b []byte) int {
	for i, c := range b {
		if c == 0 {
			return i
		}
	}
	return -1
}

func encryptPasswordRSA(password string, scramble, pemBytes []byte) ([]byte, error) {
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, errors.New("invalid mysql RSA public key PEM")
	}
	pubAny, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("parse mysql RSA public key: %w", err)
	}
	pub, ok := pubAny.(*rsa.PublicKey)
	if !ok {
		return nil, errors.New("mysql server key is not RSA")
	}
	plain := append([]byte(password), 0)
	if len(scramble) > 0 {
		for i := range plain {
			plain[i] ^= scramble[i%len(scramble)]
		}
	}
	return rsa.EncryptOAEP(sha1.New(), rand.Reader, pub, plain, nil)
}

// ServerVersion returns the server version string advertised during handshake.
func (c *WireClient) ServerVersion() string {
	return c.serverVersion
}

// TLSActive reports whether this connection upgraded to TLS.
func (c *WireClient) TLSActive() bool {
	return c.tlsActive
}

// Close sends COM_QUIT and closes the underlying socket.
func (c *WireClient) Close() error {
	if c == nil || c.closed {
		return nil
	}
	c.closed = true
	_ = c.conn.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
	_, _ = writePacket(c.w, 0, []byte{comQuit})
	_ = c.w.Flush()
	return c.conn.Close()
}

// Ping sends COM_PING and expects an OK packet.
func (c *WireClient) Ping(ctx context.Context) error {
	c.applyDeadline(ctx)
	defer func() { _ = c.conn.SetDeadline(time.Time{}) }()

	if _, err := writePacket(c.w, 0, []byte{comPing}); err != nil {
		return err
	}
	if err := c.w.Flush(); err != nil {
		return err
	}
	pkt, _, err := readPacket(c.r)
	if err != nil {
		return err
	}
	if len(pkt) > 0 && pkt[0] == pktERR {
		return parseERRPacket(pkt)
	}
	return nil
}

// Query executes a SQL statement (or multi-statement batch) and returns all rows.
func (c *WireClient) Query(ctx context.Context, sql string) (*QueryResult, error) {
	return c.QueryLimit(ctx, sql, 0)
}

// QueryLimit executes a SQL statement and retains at most limit rows (0 = unlimited).
func (c *WireClient) QueryLimit(ctx context.Context, sql string, limit int) (*QueryResult, error) {
	c.applyDeadline(ctx)
	defer func() { _ = c.conn.SetDeadline(time.Time{}) }()

	payload := make([]byte, 1+len(sql))
	payload[0] = comQuery
	copy(payload[1:], sql)
	if _, err := writePacket(c.w, 0, payload); err != nil {
		return nil, fmt.Errorf("write COM_QUERY: %w", err)
	}
	if err := c.w.Flush(); err != nil {
		return nil, fmt.Errorf("flush COM_QUERY: %w", err)
	}

	var lastResult *QueryResult
	for {
		res, more, err := c.readSingleResult(sql, limit)
		if err != nil {
			return nil, err
		}
		lastResult = res
		if !more {
			break
		}
	}
	if lastResult == nil {
		lastResult = &QueryResult{Columns: []ColumnMeta{}, Rows: [][]any{}, CommandTag: "OK"}
	}
	return lastResult, nil
}

func (c *WireClient) readSingleResult(sql string, limit int) (*QueryResult, bool, error) {
	pkt, _, err := readPacket(c.r)
	if err != nil {
		return nil, false, fmt.Errorf("read mysql query response: %w", err)
	}
	if len(pkt) == 0 {
		return nil, false, errors.New("empty mysql query response packet")
	}
	switch pkt[0] {
	case pktERR:
		return nil, false, parseERRPacket(pkt)
	case pktOK:
		ok, err := parseOKPacket(pkt)
		if err != nil {
			return nil, false, err
		}
		more := ok.StatusFlags&statusMoreResultsExists != 0
		return &QueryResult{
			Columns:      []ColumnMeta{},
			Rows:         [][]any{},
			CommandTag:   deriveCommandTag(sql, ok.AffectedRows),
			AffectedRows: ok.AffectedRows,
		}, more, nil
	}

	colCount64, _, err := readLenEncInt(pkt)
	if err != nil {
		return nil, false, fmt.Errorf("parse mysql column count: %w", err)
	}
	colCount := int(colCount64)
	rawCols := make([]colDef41, 0, colCount)
	cols := make([]ColumnMeta, 0, colCount)

	for i := 0; i < colCount; i++ {
		cp, _, err := readPacket(c.r)
		if err != nil {
			return nil, false, fmt.Errorf("read column def %d: %w", i, err)
		}
		cd, err := parseColumnDef41(cp)
		if err != nil {
			return nil, false, err
		}
		rawCols = append(rawCols, cd)
		cols = append(cols, ColumnMeta{
			Name:     cd.Name,
			TypeOID:  uint32(cd.FieldType),
			TypeName: mysqlTypeName(cd.FieldType, cd.Flags),
		})
	}

	// Column-definition EOF packet (classic protocol without CLIENT_DEPRECATE_EOF).
	eofPkt, _, err := readPacket(c.r)
	if err != nil {
		return nil, false, fmt.Errorf("read column EOF packet: %w", err)
	}
	if len(eofPkt) > 0 && eofPkt[0] == pktERR {
		return nil, false, parseERRPacket(eofPkt)
	}

	rows := make([][]any, 0)
	truncated := false
	var more bool

	for {
		rp, _, err := readPacket(c.r)
		if err != nil {
			return nil, false, fmt.Errorf("read row packet: %w", err)
		}
		if len(rp) == 0 {
			return nil, false, errors.New("empty mysql row packet")
		}
		if rp[0] == pktERR {
			return nil, false, parseERRPacket(rp)
		}
		if isEOFPacket(rp) {
			more = parseEOFStatus(rp)&statusMoreResultsExists != 0
			break
		}
		if limit > 0 && len(rows) >= limit {
			truncated = true
			continue
		}
		row, err := parseTextRow(rp, rawCols)
		if err != nil {
			return nil, false, fmt.Errorf("decode text row: %w", err)
		}
		rows = append(rows, row)
	}

	return &QueryResult{
		Columns:    cols,
		Rows:       rows,
		CommandTag: fmt.Sprintf("SELECT %d", len(rows)),
		Truncated:  truncated,
	}, more, nil
}

func (c *WireClient) applyDeadline(ctx context.Context) {
	if deadline, ok := ctx.Deadline(); ok {
		_ = c.conn.SetDeadline(deadline)
		return
	}
	_ = c.conn.SetDeadline(time.Now().Add(30 * time.Second))
}

func deriveCommandTag(sql string, affected uint64) string {
	fields := strings.Fields(strings.TrimSpace(sql))
	if len(fields) == 0 {
		return "OK"
	}
	verb := strings.ToUpper(fields[0])
	switch verb {
	case "INSERT", "UPDATE", "DELETE", "REPLACE":
		return fmt.Sprintf("%s %d", verb, affected)
	case "CREATE", "DROP", "ALTER", "TRUNCATE", "GRANT", "REVOKE", "ANALYZE", "SET", "USE", "BEGIN", "COMMIT", "ROLLBACK", "START", "FLUSH":
		return verb
	default:
		if affected > 0 {
			return fmt.Sprintf("OK %d", affected)
		}
		return "OK"
	}
}

// Ping opens a one-shot connection to verify MySQL readiness.
func Ping(ctx context.Context, cfg WireConfig) error {
	c, err := Dial(ctx, cfg)
	if err != nil {
		return err
	}
	defer c.Close()
	return c.Ping(ctx)
}

// Query executes a one-shot SQL query without row truncation.
func Query(ctx context.Context, cfg WireConfig, sql string) (*QueryResult, error) {
	return QueryLimit(ctx, cfg, sql, 0)
}

// QueryLimit executes a one-shot SQL query retaining at most limit rows.
func QueryLimit(ctx context.Context, cfg WireConfig, sql string, limit int) (*QueryResult, error) {
	c, err := Dial(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	return c.QueryLimit(ctx, sql, limit)
}
