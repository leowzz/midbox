package smtp

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/leo/midbox/internal/core"
)

const (
	smtpBanner          = "220 midbox-smtp ESMTP Service Ready"
	smtpHostname        = "midbox-smtp"
	maxCommandLen       = 8 * 1024
	connReadTimeout     = 5 * time.Minute
	connWriteTimeout    = 30 * time.Second
	implicitTLSPeekWait = 50 * time.Millisecond
)

var errDrainExceeded = errors.New("smtp data drain limit exceeded")

type smtpServer struct {
	store             *messageStore
	maxSizeBytes      int64
	tlsCfg            *tls.Config
	advertiseStartTLS bool
	logger            *core.ServiceLogger

	activeConns      atomic.Int64
	totalOps         atomic.Int64
	errorCount       atomic.Int64
	messagesReceived atomic.Int64
}

func newSMTPServer(store *messageStore, maxSizeMB int, tlsCfg *tls.Config, advertiseStartTLS bool, logger *core.ServiceLogger) *smtpServer {
	if maxSizeMB < 1 {
		maxSizeMB = 1
	}
	return &smtpServer{
		store:             store,
		maxSizeBytes:      int64(maxSizeMB) * 1024 * 1024,
		tlsCfg:            tlsCfg,
		advertiseStartTLS: advertiseStartTLS,
		logger:            logger,
	}
}

func (srv *smtpServer) authRequired() bool {
	return false
}

type smtpSession struct {
	srv        *smtpServer
	conn       net.Conn
	br         *bufio.Reader
	bw         *bufio.Writer
	remoteAddr string

	helo        string
	isTLS       bool
	authed      bool
	hasMailFrom bool
	mailFrom    string
	rcptTo      []string
}

func (srv *smtpServer) handleConn(conn net.Conn) {
	srv.activeConns.Add(1)
	defer srv.activeConns.Add(-1)

	activeConn := conn
	isTLS := false
	// Auto-detect implicit SMTPS (client immediately sends TLS ClientHello on connect)
	// while keeping plaintext SMTP working seamlessly on the same port.
	if srv.tlsCfg != nil {
		var peek [6]byte
		_ = conn.SetReadDeadline(time.Now().Add(implicitTLSPeekWait))
		n, err := conn.Read(peek[:1])
		_ = conn.SetReadDeadline(time.Time{})
		if n > 0 {
			if peek[0] == 0x16 {
				total := n
				_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))
				for total < len(peek) {
					k, rerr := conn.Read(peek[total:])
					total += k
					if rerr != nil {
						break
					}
				}
				pc := core.NewPrefixConn(conn, peek[:total])
				if core.IsTLSClientHello(peek[:total]) {
					tlsConn := tls.Server(pc, srv.tlsCfg)
					if herr := tlsConn.Handshake(); herr != nil {
						srv.errorCount.Add(1)
						return
					}
					_ = conn.SetReadDeadline(time.Time{})
					activeConn = tlsConn
					isTLS = true
				} else {
					_ = conn.SetReadDeadline(time.Time{})
					activeConn = pc
				}
			} else {
				activeConn = core.NewPrefixConn(conn, peek[:n])
			}
		} else if err != nil {
			var ne net.Error
			if !errors.As(err, &ne) || !ne.Timeout() {
				return
			}
		}
	}

	sess := &smtpSession{
		srv:        srv,
		conn:       activeConn,
		br:         bufio.NewReaderSize(activeConn, 16*1024),
		bw:         bufio.NewWriterSize(activeConn, 4*1024),
		remoteAddr: conn.RemoteAddr().String(),
		isTLS:      isTLS,
	}

	if err := sess.writeLine(smtpBanner); err != nil {
		return
	}

	for {
		_ = sess.conn.SetReadDeadline(time.Now().Add(connReadTimeout))
		line, tooLong, err := readLine(sess.br, maxCommandLen)
		if err != nil {
			return
		}
		if tooLong {
			srv.errorCount.Add(1)
			if err := sess.writeLine("500 5.5.2 Line too long"); err != nil {
				return
			}
			continue
		}

		trimmed := strings.TrimRight(string(line), "\r\n")
		if strings.TrimSpace(trimmed) == "" {
			srv.errorCount.Add(1)
			if err := sess.writeLine("500 5.5.1 Empty command"); err != nil {
				return
			}
			continue
		}

		cmd, arg := splitCommand(trimmed)
		srv.totalOps.Add(1)

		switch cmd {
		case "HELO":
			if !sess.handleHelo(arg) {
				return
			}
		case "EHLO":
			if !sess.handleEhlo(arg) {
				return
			}
		case "AUTH":
			if !sess.handleAuth(arg) {
				return
			}
		case "MAIL":
			if !sess.handleMail(arg) {
				return
			}
		case "RCPT":
			if !sess.handleRcpt(arg) {
				return
			}
		case "DATA":
			if !sess.handleData(arg) {
				return
			}
		case "RSET":
			sess.resetTx()
			if err := sess.writeLine("250 2.0.0 OK"); err != nil {
				return
			}
		case "NOOP":
			if err := sess.writeLine("250 2.0.0 OK"); err != nil {
				return
			}
		case "VRFY":
			if err := sess.writeLine("252 2.5.0 Cannot VRFY user, but will accept message and attempt delivery"); err != nil {
				return
			}
		case "HELP":
			if err := sess.writeLine("214 2.0.0 Commands: HELO EHLO AUTH MAIL RCPT DATA RSET NOOP VRFY HELP QUIT"); err != nil {
				return
			}
		case "QUIT":
			_ = sess.writeLine("221 2.0.0 " + smtpHostname + " closing connection")
			return
		case "STARTTLS":
			if !sess.handleStartTLS(arg) {
				return
			}
		default:
			srv.errorCount.Add(1)
			if err := sess.writeLine("500 5.5.1 Command unrecognized"); err != nil {
				return
			}
		}
	}
}

func (s *smtpSession) resetTx() {
	s.hasMailFrom = false
	s.mailFrom = ""
	s.rcptTo = nil
}

func (s *smtpSession) writeLine(line string) error {
	_ = s.conn.SetWriteDeadline(time.Now().Add(connWriteTimeout))
	if _, err := s.bw.WriteString(line + "\r\n"); err != nil {
		return err
	}
	return s.bw.Flush()
}

func (s *smtpSession) writeLines(lines ...string) error {
	_ = s.conn.SetWriteDeadline(time.Now().Add(connWriteTimeout))
	for _, line := range lines {
		if _, err := s.bw.WriteString(line + "\r\n"); err != nil {
			return err
		}
	}
	return s.bw.Flush()
}

func (s *smtpSession) handleHelo(arg string) bool {
	domain := strings.TrimSpace(arg)
	if domain == "" {
		s.srv.errorCount.Add(1)
		return s.writeLine("501 5.5.4 Syntax: HELO hostname") == nil
	}
	s.helo = domain
	s.resetTx()
	return s.writeLine("250 "+smtpHostname+" Hello "+domain) == nil
}

func (s *smtpSession) handleEhlo(arg string) bool {
	domain := strings.TrimSpace(arg)
	if domain == "" {
		s.srv.errorCount.Add(1)
		return s.writeLine("501 5.5.4 Syntax: EHLO hostname") == nil
	}
	s.helo = domain
	s.resetTx()
	lines := []string{
		"250-" + smtpHostname,
		fmt.Sprintf("250-SIZE %d", s.srv.maxSizeBytes),
		"250-8BITMIME",
		"250-PIPELINING",
	}
	if s.srv.advertiseStartTLS && s.srv.tlsCfg != nil && !s.isTLS {
		lines = append(lines, "250-STARTTLS")
	}
	lines = append(lines, "250 AUTH PLAIN LOGIN CRAM-MD5 XOAUTH2 ANONYMOUS")
	return s.writeLines(lines...) == nil
}

func (s *smtpSession) handleStartTLS(arg string) bool {
	if s.srv.tlsCfg == nil {
		s.srv.errorCount.Add(1)
		return s.writeLine("502 5.5.1 STARTTLS not supported") == nil
	}
	if s.isTLS {
		s.srv.errorCount.Add(1)
		return s.writeLine("503 5.5.1 Already using TLS") == nil
	}
	if strings.TrimSpace(arg) != "" {
		s.srv.errorCount.Add(1)
		return s.writeLine("501 5.5.4 Syntax: STARTTLS takes no arguments") == nil
	}
	if err := s.writeLine("220 2.0.0 Ready to start TLS"); err != nil {
		return false
	}
	var baseConn net.Conn = s.conn
	if s.br.Buffered() > 0 {
		buf := make([]byte, s.br.Buffered())
		_, _ = io.ReadFull(s.br, buf)
		baseConn = core.NewPrefixConn(s.conn, buf)
	}
	tlsConn := tls.Server(baseConn, s.srv.tlsCfg)
	_ = s.conn.SetDeadline(time.Now().Add(15 * time.Second))
	if err := tlsConn.Handshake(); err != nil {
		s.srv.errorCount.Add(1)
		return false
	}
	_ = s.conn.SetDeadline(time.Time{})
	s.conn = tlsConn
	s.br = bufio.NewReaderSize(tlsConn, 16*1024)
	s.bw = bufio.NewWriterSize(tlsConn, 4*1024)
	s.isTLS = true
	s.helo = ""
	s.resetTx()
	return true
}

func (s *smtpSession) logAuthFailed(mechanism, username, msg string) {
	s.srv.logger.WarnLimited("auth.failed", msg, map[string]any{
		"mechanism":   mechanism,
		"username":    username,
		"remote_addr": s.remoteAddr,
	})
}

func (s *smtpSession) logRejectedSize(from string, sizeBytes int64) {
	s.srv.logger.WarnLimited("message.rejected_size", "SMTP message rejected: size exceeds limit", map[string]any{
		"from":        from,
		"size_bytes":  sizeBytes,
		"max_bytes":   s.srv.maxSizeBytes,
		"remote_addr": s.remoteAddr,
	})
}

func decodeAuthLoginUsername(b64 string) string {
	if b64 == "" || len(b64) > 256 {
		return ""
	}
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil || !utf8.Valid(raw) {
		return ""
	}
	return string(raw)
}

func (s *smtpSession) handleAuth(arg string) bool {
	if s.hasMailFrom {
		s.srv.errorCount.Add(1)
		s.logAuthFailed("", "", "SMTP AUTH not permitted during mail transaction")
		return s.writeLine("503 5.5.1 AUTH not permitted during mail transaction") == nil
	}
	if s.authed {
		s.srv.errorCount.Add(1)
		s.logAuthFailed("", "", "SMTP AUTH rejected: already authenticated")
		return s.writeLine("503 5.5.1 Already authenticated") == nil
	}
	mech, rest := splitCommand(strings.TrimSpace(arg))
	if mech == "" {
		s.srv.errorCount.Add(1)
		s.logAuthFailed("", "", "SMTP AUTH missing mechanism")
		return s.writeLine("501 5.5.4 Syntax: AUTH mechanism [initial-response]") == nil
	}

	switch mech {
	case "PLAIN":
		return s.handleAuthSingleStep(mech, strings.TrimSpace(rest), "")
	case "LOGIN":
		return s.handleAuthLogin(strings.TrimSpace(rest))
	case "CRAM-MD5":
		challenge := base64.StdEncoding.EncodeToString([]byte("<midbox@midbox-smtp>"))
		return s.handleAuthSingleStep(mech, strings.TrimSpace(rest), challenge)
	case "XOAUTH2", "ANONYMOUS":
		return s.handleAuthSingleStep(mech, strings.TrimSpace(rest), "")
	default:
		// MidBox dev mode accepts any auth mechanism permissively.
		return s.handleAuthSingleStep(mech, strings.TrimSpace(rest), "")
	}
}

func (s *smtpSession) handleAuthSingleStep(mech, initial, challenge string) bool {
	resp := initial
	if resp == "" {
		prompt := "334 "
		if challenge != "" {
			prompt = "334 " + challenge
		}
		if err := s.writeLine(prompt); err != nil {
			return false
		}
		_ = s.conn.SetReadDeadline(time.Now().Add(connReadTimeout))
		line, tooLong, err := readLine(s.br, maxCommandLen)
		if err != nil {
			return false
		}
		if tooLong {
			s.srv.errorCount.Add(1)
			s.logAuthFailed(mech, "", "SMTP AUTH response too long")
			return s.writeLine("501 5.5.2 Authentication response too long") == nil
		}
		resp = strings.TrimSpace(string(line))
		if resp == "*" {
			s.srv.errorCount.Add(1)
			s.logAuthFailed(mech, "", "SMTP AUTH canceled by client")
			return s.writeLine("501 5.7.0 Authentication canceled") == nil
		}
	}
	// MidBox dev mode enforces no authentication: ignore credentials and succeed.
	s.authed = true
	return s.writeLine("235 2.7.0 Authentication successful") == nil
}

func (s *smtpSession) handleAuthLogin(initial string) bool {
	userB64 := initial
	if userB64 == "" {
		// base64("Username:") == "VXNlcm5hbWU6"
		if err := s.writeLine("334 VXNlcm5hbWU6"); err != nil {
			return false
		}
		_ = s.conn.SetReadDeadline(time.Now().Add(connReadTimeout))
		line, tooLong, err := readLine(s.br, maxCommandLen)
		if err != nil {
			return false
		}
		if tooLong {
			s.srv.errorCount.Add(1)
			s.logAuthFailed("LOGIN", "", "SMTP AUTH LOGIN username response too long")
			return s.writeLine("501 5.5.2 Authentication response too long") == nil
		}
		userB64 = strings.TrimSpace(string(line))
		if userB64 == "*" {
			s.srv.errorCount.Add(1)
			s.logAuthFailed("LOGIN", "", "SMTP AUTH LOGIN canceled by client")
			return s.writeLine("501 5.7.0 Authentication canceled") == nil
		}
	}

	// base64("Password:") == "UGFzc3dvcmQ6"
	if err := s.writeLine("334 UGFzc3dvcmQ6"); err != nil {
		return false
	}
	_ = s.conn.SetReadDeadline(time.Now().Add(connReadTimeout))
	line, tooLong, err := readLine(s.br, maxCommandLen)
	if err != nil {
		return false
	}
	if tooLong {
		s.srv.errorCount.Add(1)
		s.logAuthFailed("LOGIN", decodeAuthLoginUsername(userB64), "SMTP AUTH LOGIN password response too long")
		return s.writeLine("501 5.5.2 Authentication response too long") == nil
	}
	passB64 := strings.TrimSpace(string(line))
	if passB64 == "*" {
		s.srv.errorCount.Add(1)
		s.logAuthFailed("LOGIN", decodeAuthLoginUsername(userB64), "SMTP AUTH LOGIN canceled by client")
		return s.writeLine("501 5.7.0 Authentication canceled") == nil
	}

	// MidBox dev mode enforces no authentication: ignore credentials and succeed.
	s.authed = true
	return s.writeLine("235 2.7.0 Authentication successful") == nil
}

func (s *smtpSession) handleMail(arg string) bool {
	if s.srv.authRequired() && !s.authed {
		s.srv.errorCount.Add(1)
		s.logAuthFailed("", "", "SMTP authentication required before MAIL")
		return s.writeLine("530 5.7.0 Authentication required") == nil
	}
	if s.hasMailFrom {
		s.srv.errorCount.Add(1)
		return s.writeLine("503 5.5.1 MAIL already specified") == nil
	}

	trimmed := strings.TrimSpace(arg)
	if len(trimmed) < 5 || !strings.EqualFold(trimmed[:5], "FROM:") {
		s.srv.errorCount.Add(1)
		return s.writeLine("501 5.5.4 Syntax: MAIL FROM:<address>") == nil
	}
	addr, params, ok := parsePathAndParams(strings.TrimSpace(trimmed[5:]), true)
	if !ok {
		s.srv.errorCount.Add(1)
		return s.writeLine("501 5.1.7 Syntax: MAIL FROM:<address>") == nil
	}

	for _, p := range params {
		k, v, hasEq := strings.Cut(p, "=")
		switch strings.ToUpper(k) {
		case "SIZE":
			if !hasEq {
				s.srv.errorCount.Add(1)
				return s.writeLine("501 5.5.4 Invalid SIZE parameter") == nil
			}
			sz, err := strconv.ParseInt(v, 10, 64)
			if err != nil || sz < 0 {
				s.srv.errorCount.Add(1)
				return s.writeLine("501 5.5.4 Invalid SIZE parameter") == nil
			}
			if sz > s.srv.maxSizeBytes {
				s.srv.errorCount.Add(1)
				s.logRejectedSize(addr, sz)
				return s.writeLine("552 5.3.4 Message size exceeds fixed maximum message size") == nil
			}
		case "BODY":
			upperV := strings.ToUpper(v)
			if !hasEq || (upperV != "7BIT" && upperV != "8BITMIME") {
				s.srv.errorCount.Add(1)
				return s.writeLine("501 5.5.4 Invalid BODY parameter") == nil
			}
		case "SMTPUTF8":
			// Accepted permissively.
		}
	}

	s.hasMailFrom = true
	s.mailFrom = addr
	s.rcptTo = nil
	return s.writeLine("250 2.1.0 OK") == nil
}

func (s *smtpSession) handleRcpt(arg string) bool {
	if !s.hasMailFrom {
		s.srv.errorCount.Add(1)
		return s.writeLine("503 5.5.1 Need MAIL command") == nil
	}
	trimmed := strings.TrimSpace(arg)
	if len(trimmed) < 3 || !strings.EqualFold(trimmed[:3], "TO:") {
		s.srv.errorCount.Add(1)
		return s.writeLine("501 5.5.4 Syntax: RCPT TO:<address>") == nil
	}
	addr, _, ok := parsePathAndParams(strings.TrimSpace(trimmed[3:]), false)
	if !ok || addr == "" {
		s.srv.errorCount.Add(1)
		return s.writeLine("501 5.1.3 Syntax: RCPT TO:<address>") == nil
	}
	s.rcptTo = append(s.rcptTo, addr)
	return s.writeLine("250 2.1.5 OK") == nil
}

func (s *smtpSession) handleData(arg string) bool {
	if strings.TrimSpace(arg) != "" {
		s.srv.errorCount.Add(1)
		return s.writeLine("501 5.5.4 Syntax: DATA takes no arguments") == nil
	}
	if !s.hasMailFrom {
		s.srv.errorCount.Add(1)
		return s.writeLine("503 5.5.1 Need MAIL command") == nil
	}
	if len(s.rcptTo) == 0 {
		s.srv.errorCount.Add(1)
		return s.writeLine("503 5.5.1 Need RCPT command") == nil
	}

	if err := s.writeLine("354 End data with <CR><LF>.<CR><LF>"); err != nil {
		return false
	}

	var buf bytes.Buffer
	var totalBytes int64
	exceeded := false
	// Cap how much oversized data we drain to protect memory if a client floods bytes.
	maxDrain := s.srv.maxSizeBytes + 8*1024*1024

	for {
		_ = s.conn.SetReadDeadline(time.Now().Add(connReadTimeout))
		remainDrain := maxDrain - totalBytes
		if remainDrain < 0 {
			remainDrain = 0
		}
		var retainCap int64
		if !exceeded {
			// Allow +3 bytes slack for leading dot-stuffing and CRLF on the final allowed bytes.
			retainCap = (s.srv.maxSizeBytes - totalBytes) + 3
		}

		line, rawLen, truncated, err := readDataLine(s.br, retainCap, remainDrain)
		if err != nil {
			mailFrom := s.mailFrom
			s.resetTx()
			if errors.Is(err, errDrainExceeded) {
				s.srv.errorCount.Add(1)
				s.logRejectedSize(mailFrom, totalBytes+rawLen)
				_ = s.writeLine("552 5.3.4 Message size exceeds fixed maximum message size")
			}
			return false
		}

		// Strip line ending to inspect dot-termination & RFC 5321 dot-unstuffing.
		if !truncated {
			content := line
			if bytes.HasSuffix(content, []byte("\r\n")) {
				content = content[:len(content)-2]
			} else if bytes.HasSuffix(content, []byte("\n")) {
				content = content[:len(content)-1]
			}

			if len(content) == 1 && content[0] == '.' {
				break
			}

			// RFC 5321 Section 4.5.2 transparency: strip leading '.' from lines starting with '..'
			if len(content) >= 2 && content[0] == '.' && content[1] == '.' {
				content = content[1:]
			}

			lineSize := int64(len(content) + 2)
			totalBytes += lineSize
			if totalBytes > maxDrain {
				mailFrom := s.mailFrom
				s.resetTx()
				s.srv.errorCount.Add(1)
				s.logRejectedSize(mailFrom, totalBytes)
				_ = s.writeLine("552 5.3.4 Message size exceeds fixed maximum message size")
				return false
			}
			if exceeded || totalBytes > s.srv.maxSizeBytes {
				exceeded = true
				buf.Reset()
				continue
			}

			buf.Write(content)
			buf.WriteString("\r\n")
		} else {
			exceeded = true
			buf.Reset()
			totalBytes += rawLen
			if totalBytes > maxDrain {
				mailFrom := s.mailFrom
				s.resetTx()
				s.srv.errorCount.Add(1)
				s.logRejectedSize(mailFrom, totalBytes)
				_ = s.writeLine("552 5.3.4 Message size exceeds fixed maximum message size")
				return false
			}
		}
	}

	mailFrom := s.mailFrom
	rcptTo := append([]string(nil), s.rcptTo...)
	s.resetTx()

	if exceeded {
		s.srv.errorCount.Add(1)
		s.logRejectedSize(mailFrom, totalBytes)
		return s.writeLine("552 5.3.4 Message size exceeds fixed maximum message size") == nil
	}

	summary, err := s.srv.store.Add(mailFrom, rcptTo, s.remoteAddr, s.helo, buf.Bytes())
	if err != nil {
		s.srv.errorCount.Add(1)
		return s.writeLine("451 4.3.0 Local error storing message") == nil
	}
	s.srv.messagesReceived.Add(1)
	return s.writeLine("250 2.0.0 OK: queued as "+summary.ID) == nil
}

func splitCommand(line string) (cmd, arg string) {
	line = strings.TrimSpace(line)
	if idx := strings.IndexAny(line, " \t"); idx >= 0 {
		return strings.ToUpper(line[:idx]), strings.TrimSpace(line[idx+1:])
	}
	return strings.ToUpper(line), ""
}

// parsePathAndParams extracts an SMTP reverse/forward path and trailing ESMTP parameters.
// When allowEmpty is true, "<>" is accepted (null reverse-path for bounces).
func parsePathAndParams(s string, allowEmpty bool) (addr string, params []string, ok bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", nil, false
	}

	var rest string
	if s[0] == '<' {
		inQuotes := false
		escaped := false
		endIdx := -1
		for i := 1; i < len(s); i++ {
			ch := s[i]
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' && inQuotes {
				escaped = true
				continue
			}
			if ch == '"' {
				inQuotes = !inQuotes
				continue
			}
			if ch == '>' && !inQuotes {
				endIdx = i
				break
			}
		}
		if endIdx < 0 {
			return "", nil, false
		}
		addr = strings.TrimSpace(s[1:endIdx])
		if addr == "" && !allowEmpty {
			return "", nil, false
		}
		rest = strings.TrimSpace(s[endIdx+1:])
	} else {
		fields := strings.Fields(s)
		if len(fields) == 0 {
			return "", nil, false
		}
		addr = fields[0]
		if len(fields) > 1 {
			rest = strings.Join(fields[1:], " ")
		}
	}

	if rest != "" {
		params = strings.Fields(rest)
	}
	return addr, params, true
}

func readLine(br *bufio.Reader, maxLen int) ([]byte, bool, error) {
	var out []byte
	tooLong := false
	for {
		frag, err := br.ReadSlice('\n')
		if !tooLong {
			if len(out)+len(frag) > maxLen {
				tooLong = true
				out = nil
			} else {
				out = append(out, frag...)
			}
		}
		if err == nil {
			return out, tooLong, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) && len(out) > 0 {
			return out, tooLong, nil
		}
		return nil, tooLong, err
	}
}

// readDataLine reads a single '\n'-terminated line during DATA while bounding memory.
//   - If total bytes read for this line exceed drainCap, it aborts with errDrainExceeded immediately.
//   - Once bytes exceed retainCap (minimum 4 bytes so ".\r\n" can always be detected), it stops
//     retaining the line in memory and returns truncated=true.
//   - If EOF is reached before '\n', it returns io.ErrUnexpectedEOF so an unterminated DATA
//     stream (e.g. abrupt disconnect right after a bare ".") is never treated as a valid terminator.
func readDataLine(br *bufio.Reader, retainCap, drainCap int64) (line []byte, rawLen int64, truncated bool, err error) {
	// Always retain at least 4 bytes so we can detect the ".\r\n" terminator even while draining.
	const minRetain int64 = 4
	if retainCap < minRetain {
		retainCap = minRetain
	}
	if drainCap < 0 {
		drainCap = 0
	}

	for {
		frag, rerr := br.ReadSlice('\n')
		rawLen += int64(len(frag))
		if rawLen > drainCap {
			return nil, rawLen, true, errDrainExceeded
		}
		if !truncated {
			if int64(len(line))+int64(len(frag)) > retainCap {
				truncated = true
				line = nil
			} else {
				line = append(line, frag...)
			}
		}
		if rerr == nil {
			return line, rawLen, truncated, nil
		}
		if errors.Is(rerr, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(rerr, io.EOF) {
			return nil, rawLen, truncated, io.ErrUnexpectedEOF
		}
		return nil, rawLen, truncated, rerr
	}
}
