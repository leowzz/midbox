package smtp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"mime"
	"net"
	netsmtp "net/smtp"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

func startTestService(t *testing.T, opts map[string]any) (*Service, string) {
	t.Helper()
	dir := t.TempDir()
	return startTestServiceInDir(t, dir, opts)
}

func startTestServiceInDir(t *testing.T, dataDir string, opts map[string]any) (*Service, string) {
	t.Helper()
	svc := New().(*Service)
	err := svc.Start(context.Background(), core.StartOptions{
		Project: "test",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dataDir,
		Options: opts,
	})
	if err != nil {
		t.Fatalf("start smtp service: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = svc.Stop(ctx)
	})
	return svc, svc.Addr()
}

type rawClient struct {
	t    *testing.T
	conn net.Conn
	br   *bufio.Reader
}

func dialRaw(t *testing.T, addr string) *rawClient {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	return &rawClient{t: t, conn: c, br: bufio.NewReader(c)}
}

func (c *rawClient) close() { _ = c.conn.Close() }

func (c *rawClient) readResp() (int, []string) {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var lines []string
	var code int
	for {
		line, err := c.br.ReadString('\n')
		if err != nil {
			c.t.Fatalf("read resp: %v", err)
		}
		line = strings.TrimRight(line, "\r\n")
		lines = append(lines, line)
		if len(line) < 3 {
			c.t.Fatalf("malformed smtp line: %q", line)
		}
		_, _ = fmt.Sscanf(line[:3], "%d", &code)
		if len(line) == 3 || line[3] == ' ' {
			return code, lines
		}
	}
}

func (c *rawClient) cmd(s string) (int, []string) {
	c.t.Helper()
	_ = c.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.WriteString(c.conn, s+"\r\n"); err != nil {
		c.t.Fatalf("write cmd %q: %v", s, err)
	}
	return c.readResp()
}

func TestServiceMeta(t *testing.T) {
	svc := New()
	meta := svc.Meta()
	if meta.Type != "smtp" || meta.DefaultPort != 1025 || meta.Category != "mail" || meta.Workbench != "mail" {
		t.Fatalf("unexpected meta: %+v", meta)
	}
	wantOpts := map[string]bool{
		"max_messages": false,
		"max_size_mb":  false,
		"persist":      false,
	}
	for _, opt := range meta.Options {
		if _, ok := wantOpts[opt.Key]; ok {
			wantOpts[opt.Key] = true
		}
	}
	for k, found := range wantOpts {
		if !found {
			t.Fatalf("missing OptionSpec %q", k)
		}
	}
}

func TestProtocolCommandsAndNetSMTP(t *testing.T) {
	svc, addr := startTestService(t, nil)

	// 1. Raw protocol greeting, EHLO, HELO, VRFY, HELP, NOOP, RSET, bad sequence 503, unknown 500, dot-unstuffing.
	cli := dialRaw(t, addr)
	defer cli.close()

	code, lines := cli.readResp()
	if code != 220 || !strings.Contains(lines[0], "midbox-smtp ESMTP Service Ready") {
		t.Fatalf("unexpected greeting: %d %v", code, lines)
	}

	code, lines = cli.cmd("EHLO client.local")
	if code != 250 {
		t.Fatalf("EHLO failed: %d %v", code, lines)
	}
	joined := strings.Join(lines, "\n")
	for _, ext := range []string{"SIZE", "8BITMIME", "PIPELINING", "AUTH PLAIN LOGIN"} {
		if !strings.Contains(joined, ext) {
			t.Fatalf("EHLO missing %q: %v", ext, lines)
		}
	}

	if c, _ := cli.cmd("VRFY alice@example.com"); c != 252 {
		t.Fatalf("expected 252 for VRFY, got %d", c)
	}
	if c, _ := cli.cmd("HELP"); c != 214 {
		t.Fatalf("expected 214 for HELP, got %d", c)
	}
	if c, _ := cli.cmd("NOOP"); c != 250 {
		t.Fatalf("expected 250 for NOOP, got %d", c)
	}
	if c, _ := cli.cmd("BOGUSCMD"); c != 500 {
		t.Fatalf("expected 500 for unknown command, got %d", c)
	}

	// Bad sequence: RCPT TO before MAIL FROM -> 503
	if c, _ := cli.cmd("RCPT TO:<bob@example.com>"); c != 503 {
		t.Fatalf("expected 503 for RCPT before MAIL, got %d", c)
	}
	// Bad sequence: DATA before MAIL FROM -> 503
	if c, _ := cli.cmd("DATA"); c != 503 {
		t.Fatalf("expected 503 for DATA before MAIL, got %d", c)
	}

	// MAIL FROM without RCPT TO then DATA -> 503
	if c, _ := cli.cmd("MAIL FROM:<> SIZE=128 BODY=8BITMIME"); c != 250 {
		t.Fatalf("expected 250 for null reverse-path MAIL FROM, got %d", c)
	}
	if c, _ := cli.cmd("MAIL FROM:<nested@example.com>"); c != 503 {
		t.Fatalf("expected 503 for nested MAIL FROM, got %d", c)
	}
	if c, _ := cli.cmd("DATA"); c != 503 {
		t.Fatalf("expected 503 for DATA before RCPT, got %d", c)
	}
	if c, _ := cli.cmd("RSET"); c != 250 {
		t.Fatalf("expected 250 for RSET, got %d", c)
	}

	// Send with dot-stuffing & multiple recipients
	if c, _ := cli.cmd("MAIL FROM:<sender@example.com>"); c != 250 {
		t.Fatalf("MAIL FROM failed: %d", c)
	}
	if c, _ := cli.cmd("RCPT TO:<a@example.com>"); c != 250 {
		t.Fatalf("RCPT 1 failed: %d", c)
	}
	if c, _ := cli.cmd("RCPT TO:<b@example.com>"); c != 250 {
		t.Fatalf("RCPT 2 failed: %d", c)
	}
	if c, _ := cli.cmd("DATA"); c != 354 {
		t.Fatalf("DATA failed: %d", c)
	}
	rawBody := "From: sender@example.com\r\n" +
		"To: a@example.com, b@example.com\r\n" +
		"Subject: Dot Unstuff Test\r\n\r\n" +
		"Line 1\r\n..Leading dot line\r\n...\r\n.\r\n"
	if _, err := io.WriteString(cli.conn, rawBody); err != nil {
		t.Fatalf("write data: %v", err)
	}
	if c, _ := cli.readResp(); c != 250 {
		t.Fatalf("expected 250 after DATA, got %d", c)
	}
	if c, _ := cli.cmd("QUIT"); c != 221 {
		t.Fatalf("expected 221 for QUIT, got %d", c)
	}

	// Verify dot-unstuffing worked
	res, err := svc.Inspect(context.Background(), "messages", nil)
	if err != nil {
		t.Fatalf("inspect messages: %v", err)
	}
	msgs := res.(map[string]any)["messages"].([]MessageSummary)
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}
	detailAny, err := svc.Inspect(context.Background(), "get", map[string]any{"id": msgs[0].ID})
	if err != nil {
		t.Fatalf("inspect get: %v", err)
	}
	detail := detailAny.(*MessageDetail)
	if !strings.Contains(detail.TextBody, "\r\n.Leading dot line\r\n..") {
		t.Fatalf("dot unstuffing mismatch: %q", detail.TextBody)
	}
	if len(detail.EnvelopeTo) != 2 {
		t.Fatalf("expected 2 envelope recipients, got %v", detail.EnvelopeTo)
	}

	// 2. Standard Go net/smtp.SendMail without auth
	msg := []byte("From: go@midbox.local\r\nTo: dev@midbox.local\r\nSubject: NetSMTP Works\r\n\r\nYour verification code is 774291.")
	if err := netsmtp.SendMail(addr, nil, "go@midbox.local", []string{"dev@midbox.local"}, msg); err != nil {
		t.Fatalf("net/smtp.SendMail failed: %v", err)
	}
	res, _ = svc.Inspect(context.Background(), "messages", map[string]any{"q": "774291"})
	matched := res.(map[string]any)["messages"].([]MessageSummary)
	if len(matched) != 1 || matched[0].OTPCode != "774291" {
		t.Fatalf("expected OTP 774291 matched, got %+v", matched)
	}

	// 3. Optional AUTH when username/password are empty + PIPELINING in one TCP write
	pcli := dialRaw(t, addr)
	defer pcli.close()
	pcli.readResp()
	pcli.cmd("EHLO pipe.local")
	optCreds := base64.StdEncoding.EncodeToString([]byte("\x00anyuser\x00anypass"))
	if c, _ := pcli.cmd("AUTH PLAIN " + optCreds); c != 235 {
		t.Fatalf("expected optional AUTH PLAIN 235, got %d", c)
	}
	pipelined := "MAIL FROM:<pipe@midbox.local>\r\nRCPT TO:<dst@midbox.local>\r\nDATA\r\n"
	if _, err := io.WriteString(pcli.conn, pipelined); err != nil {
		t.Fatalf("write pipelined: %v", err)
	}
	if c, _ := pcli.readResp(); c != 250 {
		t.Fatalf("pipelined MAIL FROM expected 250, got %d", c)
	}
	if c, _ := pcli.readResp(); c != 250 {
		t.Fatalf("pipelined RCPT TO expected 250, got %d", c)
	}
	if c, _ := pcli.readResp(); c != 354 {
		t.Fatalf("pipelined DATA expected 354, got %d", c)
	}
	if _, err := io.WriteString(pcli.conn, "Subject: Pipelined\r\n\r\nHello pipeline!\r\n.\r\nQUIT\r\n"); err != nil {
		t.Fatalf("write pipelined data: %v", err)
	}
	if c, _ := pcli.readResp(); c != 250 {
		t.Fatalf("pipelined DATA commit expected 250, got %d", c)
	}
	if c, _ := pcli.readResp(); c != 221 {
		t.Fatalf("pipelined QUIT expected 221, got %d", c)
	}
}

func TestProtocolAuthPlainAndLogin(t *testing.T) {
	_, addr := startTestService(t, nil)

	// Unauthenticated MAIL FROM succeeds in dev mode
	c0 := dialRaw(t, addr)
	defer c0.close()
	c0.readResp()
	c0.cmd("EHLO test.local")
	if code, _ := c0.cmd("MAIL FROM:<x@y.com>"); code != 250 {
		t.Fatalf("expected 250 without auth, got %d", code)
	}

	// Arbitrary credentials via AUTH PLAIN 1-step -> 235
	c1 := dialRaw(t, addr)
	defer c1.close()
	c1.readResp()
	c1.cmd("EHLO test.local")
	anyCreds := base64.StdEncoding.EncodeToString([]byte("\x00any-user\x00any-pass"))
	if code, _ := c1.cmd("AUTH PLAIN " + anyCreds); code != 235 {
		t.Fatalf("expected 235 for arbitrary 1-step AUTH PLAIN, got %d", code)
	}
	if code, _ := c1.cmd("MAIL FROM:<ok@y.com>"); code != 250 {
		t.Fatalf("expected 250 after auth, got %d", code)
	}

	// AUTH PLAIN 2-step -> 334 then 235
	c1b := dialRaw(t, addr)
	defer c1b.close()
	c1b.readResp()
	c1b.cmd("EHLO test2.local")
	if code, _ := c1b.cmd("AUTH PLAIN"); code != 334 {
		t.Fatalf("expected 334 challenge for 2-step AUTH PLAIN, got %d", code)
	}
	if code, _ := c1b.cmd(anyCreds); code != 235 {
		t.Fatalf("expected 235 for 2-step AUTH PLAIN, got %d", code)
	}

	// AUTH LOGIN 2-step challenge/response
	c2 := dialRaw(t, addr)
	defer c2.close()
	c2.readResp()
	c2.cmd("EHLO login.local")
	if code, lines := c2.cmd("AUTH LOGIN"); code != 334 || !strings.Contains(lines[0], "VXNlcm5hbWU6") {
		t.Fatalf("expected 334 username challenge, got %d %v", code, lines)
	}
	if code, lines := c2.cmd(base64.StdEncoding.EncodeToString([]byte("mailer"))); code != 334 || !strings.Contains(lines[0], "UGFzc3dvcmQ6") {
		t.Fatalf("expected 334 password challenge, got %d %v", code, lines)
	}
	if code, _ := c2.cmd(base64.StdEncoding.EncodeToString([]byte("anything"))); code != 235 {
		t.Fatalf("expected 235 for AUTH LOGIN, got %d", code)
	}

	// AUTH CRAM-MD5 and AUTH XOAUTH2 accepted permissively
	c3 := dialRaw(t, addr)
	defer c3.close()
	c3.readResp()
	c3.cmd("EHLO cram.local")
	if code, _ := c3.cmd("AUTH CRAM-MD5"); code != 334 {
		t.Fatalf("expected 334 for AUTH CRAM-MD5, got %d", code)
	}
	if code, _ := c3.cmd(base64.StdEncoding.EncodeToString([]byte("user deadbeef"))); code != 235 {
		t.Fatalf("expected 235 for AUTH CRAM-MD5, got %d", code)
	}

	c4 := dialRaw(t, addr)
	defer c4.close()
	c4.readResp()
	c4.cmd("EHLO oauth.local")
	if code, _ := c4.cmd("AUTH XOAUTH2 " + base64.StdEncoding.EncodeToString([]byte("user=a@b\x01auth=Bearer tok\x01\x01"))); code != 235 {
		t.Fatalf("expected 235 for AUTH XOAUTH2, got %d", code)
	}

	// Go net/smtp.PlainAuth over localhost
	host, _, _ := net.SplitHostPort(addr)
	auth := netsmtp.PlainAuth("", "prod-mailer", "prod-secret", host)
	if err := netsmtp.SendMail(addr, auth, "a@b.com", []string{"c@d.com"}, []byte("Subject: Authed\r\n\r\nHi")); err != nil {
		t.Fatalf("net/smtp.SendMail with PlainAuth failed: %v", err)
	}
}

func TestProtocolMaxSize552(t *testing.T) {
	_, addr := startTestService(t, map[string]any{
		"max_size_mb": 1, // 1 MiB
	})

	c := dialRaw(t, addr)
	defer c.close()
	c.readResp()
	c.cmd("EHLO size.local")

	// 1. Rejected via ESMTP SIZE parameter
	if code, _ := c.cmd("MAIL FROM:<a@b.com> SIZE=2097152"); code != 552 {
		t.Fatalf("expected 552 for oversized SIZE param, got %d", code)
	}

	// 2. Rejected during DATA transfer
	if code, _ := c.cmd("MAIL FROM:<a@b.com>"); code != 250 {
		t.Fatalf("MAIL FROM failed: %d", code)
	}
	if code, _ := c.cmd("RCPT TO:<b@c.com>"); code != 250 {
		t.Fatalf("RCPT TO failed: %d", code)
	}
	if code, _ := c.cmd("DATA"); code != 354 {
		t.Fatalf("DATA failed: %d", code)
	}
	chunk := strings.Repeat("A", 1000) + "\r\n"
	for i := 0; i < 1100; i++ { // ~1.1MB
		if _, err := io.WriteString(c.conn, chunk); err != nil {
			t.Fatalf("write chunk %d: %v", i, err)
		}
	}
	if _, err := io.WriteString(c.conn, ".\r\n"); err != nil {
		t.Fatalf("write dot: %v", err)
	}
	if code, _ := c.readResp(); code != 552 {
		t.Fatalf("expected 552 after oversized DATA, got %d", code)
	}
	// Session remains usable after 552
	if code, _ := c.cmd("NOOP"); code != 250 {
		t.Fatalf("expected 250 for NOOP after 552, got %d", code)
	}
}

func TestProtocolDataNoNewlineFloodAndUnterminatedEOF(t *testing.T) {
	svc, addr := startTestService(t, map[string]any{
		"max_size_mb": 1,
	})

	// 1. Mid-DATA EOF right after a bare "." without CRLF must abort, NOT store a truncated message.
	c1 := dialRaw(t, addr)
	c1.readResp()
	c1.cmd("EHLO eof.local")
	if code, _ := c1.cmd("MAIL FROM:<eof@midbox.local>"); code != 250 {
		t.Fatalf("MAIL FROM failed: %d", code)
	}
	if code, _ := c1.cmd("RCPT TO:<dst@midbox.local>"); code != 250 {
		t.Fatalf("RCPT TO failed: %d", code)
	}
	if code, _ := c1.cmd("DATA"); code != 354 {
		t.Fatalf("DATA failed: %d", code)
	}
	if _, err := io.WriteString(c1.conn, "Subject: Truncated\r\n\r\nPartial body\r\n."); err != nil {
		t.Fatalf("write partial DATA: %v", err)
	}
	c1.close()

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if svc.Metrics().Connections == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	res, err := svc.Inspect(context.Background(), "messages", nil)
	if err != nil {
		t.Fatalf("inspect messages: %v", err)
	}
	if len(res.(map[string]any)["messages"].([]MessageSummary)) != 0 {
		t.Fatalf("unterminated DATA ending with bare '.' on EOF must not be stored: %+v", res)
	}

	// 2. Single huge line with NO newline exceeding maxDrain (1MB + 8MB) must trigger 552 and close.
	c2 := dialRaw(t, addr)
	defer c2.close()
	c2.readResp()
	c2.cmd("EHLO flood.local")
	if code, _ := c2.cmd("MAIL FROM:<flood@midbox.local>"); code != 250 {
		t.Fatalf("MAIL FROM failed: %d", code)
	}
	if code, _ := c2.cmd("RCPT TO:<dst@midbox.local>"); code != 250 {
		t.Fatalf("RCPT TO failed: %d", code)
	}
	if code, _ := c2.cmd("DATA"); code != 354 {
		t.Fatalf("DATA failed: %d", code)
	}
	block := bytes.Repeat([]byte("X"), 64*1024)
	for i := 0; i < 160; i++ {
		_ = c2.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
		if _, werr := c2.conn.Write(block); werr != nil {
			break
		}
	}
	if code, _ := c2.readResp(); code != 552 {
		t.Fatalf("expected 552 for oversized single line without newline, got %d", code)
	}

	res, _ = svc.Inspect(context.Background(), "messages", nil)
	if len(res.(map[string]any)["messages"].([]MessageSummary)) != 0 {
		t.Fatalf("flooded DATA must not be stored: %+v", res)
	}
}

func TestStopWhileConnectionsActive(t *testing.T) {
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "stop-race",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: t.TempDir(),
	}); err != nil {
		t.Fatalf("start smtp: %v", err)
	}
	addr := svc.Addr()

	conns := make([]net.Conn, 0, 8)
	for i := 0; i < 8; i++ {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.Fatalf("dial %d: %v", i, err)
		}
		conns = append(conns, c)
	}
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()

	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	if err := svc.Stop(stopCtx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("Stop took too long with active connections: %v", time.Since(start))
	}
}

func TestMIMEParsingAndOTPExtraction(t *testing.T) {
	attContent := []byte("col1,col2\nfoo,bar\n")
	raw := BuildEML(ComposeOptions{
		From:     "通知系统 <notify@midbox.local>",
		To:       []string{"user@example.com"},
		Cc:       []string{"audit@example.com"},
		Subject:  "【安全提醒】您的登录验证码为 604819",
		TextBody: "您好，本次操作的验证码为：604819，有效期 5 分钟。",
		HTMLBody: `<html><body><p>验证码：<b>604819</b></p></body></html>`,
		Attachments: []ComposeAttachment{
			{
				Filename:    "report.csv",
				ContentType: "text/csv",
				Data:        attContent,
			},
		},
	})

	parsed, atts := ParseMIME(raw, time.Now().UTC(), true)
	if parsed.Subject != "【安全提醒】您的登录验证码为 604819" {
		t.Fatalf("subject decode mismatch: %q", parsed.Subject)
	}
	if !strings.Contains(parsed.TextBody, "604819") || !strings.Contains(parsed.HTMLBody, "<b>604819</b>") {
		t.Fatalf("bodies mismatch: text=%q html=%q", parsed.TextBody, parsed.HTMLBody)
	}
	if parsed.OTPCode != "604819" {
		t.Fatalf("expected OTP 604819, got %q (%v)", parsed.OTPCode, parsed.OTPCodes)
	}
	if len(atts) != 1 || atts[0].Filename != "report.csv" || !bytes.Equal(atts[0].Data, attContent) {
		t.Fatalf("attachment mismatch: %+v", atts)
	}

	// Test quoted-printable + RFC 2047 Q-encoding directly
	qpSubject := mime.QEncoding.Encode("utf-8", "Confirm Login: 9821")
	qpRaw := "From: Auth <auth@example.com>\r\n" +
		"To: dev@example.com\r\n" +
		"Subject: " + qpSubject + "\r\n" +
		"Content-Type: text/plain; charset=utf-8\r\n" +
		"Content-Transfer-Encoding: quoted-printable\r\n\r\n" +
		"Your security code is =39=38=32=31.\r\n"
	qpParsed, _ := ParseMIME([]byte(qpRaw), time.Now().UTC(), false)
	if qpParsed.Subject != "Confirm Login: 9821" {
		t.Fatalf("Q-encoded subject mismatch: %q", qpParsed.Subject)
	}
	if qpParsed.OTPCode != "9821" {
		t.Fatalf("expected OTP 9821 from quoted-printable, got %q", qpParsed.OTPCode)
	}
}

func TestPersistenceEvictionAndRestart(t *testing.T) {
	dir := t.TempDir()
	svc1, _ := startTestServiceInDir(t, dir, map[string]any{
		"max_messages": 10,
		"persist":      true,
	})

	// Seed 12 messages -> oldest 2 must be evicted so only 10 remain.
	var lastID string
	for i := 0; i < 12; i++ {
		res, err := svc1.Inspect(context.Background(), "send_test", map[string]any{
			"from":    "bot@midbox.local",
			"to":      "dev@midbox.local",
			"subject": fmt.Sprintf("Msg #%02d", i),
			"text":    fmt.Sprintf("Payload body %02d", i),
		})
		if err != nil {
			t.Fatalf("send_test %d: %v", i, err)
		}
		lastID = res.(map[string]any)["id"].(string)
	}
	if _, err := svc1.Inspect(context.Background(), "mark_read", map[string]any{"id": lastID}); err != nil {
		t.Fatalf("mark_read: %v", err)
	}

	// Verify eviction count
	listRes, _ := svc1.Inspect(context.Background(), "messages", map[string]any{"limit": 50})
	msgs := listRes.(map[string]any)["messages"].([]MessageSummary)
	if len(msgs) != 10 {
		t.Fatalf("expected 10 retained messages after eviction, got %d", len(msgs))
	}
	if msgs[0].Subject != "Msg #11" || !msgs[0].Read {
		t.Fatalf("expected newest Msg #11 marked read, got %+v", msgs[0])
	}
	if msgs[len(msgs)-1].Subject != "Msg #02" {
		t.Fatalf("expected oldest retained Msg #02, got %q", msgs[len(msgs)-1].Subject)
	}

	// Verify .eml files and index.jsonl exist on disk
	if _, err := os.Stat(filepath.Join(dir, "index.jsonl")); err != nil {
		t.Fatalf("index.jsonl missing: %v", err)
	}
	emlEntries, err := os.ReadDir(filepath.Join(dir, "messages"))
	if err != nil || len(emlEntries) != 10 {
		t.Fatalf("expected 10 .eml files on disk, got %d (err=%v)", len(emlEntries), err)
	}

	// Stop and start a brand new Service instance on the same DataDir
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = svc1.Stop(ctx)

	svc2, _ := startTestServiceInDir(t, dir, map[string]any{
		"max_messages": 10,
		"persist":      true,
	})
	listRes2, err := svc2.Inspect(context.Background(), "messages", map[string]any{"limit": 50})
	if err != nil {
		t.Fatalf("messages after restart: %v", err)
	}
	msgs2 := listRes2.(map[string]any)["messages"].([]MessageSummary)
	if len(msgs2) != 10 {
		t.Fatalf("expected 10 messages restored after restart, got %d", len(msgs2))
	}
	if msgs2[0].ID != lastID || !msgs2[0].Read {
		t.Fatalf("read state not restored: %+v", msgs2[0])
	}
}

func TestInspectorActions(t *testing.T) {
	svc, _ := startTestService(t, nil)
	ctx := context.Background()

	seedRes, err := svc.Inspect(ctx, "seed_demo", nil)
	if err != nil {
		t.Fatalf("seed_demo: %v", err)
	}
	if seedRes.(map[string]any)["count"].(int) < 4 {
		t.Fatalf("expected >=4 demo emails, got %+v", seedRes)
	}

	// Find attachment email and download attachment
	listRes, err := svc.Inspect(ctx, "messages", map[string]any{"q": "MB-2026-0841"})
	if err != nil {
		t.Fatalf("messages search: %v", err)
	}
	msgs := listRes.(map[string]any)["messages"].([]MessageSummary)
	if len(msgs) != 1 || msgs[0].AttachmentCount < 1 {
		t.Fatalf("expected invoice email with attachment, got %+v", msgs)
	}
	attRes, err := svc.Inspect(ctx, "attachment", map[string]any{"id": msgs[0].ID, "index": 0})
	if err != nil {
		t.Fatalf("attachment inspect: %v", err)
	}
	attMap := attRes.(map[string]any)
	decoded, err := base64.StdEncoding.DecodeString(attMap["content_base64"].(string))
	if err != nil || !strings.Contains(string(decoded), "MidBox Pro Seat") {
		t.Fatalf("attachment content mismatch: %q err=%v", string(decoded), err)
	}

	// Stats
	statsRes, err := svc.Inspect(ctx, "stats", nil)
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if statsRes.(map[string]any)["total_messages"].(int) < 4 {
		t.Fatalf("unexpected stats: %+v", statsRes)
	}

	// Delete one & clear all
	if _, err := svc.Inspect(ctx, "delete", map[string]any{"id": msgs[0].ID}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	clearRes, err := svc.Inspect(ctx, "clear", nil)
	if err != nil {
		t.Fatalf("clear: %v", err)
	}
	if clearRes.(map[string]any)["deleted"].(int) < 3 {
		t.Fatalf("unexpected clear result: %+v", clearRes)
	}
}

func BenchmarkSMTPDeliver(b *testing.B) {
	svc := New().(*Service)
	err := svc.Start(context.Background(), core.StartOptions{
		Project: "bench",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: b.TempDir(),
		Options: map[string]any{
			"max_messages": 500,
			"persist":      false,
		},
	})
	if err != nil {
		b.Fatalf("start smtp: %v", err)
	}
	defer func() {
		_ = svc.Stop(context.Background())
	}()

	addr := svc.Addr()
	payload := []byte("From: bench@midbox.local\r\nTo: dev@midbox.local\r\nSubject: Bench OTP 123456\r\n\r\nYour verification code is 123456.\r\n")

	client, err := netsmtp.Dial(addr)
	if err != nil {
		b.Fatalf("dial smtp: %v", err)
	}
	defer func() { _ = client.Close() }()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := client.Mail("bench@midbox.local"); err != nil {
			b.Fatalf("MAIL: %v", err)
		}
		if err := client.Rcpt("dev@midbox.local"); err != nil {
			b.Fatalf("RCPT: %v", err)
		}
		w, err := client.Data()
		if err != nil {
			b.Fatalf("DATA: %v", err)
		}
		if _, err := w.Write(payload); err != nil {
			b.Fatalf("write payload: %v", err)
		}
		if err := w.Close(); err != nil {
			b.Fatalf("close DATA: %v", err)
		}
	}
	b.StopTimer()
	_ = client.Quit()
}
