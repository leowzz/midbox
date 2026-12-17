package smoke

import (
	"bufio"
	"encoding/base64"
	"fmt"
	"io"
	"mime"
	"net"
	netsmtp "net/smtp"
	"strings"
	"testing"
	"time"

	"github.com/leo/midbox/internal/services/smtp"
)

type smtpRawClient struct {
	t    *testing.T
	conn net.Conn
	br   *bufio.Reader
}

func dialSMTP(t *testing.T, addr string) *smtpRawClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial smtp %s: %v", addr, err)
	}
	return &smtpRawClient{t: t, conn: conn, br: bufio.NewReader(conn)}
}

func (c *smtpRawClient) close() { _ = c.conn.Close() }

func (c *smtpRawClient) readResp() (int, []string) {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	var lines []string
	var code int
	for {
		line, err := c.br.ReadString('\n')
		if err != nil {
			c.t.Fatalf("smtp read: %v", err)
		}
		line = strings.TrimRight(line, "\r\n")
		lines = append(lines, line)
		if len(line) < 3 {
			c.t.Fatalf("malformed smtp reply: %q", line)
		}
		_, _ = fmt.Sscanf(line[:3], "%d", &code)
		if len(line) == 3 || line[3] == ' ' {
			return code, lines
		}
	}
}

func (c *smtpRawClient) cmd(line string) (int, []string) {
	c.t.Helper()
	_ = c.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(c.conn, line+"\r\n"); err != nil {
		c.t.Fatalf("smtp write %q: %v", line, err)
	}
	return c.readResp()
}

func TestSmokeSMTP(t *testing.T) {
	env := startEnv(t)
	_ = env.sup.Registry().Register(smtp.New)

	addr := env.startService(t, "smtp", map[string]any{
		"username":     "",
		"password":     "",
		"max_messages": 200,
		"max_size_mb":  10,
		"persist":      true,
	})

	t.Run("protocol/net_smtp_and_raw_mime", func(t *testing.T) {
		// 1. Real Go net/smtp.SendMail
		plainMsg := []byte("From: ci@midbox.local\r\n" +
			"To: alice@midbox.local\r\n" +
			"Subject: Smoke Login Code 391842\r\n\r\n" +
			"Your verification code is 391842.\r\n")
		if err := netsmtp.SendMail(addr, nil, "ci@midbox.local", []string{"alice@midbox.local"}, plainMsg); err != nil {
			t.Fatalf("net/smtp.SendMail failed: %v", err)
		}

		// 2. Raw TCP multipart MIME with HTML, plain text, UTF-8 RFC 2047 subject, attachment, and 503 sequence check
		cli := dialSMTP(t, addr)
		defer cli.close()

		code, lines := cli.readResp()
		if code != 220 || !strings.Contains(lines[0], "midbox-smtp ESMTP Service Ready") {
			t.Fatalf("unexpected banner: %d %v", code, lines)
		}
		code, lines = cli.cmd("EHLO smoke.local")
		if code != 250 {
			t.Fatalf("EHLO failed: %d %v", code, lines)
		}

		// 503 bad sequence: RCPT TO & DATA before MAIL FROM
		if c, _ := cli.cmd("RCPT TO:<bob@midbox.local>"); c != 503 {
			t.Fatalf("expected 503 for RCPT before MAIL, got %d", c)
		}
		if c, _ := cli.cmd("DATA"); c != 503 {
			t.Fatalf("expected 503 for DATA before MAIL, got %d", c)
		}

		if c, _ := cli.cmd("MAIL FROM:<billing@midbox.local> BODY=8BITMIME"); c != 250 {
			t.Fatalf("MAIL FROM failed: %d", c)
		}
		if c, _ := cli.cmd("RCPT TO:<bob@midbox.local>"); c != 250 {
			t.Fatalf("RCPT 1 failed: %d", c)
		}
		if c, _ := cli.cmd("RCPT TO:<carol@midbox.local>"); c != 250 {
			t.Fatalf("RCPT 2 failed: %d", c)
		}
		if c, _ := cli.cmd("DATA"); c != 354 {
			t.Fatalf("DATA failed: %d", c)
		}

		utf8Subj := mime.BEncoding.Encode("utf-8", "中文账单通知：验证码 884512")
		attB64 := base64.StdEncoding.EncodeToString([]byte("invoice_id,amount\nINV-01,99.50\n"))
		mimeBody := "From: Billing <billing@midbox.local>\r\n" +
			"To: bob@midbox.local, carol@midbox.local\r\n" +
			"Subject: " + utf8Subj + "\r\n" +
			"MIME-Version: 1.0\r\n" +
			"Content-Type: multipart/mixed; boundary=\"mix-smoke-1\"\r\n\r\n" +
			"--mix-smoke-1\r\n" +
			"Content-Type: multipart/alternative; boundary=\"alt-smoke-1\"\r\n\r\n" +
			"--alt-smoke-1\r\n" +
			"Content-Type: text/plain; charset=utf-8\r\n\r\n" +
			"您好，验证码为：884512。\r\n..dot-stuffed line\r\n" +
			"--alt-smoke-1\r\n" +
			"Content-Type: text/html; charset=utf-8\r\n\r\n" +
			"<html><body><h1>中文账单</h1><p>验证码：<strong>884512</strong></p></body></html>\r\n" +
			"--alt-smoke-1--\r\n" +
			"--mix-smoke-1\r\n" +
			"Content-Type: text/csv; name=\"bill.csv\"\r\n" +
			"Content-Disposition: attachment; filename=\"bill.csv\"\r\n" +
			"Content-Transfer-Encoding: base64\r\n\r\n" +
			attB64 + "\r\n" +
			"--mix-smoke-1--\r\n" +
			".\r\n"
		if _, err := io.WriteString(cli.conn, mimeBody); err != nil {
			t.Fatalf("write mime DATA: %v", err)
		}
		if c, _ := cli.readResp(); c != 250 {
			t.Fatalf("expected 250 after MIME DATA, got %d", c)
		}
		if c, _ := cli.cmd("QUIT"); c != 221 {
			t.Fatalf("expected 221 on QUIT, got %d", c)
		}

		// Verify parsed UTF-8 subject, HTML, text, dot-unstuffing, OTP, and attachment via Inspector
		res := env.inspect(t, "smtp", "messages", map[string]any{"q": "中文账单通知"})
		msgs := res["messages"].([]any)
		if len(msgs) != 1 {
			t.Fatalf("expected 1 UTF-8 MIME email, got %+v", res)
		}
		m0 := msgs[0].(map[string]any)
		if m0["otp_code"] != "884512" {
			t.Fatalf("expected otp_code 884512, got %+v", m0["otp_code"])
		}
		msgID := m0["id"].(string)
		detail := env.inspect(t, "smtp", "get", map[string]any{"id": msgID})
		if !strings.Contains(detail["text_body"].(string), ".dot-stuffed line") {
			t.Fatalf("dot-unstuffing failed: %q", detail["text_body"])
		}
		if !strings.Contains(detail["html_body"].(string), "<h1>中文账单</h1>") {
			t.Fatalf("html_body mismatch: %q", detail["html_body"])
		}
		att := env.inspect(t, "smtp", "attachment", map[string]any{"id": msgID, "index": 0})
		rawAtt, err := base64.StdEncoding.DecodeString(att["content_base64"].(string))
		if err != nil || !strings.Contains(string(rawAtt), "INV-01,99.50") {
			t.Fatalf("attachment mismatch: %q err=%v", string(rawAtt), err)
		}
	})

	t.Run("protocol/auth_enforcement", func(t *testing.T) {
		addr = env.updateServiceConfig(t, "smtp", map[string]any{
			"username":     "smokeuser",
			"password":     "smokepass",
			"max_messages": 200,
			"max_size_mb":  10,
			"persist":      true,
		})

		cli := dialSMTP(t, addr)
		defer cli.close()
		cli.readResp()
		cli.cmd("EHLO auth.local")

		// 530 before auth
		if c, _ := cli.cmd("MAIL FROM:<unauth@midbox.local>"); c != 530 {
			t.Fatalf("expected 530 when auth required, got %d", c)
		}
		// 535 on bad creds
		bad := base64.StdEncoding.EncodeToString([]byte("\x00smokeuser\x00badpass"))
		if c, _ := cli.cmd("AUTH PLAIN " + bad); c != 535 {
			t.Fatalf("expected 535 on bad creds, got %d", c)
		}
		// AUTH LOGIN success
		if c, _ := cli.cmd("AUTH LOGIN"); c != 334 {
			t.Fatalf("expected 334 for AUTH LOGIN, got %d", c)
		}
		if c, _ := cli.cmd(base64.StdEncoding.EncodeToString([]byte("smokeuser"))); c != 334 {
			t.Fatalf("expected 334 password prompt, got %d", c)
		}
		if c, _ := cli.cmd(base64.StdEncoding.EncodeToString([]byte("smokepass"))); c != 235 {
			t.Fatalf("expected 235 after valid AUTH LOGIN, got %d", c)
		}
		cli.cmd("QUIT")

		// net/smtp.PlainAuth success
		host, _, _ := net.SplitHostPort(addr)
		auth := netsmtp.PlainAuth("", "smokeuser", "smokepass", host)
		if err := netsmtp.SendMail(addr, auth, "auth@midbox.local", []string{"dev@midbox.local"}, []byte("Subject: Auth OK\r\n\r\nAuthenticated.")); err != nil {
			t.Fatalf("net/smtp with PlainAuth failed: %v", err)
		}

		// Restore anonymous config
		addr = env.updateServiceConfig(t, "smtp", map[string]any{
			"username":     "",
			"password":     "",
			"max_messages": 200,
			"max_size_mb":  10,
			"persist":      true,
		})
	})

	t.Run("inspector/actions", func(t *testing.T) {
		seed := env.inspect(t, "smtp", "seed_demo", nil)
		if seed["status"] != "seeded" || int(seed["count"].(float64)) < 4 {
			t.Fatalf("seed_demo unexpected: %+v", seed)
		}

		sent := env.inspect(t, "smtp", "send_test", map[string]any{
			"from":    "tester@midbox.local",
			"to":      "inbox@midbox.local",
			"subject": "Inspector Smoke Send",
			"text":    "Smoke body token alpha-9981",
			"html":    "<p>Smoke body token <b>alpha-9981</b></p>",
		})
		sentID := sent["id"].(string)
		if sentID == "" {
			t.Fatalf("send_test missing id: %+v", sent)
		}

		// Search & pagination
		found := env.inspect(t, "smtp", "messages", map[string]any{
			"q":      "alpha-9981",
			"limit":  10,
			"offset": 0,
		})
		if len(found["messages"].([]any)) != 1 {
			t.Fatalf("expected 1 matched message for alpha-9981, got %+v", found)
		}

		// Get full detail
		detail := env.inspect(t, "smtp", "get", map[string]any{"id": sentID})
		if detail["subject"] != "Inspector Smoke Send" || !strings.Contains(detail["raw"].(string), "Inspector Smoke Send") {
			t.Fatalf("get detail mismatch: %+v", detail)
		}

		// Mark read
		mr := env.inspect(t, "smtp", "mark_read", map[string]any{"id": sentID, "read": true})
		if mr["read"] != true {
			t.Fatalf("mark_read unexpected: %+v", mr)
		}

		// Delete the test message
		del := env.inspect(t, "smtp", "delete", map[string]any{"id": sentID})
		if del["deleted"] != true {
			t.Fatalf("delete unexpected: %+v", del)
		}

		// Stats check
		st := env.inspect(t, "smtp", "stats", nil)
		if int(st["total_messages"].(float64)) < 4 {
			t.Fatalf("stats total_messages unexpected: %+v", st)
		}
	})

	t.Run("persistence/restart", func(t *testing.T) {
		// Record current messages and mark one read before restart
		before := env.inspect(t, "smtp", "messages", map[string]any{"q": "MB-2026-0841"})
		bMsgs := before["messages"].([]any)
		if len(bMsgs) != 1 {
			t.Fatalf("expected invoice demo email before restart, got %+v", before)
		}
		invoiceID := bMsgs[0].(map[string]any)["id"].(string)
		env.inspect(t, "smtp", "mark_read", map[string]any{"id": invoiceID, "read": true})

		totalBefore := int(env.inspect(t, "smtp", "stats", nil)["total_messages"].(float64))

		// Restart SMTP service via Console API
		addr = env.restartService(t, "smtp")

		// Verify all messages, read state, raw .eml, and attachment survive restart
		totalAfter := int(env.inspect(t, "smtp", "stats", nil)["total_messages"].(float64))
		if totalAfter != totalBefore {
			t.Fatalf("message count changed across restart: before=%d after=%d", totalBefore, totalAfter)
		}
		detail := env.inspect(t, "smtp", "get", map[string]any{"id": invoiceID})
		if detail["read"] != true {
			t.Fatalf("read state lost across restart: %+v", detail["read"])
		}
		if !strings.Contains(detail["raw"].(string), "MB-2026-0841") {
			t.Fatalf("raw .eml content missing across restart")
		}
		att := env.inspect(t, "smtp", "attachment", map[string]any{"id": invoiceID, "index": 0})
		rawCSV, err := base64.StdEncoding.DecodeString(att["content_base64"].(string))
		if err != nil || !strings.Contains(string(rawCSV), "MidBox Pro Seat") {
			t.Fatalf("attachment lost across restart: %q err=%v", string(rawCSV), err)
		}
	})
}
