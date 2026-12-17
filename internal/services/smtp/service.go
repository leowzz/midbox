package smtp

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

// Service implements an embedded zero-CGO SMTP / ESMTP Mail Catcher for MidBox.
type Service struct {
	mu       sync.Mutex
	listener net.Listener
	server   *smtpServer
	store    *messageStore
	opts     core.StartOptions
	running  atomic.Bool

	username    string
	password    string
	maxMessages int
	maxSizeMB   int
	persist     bool

	opsPerSec atomic.Uint64 // ops/s * 100
	startedAt time.Time

	connMu sync.Mutex
	active map[net.Conn]struct{}
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// New creates a new unstarted SMTP Mail Catcher middleware instance.
func New() core.Service {
	return &Service{
		active: make(map[net.Conn]struct{}),
	}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "smtp",
		DisplayName: "SMTP Mail Catcher",
		Category:    "mail",
		Engine:      "EML Files + JSONL Index",
		Protocol:    "SMTP / ESMTP",
		DefaultHost: "127.0.0.1",
		DefaultPort: 1025,
		Workbench:   "mail",
		Description: "Embedded SMTP/ESMTP mail catcher with MIME parsing, attachment download, OTP code extraction, HTML preview, and persistent .eml storage.",
		Options: []core.OptionSpec{
			{
				Key:         "username",
				Label:       "Username",
				Type:        "string",
				Default:     "",
				Description: "Optional SMTP AUTH username (leave empty along with password for anonymous access).",
			},
			{
				Key:         "password",
				Label:       "Password",
				Type:        "string",
				Default:     "",
				Description: "Optional SMTP AUTH password (required alongside username to enforce AUTH).",
			},
			{
				Key:         "max_messages",
				Label:       "Max Messages",
				Type:        "int",
				Default:     500,
				Description: "Maximum caught emails retained before evicting oldest (10-50000).",
			},
			{
				Key:         "max_size_mb",
				Label:       "Max Message Size (MB)",
				Type:        "int",
				Default:     10,
				Description: "Maximum SMTP message size in megabytes advertised via ESMTP SIZE (1-100).",
			},
			{
				Key:         "persist",
				Label:       "Persist Messages",
				Type:        "bool",
				Default:     true,
				Description: "Persist raw .eml files and index.jsonl under DataDir across restarts.",
			},
		},
	}
}

func (s *Service) Start(ctx context.Context, opts core.StartOptions) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running.Load() {
		return nil
	}

	s.opts = opts
	s.username = optString(opts.Options, "username", "")
	s.password = optString(opts.Options, "password", "")
	s.maxMessages = clampInt(optInt(opts.Options, "max_messages", 500), 10, 50000)
	s.maxSizeMB = clampInt(optInt(opts.Options, "max_size_mb", 10), 1, 100)
	s.persist = optBool(opts.Options, "persist", true)

	store, err := newMessageStore(opts.DataDir, s.maxMessages, s.persist)
	if err != nil {
		return err
	}

	addr := fmt.Sprintf("%s:%d", opts.Host, opts.Port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}

	srv := newSMTPServer(store, s.username, s.password, s.maxSizeMB)
	stopCh := make(chan struct{})

	s.store = store
	s.server = srv
	s.listener = ln
	s.startedAt = time.Now()
	s.stopCh = stopCh
	s.running.Store(true)

	s.wg.Add(2)
	go s.acceptLoop(ln, srv)
	go s.opsMeterLoop(srv, stopCh)

	return nil
}

func (s *Service) Stop(ctx context.Context) error {
	s.mu.Lock()
	if !s.running.Swap(false) {
		s.mu.Unlock()
		return nil
	}
	close(s.stopCh)
	ln := s.listener
	store := s.store
	s.mu.Unlock()

	if ln != nil {
		_ = ln.Close()
	}

	s.connMu.Lock()
	for c := range s.active {
		_ = c.Close()
	}
	s.connMu.Unlock()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}

	if store != nil {
		_ = store.Close()
	}
	return nil
}

// Addr returns the bound listener address (useful when started on port 0 in tests).
func (s *Service) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return fmt.Sprintf("%s:%d", s.opts.Host, s.opts.Port)
}

func (s *Service) Metrics() core.ServiceMetrics {
	s.mu.Lock()
	srv := s.server
	store := s.store
	startedAt := s.startedAt
	maxMessages := s.maxMessages
	maxSizeMB := s.maxSizeMB
	persist := s.persist
	s.mu.Unlock()

	if srv == nil || store == nil {
		return core.ServiceMetrics{}
	}

	totalMsgs, unreadMsgs, storageBytes := store.Stats()
	uptime := int64(0)
	if s.running.Load() && !startedAt.IsZero() {
		uptime = int64(time.Since(startedAt).Seconds())
	}

	return core.ServiceMetrics{
		Connections:   srv.activeConns.Load(),
		TotalOps:      srv.totalOps.Load(),
		OpsPerSec:     float64(s.opsPerSec.Load()) / 100.0,
		ErrorCount:    srv.errorCount.Load(),
		StorageBytes:  storageBytes,
		ItemCount:     int64(totalMsgs),
		UptimeSeconds: uptime,
		Extra: map[string]any{
			"total_messages":    totalMsgs,
			"unread_messages":   unreadMsgs,
			"messages_received": srv.messagesReceived.Load(),
			"auth_enabled":      srv.authRequired(),
			"max_messages":      maxMessages,
			"max_size_mb":       maxSizeMB,
			"persist":           persist,
		},
	}
}

func (s *Service) acceptLoop(ln net.Listener, srv *smtpServer) {
	defer s.wg.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if !s.running.Load() || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		s.connMu.Lock()
		if !s.running.Load() {
			s.connMu.Unlock()
			_ = conn.Close()
			return
		}
		s.active[conn] = struct{}{}
		s.wg.Add(1)
		s.connMu.Unlock()

		go func(c net.Conn) {
			defer s.wg.Done()
			defer func() {
				s.connMu.Lock()
				delete(s.active, c)
				s.connMu.Unlock()
				_ = c.Close()
			}()
			srv.handleConn(c)
		}(conn)
	}
}

func (s *Service) opsMeterLoop(srv *smtpServer, stopCh <-chan struct{}) {
	defer s.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	prev := srv.totalOps.Load()
	for {
		select {
		case <-ticker.C:
			cur := srv.totalOps.Load()
			diff := cur - prev
			prev = cur
			if diff < 0 {
				diff = 0
			}
			s.opsPerSec.Store(uint64(diff * 100))
		case <-stopCh:
			return
		}
	}
}

// Inspect implements core.Inspector for the MidBox Mail Workbench.
func (s *Service) Inspect(ctx context.Context, action string, params map[string]any) (any, error) {
	s.mu.Lock()
	running := s.running.Load()
	srv := s.server
	store := s.store
	opts := s.opts
	username := s.username
	maxMessages := s.maxMessages
	maxSizeMB := s.maxSizeMB
	persist := s.persist
	startedAt := s.startedAt
	s.mu.Unlock()

	if !running || srv == nil || store == nil {
		return nil, fmt.Errorf("smtp service is not running")
	}

	switch action {
	case "messages":
		q := optString(params, "q", "")
		limit := optInt(params, "limit", 50)
		offset := optInt(params, "offset", 0)
		items, total, unread, matched := store.List(q, limit, offset)
		return map[string]any{
			"messages": items,
			"total":    total,
			"unread":   unread,
			"matched":  matched,
			"limit":    limit,
			"offset":   offset,
		}, nil

	case "get":
		id := strings.TrimSpace(optString(params, "id", ""))
		if id == "" {
			return nil, fmt.Errorf("missing id")
		}
		detail, err := store.Get(id)
		if err != nil {
			return nil, err
		}
		return detail, nil

	case "attachment":
		id := strings.TrimSpace(optString(params, "id", ""))
		if id == "" {
			return nil, fmt.Errorf("missing id")
		}
		idx := optInt(params, "index", -1)
		if idx < 0 {
			if attID := strings.TrimSpace(optString(params, "attachment_id", "")); strings.HasPrefix(attID, "att-") {
				if parsed, err := strconv.Atoi(strings.TrimPrefix(attID, "att-")); err == nil {
					idx = parsed
				}
			}
		}
		if idx < 0 {
			idx = 0
		}
		att, err := store.GetAttachment(id, idx)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"message_id":     id,
			"id":             att.ID,
			"index":          att.Index,
			"filename":       att.Filename,
			"content_type":   att.ContentType,
			"size":           att.Size,
			"inline":         att.Inline,
			"content_id":     att.ContentID,
			"content_base64": base64.StdEncoding.EncodeToString(att.Data),
		}, nil

	case "send_test":
		from := strings.TrimSpace(optString(params, "from", "noreply@midbox.local"))
		if from == "" {
			from = "noreply@midbox.local"
		}
		toList := optStringSlice(params, "to")
		if len(toList) == 0 {
			toList = []string{"dev@midbox.local"}
		}
		subject := optString(params, "subject", "Test Email from MidBox")
		textBody := optString(params, "text", "")
		if textBody == "" {
			textBody = optString(params, "text_body", "")
		}
		htmlBody := optString(params, "html", "")
		if htmlBody == "" {
			htmlBody = optString(params, "html_body", "")
		}
		if textBody == "" && htmlBody == "" {
			textBody = "Hello from MidBox SMTP Mail Catcher."
		}

		raw := BuildEML(ComposeOptions{
			From:     from,
			To:       toList,
			Subject:  subject,
			TextBody: textBody,
			HTMLBody: htmlBody,
		})
		summary, err := store.Add(from, toList, "console", "midbox-console", raw)
		if err != nil {
			return nil, err
		}
		srv.totalOps.Add(1)
		srv.messagesReceived.Add(1)
		return map[string]any{
			"status":  "sent",
			"id":      summary.ID,
			"message": summary,
		}, nil

	case "mark_read":
		id := strings.TrimSpace(optString(params, "id", ""))
		if id == "" {
			return nil, fmt.Errorf("missing id")
		}
		read := optBool(params, "read", true)
		if err := store.MarkRead(id, read); err != nil {
			return nil, err
		}
		srv.totalOps.Add(1)
		return map[string]any{
			"status": "ok",
			"id":     id,
			"read":   read,
		}, nil

	case "delete":
		id := strings.TrimSpace(optString(params, "id", ""))
		if id == "" {
			return nil, fmt.Errorf("missing id")
		}
		deleted, err := store.Delete(id)
		if err != nil {
			return nil, err
		}
		srv.totalOps.Add(1)
		return map[string]any{
			"status":  "deleted",
			"id":      id,
			"deleted": deleted,
		}, nil

	case "clear":
		deleted, err := store.Clear()
		if err != nil {
			return nil, err
		}
		srv.totalOps.Add(1)
		return map[string]any{
			"status":  "cleared",
			"deleted": deleted,
		}, nil

	case "seed_demo":
		ids, err := s.seedDemoMessages(store, srv)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"status": "seeded",
			"count":  len(ids),
			"ids":    ids,
		}, nil

	case "stats":
		totalMsgs, unreadMsgs, storageBytes := store.Stats()
		uptime := int64(0)
		if !startedAt.IsZero() {
			uptime = int64(time.Since(startedAt).Seconds())
		}
		return map[string]any{
			"total_messages":    totalMsgs,
			"unread_messages":   unreadMsgs,
			"storage_bytes":     storageBytes,
			"connections":       srv.activeConns.Load(),
			"total_ops":         srv.totalOps.Load(),
			"ops_per_sec":       float64(s.opsPerSec.Load()) / 100.0,
			"error_count":       srv.errorCount.Load(),
			"messages_received": srv.messagesReceived.Load(),
			"uptime_seconds":    uptime,
			"host":              opts.Host,
			"port":              opts.Port,
			"auth_enabled":      srv.authRequired(),
			"username":          username,
			"max_messages":      maxMessages,
			"max_size_mb":       maxSizeMB,
			"persist":           persist,
		}, nil

	default:
		return nil, fmt.Errorf("unsupported smtp inspect action %q", action)
	}
}

func (s *Service) seedDemoMessages(store *messageStore, srv *smtpServer) ([]string, error) {
	now := time.Now().UTC()
	invoiceCSV := "item,qty,unit_price,total\nMidBox Pro Seat,5,29.00,145.00\nDedicated Support,1,99.00,99.00\n"
	badgeSVG := `<svg xmlns="http://www.w3.org/2000/svg" width="120" height="32"><rect width="120" height="32" rx="6" fill="#18181b"/><text x="16" y="21" fill="#ffffff" font-family="monospace" font-size="13">MIDBOX OK</text></svg>`

	samples := []ComposeOptions{
		{
			From:    "MidBox Billing <billing@midbox.local>",
			To:      []string{"finance@acme.dev"},
			Cc:      []string{"ops@acme.dev"},
			Subject: "Order #MB-2026-0841 Receipt & Monthly Invoice",
			Date:    now.Add(-25 * time.Minute),
			TextBody: "Thank you for your payment of $244.00.\n" +
				"Order ID: MB-2026-0841\n" +
				"Items:\n" +
				"- MidBox Pro Seat x5: $145.00\n" +
				"- Dedicated Support x1: $99.00\n" +
				"A CSV breakdown is attached to this email.",
			HTMLBody: `<!doctype html><html><body style="font-family:-apple-system,BlinkMacSystemFont,sans-serif;background:#f6f6f4;padding:24px;color:#161615;">
<div style="max-width:560px;margin:0 auto;background:#ffffff;border:1px solid #e5e5e0;border-radius:10px;padding:24px;">
  <h2 style="margin:0 0 8px;font-size:18px;">Payment Confirmed</h2>
  <p style="margin:0 0 16px;color:#6c6c66;font-size:13px;">Order <strong>#MB-2026-0841</strong> · Paid on ` + now.Format("2006-01-02") + `</p>
  <table style="width:100%;border-collapse:collapse;font-size:13px;margin-bottom:16px;">
    <thead><tr style="border-bottom:1px solid #e5e5e0;text-align:left;color:#6c6c66;"><th style="padding:8px 0;">Item</th><th style="padding:8px 0;">Qty</th><th style="padding:8px 0;text-align:right;">Total</th></tr></thead>
    <tbody>
      <tr style="border-bottom:1px solid #f0f0eb;"><td style="padding:8px 0;">MidBox Pro Seat</td><td style="padding:8px 0;">5</td><td style="padding:8px 0;text-align:right;font-family:monospace;">$145.00</td></tr>
      <tr style="border-bottom:1px solid #f0f0eb;"><td style="padding:8px 0;">Dedicated Support</td><td style="padding:8px 0;">1</td><td style="padding:8px 0;text-align:right;font-family:monospace;">$99.00</td></tr>
      <tr><td colspan="2" style="padding:10px 0;font-weight:600;">Total Paid</td><td style="padding:10px 0;text-align:right;font-weight:600;font-family:monospace;">$244.00</td></tr>
    </tbody>
  </table>
  <p style="margin:0;color:#6c6c66;font-size:12px;">CSV invoice and verified stamp are attached.</p>
</div></body></html>`,
			Attachments: []ComposeAttachment{
				{
					Filename:    "invoice-MB-2026-0841.csv",
					ContentType: "text/csv",
					Data:        []byte(invoiceCSV),
				},
				{
					Filename:    "verified-stamp.svg",
					ContentType: "image/svg+xml",
					Data:        []byte(badgeSVG),
					Inline:      true,
					ContentID:   "stamp@midbox.local",
				},
			},
		},
		{
			From:    "监控告警 <alerts@ops.midbox.local>",
			To:      []string{"oncall@acme.dev"},
			Subject: "[告警恢复] 华东节点支付网关 P99 延迟恢复正常",
			Date:    now.Add(-14 * time.Minute),
			TextBody: "服务：payment-gateway-cn-east\n" +
				"状态：已恢复 (OK)\n" +
				"当前 P99 延迟：42ms（阈值 250ms）\n" +
				"持续时长：3 分 18 秒",
			HTMLBody: `<!doctype html><html><body style="font-family:-apple-system,sans-serif;background:#f6f6f4;padding:20px;color:#161615;">
<div style="max-width:520px;margin:0 auto;background:#ffffff;border:1px solid #e5e5e0;border-radius:10px;padding:20px;">
  <div style="display:inline-block;background:#dcfce7;color:#15803d;font-size:12px;font-weight:600;padding:3px 10px;border-radius:99px;margin-bottom:10px;">已恢复 · RESOLVED</div>
  <h3 style="margin:0 0 10px;font-size:16px;">华东节点支付网关 P99 延迟恢复正常</h3>
  <p style="margin:0 0 6px;font-size:13px;color:#444;">实例集群：<code>payment-gateway-cn-east</code></p>
  <p style="margin:0 0 6px;font-size:13px;color:#444;">当前 P99 延迟：<strong>42 ms</strong>（阈值 250 ms）</p>
  <p style="margin:0;font-size:12px;color:#6c6c66;">故障窗口持续 3 分 18 秒，自动扩容节点已全部就绪。</p>
</div></body></html>`,
		},
		{
			From:    "MidBox Auth <no-reply@auth.midbox.local>",
			To:      []string{"alice@acme.dev"},
			Subject: "Your MidBox verification code is 519304",
			Date:    now.Add(-5 * time.Minute),
			TextBody: "Hi Alice,\n\n" +
				"Your one-time verification code is: 519304\n\n" +
				"This code expires in 10 minutes. If you did not request this login, you can safely ignore this email.",
			HTMLBody: `<!doctype html><html><body style="font-family:-apple-system,sans-serif;background:#f6f6f4;padding:24px;color:#161615;">
<div style="max-width:480px;margin:0 auto;background:#ffffff;border:1px solid #e5e5e0;border-radius:10px;padding:24px;">
  <h2 style="margin:0 0 10px;font-size:17px;">Verify your sign-in</h2>
  <p style="margin:0 0 16px;font-size:13px;color:#6c6c66;">Use the verification code below to finish signing in to your MidBox workspace:</p>
  <div style="font-family:ui-monospace,monospace;font-size:28px;font-weight:700;letter-spacing:6px;background:#f7f7f4;border:1px solid #e5e5e0;border-radius:8px;padding:14px 18px;text-align:center;color:#18181b;">519304</div>
  <p style="margin:14px 0 0;font-size:12px;color:#96968e;">Valid for 10 minutes · Requested from 127.0.0.1</p>
</div></body></html>`,
		},
		{
			From:    "安全中心 <security@midbox.local>",
			To:      []string{"leo@acme.dev"},
			Subject: "【MidBox 安全中心】登录验证码：849201",
			Date:    now.Add(-1 * time.Minute),
			TextBody: "您好，您正在尝试登录 MidBox 控制台。\n" +
				"您的验证码为：849201，5 分钟内有效，请勿泄露给他人。",
			HTMLBody: `<!doctype html><html><body style="font-family:-apple-system,PingFang SC,sans-serif;background:#f6f6f4;padding:24px;color:#161615;">
<div style="max-width:480px;margin:0 auto;background:#ffffff;border:1px solid #e5e5e0;border-radius:10px;padding:24px;">
  <h2 style="margin:0 0 8px;font-size:17px;">MidBox 登录安全验证</h2>
  <p style="margin:0 0 16px;font-size:13px;color:#6c6c66;">您正在通过新设备登录控制台，请输入以下 6 位验证码：</p>
  <div style="font-family:ui-monospace,monospace;font-size:30px;font-weight:700;letter-spacing:8px;background:#f7f7f4;border:1px solid #e5e5e0;border-radius:8px;padding:16px;text-align:center;">849201</div>
  <p style="margin:14px 0 0;font-size:12px;color:#96968e;">验证码 5 分钟内有效。如非本人操作请忽略本邮件。</p>
</div></body></html>`,
		},
	}

	ids := make([]string, 0, len(samples))
	for _, sample := range samples {
		raw := BuildEML(sample)
		sm, err := store.Add(sample.From, sample.To, "demo-seed", "midbox-demo", raw)
		if err != nil {
			return ids, err
		}
		ids = append(ids, sm.ID)
		srv.totalOps.Add(1)
		srv.messagesReceived.Add(1)
	}
	return ids, nil
}

func clampInt(val, minVal, maxVal int) int {
	if val < minVal {
		return minVal
	}
	if val > maxVal {
		return maxVal
	}
	return val
}

func optString(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	if v, ok := m[key]; ok {
		if str, ok := v.(string); ok {
			return str
		}
	}
	return def
}

func optBool(m map[string]any, key string, def bool) bool {
	if m == nil {
		return def
	}
	if v, ok := m[key]; ok {
		if b, ok := v.(bool); ok {
			return b
		}
	}
	return def
}

func optInt(m map[string]any, key string, def int) int {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok {
		return def
	}
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case uint64:
		return int(n)
	case float64:
		return int(n)
	case string:
		if parsed, err := strconv.Atoi(n); err == nil {
			return parsed
		}
	}
	return def
}

func optStringSlice(m map[string]any, key string) []string {
	if m == nil {
		return nil
	}
	v, ok := m[key]
	if !ok || v == nil {
		return nil
	}
	switch x := v.(type) {
	case string:
		var out []string
		for _, part := range strings.Split(x, ",") {
			if p := strings.TrimSpace(part); p != "" {
				out = append(out, p)
			}
		}
		return out
	case []string:
		var out []string
		for _, part := range x {
			if p := strings.TrimSpace(part); p != "" {
				out = append(out, p)
			}
		}
		return out
	case []any:
		var out []string
		for _, elem := range x {
			if s, ok := elem.(string); ok {
				if p := strings.TrimSpace(s); p != "" {
					out = append(out, p)
				}
			}
		}
		return out
	}
	return nil
}
