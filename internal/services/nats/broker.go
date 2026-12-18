package nats

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/leo/midbox/internal/core"
)

const (
	defaultMaxPayloadBytes   = 1024 * 1024 // 1 MiB
	defaultKeepAliveInterval = 30 * time.Second
	maxPingsOut              = 2
	maxControlLineBytes      = 64 * 1024
	clientOutQueueSize       = 4096
)

type brokerConfig struct {
	Host              string
	Port              int
	MaxPayloadBytes   int64
	MaxMessageRing    int
	PersistHistory    bool
	JetStream         bool
	DataDir           string
	KeepAliveInterval time.Duration
	TLSConfig         *tls.Config
	Logger            *core.ServiceLogger
}

// ClientView is the JSON representation of an active NATS client for Inspector.
type ClientView struct {
	ID               uint64             `json:"id"`
	Name             string             `json:"name"`
	Lang             string             `json:"lang"`
	Version          string             `json:"version"`
	RemoteAddr       string             `json:"remote_addr"`
	Headers          bool               `json:"headers"`
	Echo             bool               `json:"echo"`
	NoResponders     bool               `json:"no_responders"`
	Verbose          bool               `json:"verbose"`
	Pedantic         bool               `json:"pedantic"`
	Subs             int                `json:"subs"`
	InMsgs           int64              `json:"in_msgs"`
	OutMsgs          int64              `json:"out_msgs"`
	InBytes          int64              `json:"in_bytes"`
	OutBytes         int64              `json:"out_bytes"`
	ConnectedAt      string             `json:"connected_at"`
	ConnectedSeconds int64              `json:"connected_seconds"`
	Subscriptions    []SubscriptionView `json:"subscriptions"`
}

// RequestResult holds the outcome of an Inspector request-reply invocation.
type RequestResult struct {
	Status       string            `json:"status"` // ok | no_responders | timeout
	Subject      string            `json:"subject"`
	ReplySubject string            `json:"reply_subject"`
	Headers      map[string]string `json:"headers,omitempty"`
	HeaderStatus string            `json:"header_status,omitempty"`
	Payload      string            `json:"payload"`
	PayloadB64   string            `json:"payload_b64"`
	Size         int               `json:"size"`
	IsBinary     bool              `json:"is_binary"`
	LatencyMs    int64             `json:"latency_ms"`
	Error        string            `json:"error,omitempty"`
}

// Broker implements the Core NATS server protocol, subject routing, and history ring.
type Broker struct {
	cfg      brokerConfig
	serverID string
	logger   *core.ServiceLogger

	authMu    sync.RWMutex
	authCheck func(ConnectOpts) bool

	router   *SubjectRouter
	history  *HistoryRing
	subjects *SubjectTracker
	js       *JetStream

	clientsMu    sync.RWMutex
	clients      map[uint64]*clientConn
	nextClientID atomic.Uint64
	inboxSeq     atomic.Uint64

	connectedClients atomic.Int64
	totalOps         atomic.Int64
	errorCount       atomic.Int64
	inMsgs           atomic.Int64
	outMsgs          atomic.Int64
	inBytes          atomic.Int64
	outBytes         atomic.Int64
}

func newBroker(cfg brokerConfig) (*Broker, error) {
	if cfg.MaxPayloadBytes <= 0 {
		cfg.MaxPayloadBytes = defaultMaxPayloadBytes
	}
	if cfg.KeepAliveInterval <= 0 {
		cfg.KeepAliveInterval = defaultKeepAliveInterval
	}

	b := &Broker{
		cfg:      cfg,
		serverID: generateServerID(),
		logger:   cfg.Logger,
		router:   NewSubjectRouter(),
		history:  NewHistoryRing(cfg.MaxMessageRing, cfg.DataDir, cfg.PersistHistory),
		subjects: NewSubjectTracker(),
		clients:  make(map[uint64]*clientConn),
	}

	if err := b.history.Load(b.subjects); err != nil {
		return nil, fmt.Errorf("load nats history: %w", err)
	}
	js, err := newJetStream(b, cfg.JetStream, cfg.DataDir)
	if err != nil {
		return nil, err
	}
	b.js = js
	return b, nil
}

func generateServerID() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Sprintf("NMIDBOX%d", time.Now().UnixNano())
	}
	return "NMIDBOX" + strings.ToUpper(hex.EncodeToString(raw[:]))
}

func (b *Broker) setAuthCheck(fn func(ConnectOpts) bool) {
	b.authMu.Lock()
	b.authCheck = fn
	b.authMu.Unlock()
}

func (b *Broker) authRequired() bool {
	b.authMu.RLock()
	req := b.authCheck != nil
	b.authMu.RUnlock()
	return req
}

func (b *Broker) checkAuth(opts ConnectOpts) bool {
	// MidBox dev mode enforces no authentication: accept any token/user/pass/jwt/nkey.
	b.authMu.RLock()
	fn := b.authCheck
	b.authMu.RUnlock()
	if fn == nil {
		return true
	}
	return fn(opts)
}

func (b *Broker) logAuthFailed(clientName, remoteAddr string) {
	if !b.logger.Active() {
		return
	}
	b.logger.WarnLimited("auth.failed", fmt.Sprintf("NATS authentication failed for %q from %s", clientName, remoteAddr), map[string]any{
		"client_name": clientName,
		"remote_addr": remoteAddr,
	})
}

func (b *Broker) logPayloadExceeded(sizeBytes int64, clientName string) {
	if !b.logger.Active() {
		return
	}
	b.logger.WarnLimited("payload.exceeded", fmt.Sprintf("NATS payload size %d exceeds max_payload %d", sizeBytes, b.cfg.MaxPayloadBytes), map[string]any{
		"size_bytes":  sizeBytes,
		"max_bytes":   b.cfg.MaxPayloadBytes,
		"client_name": clientName,
	})
}

func (b *Broker) startBackground(stopCh <-chan struct{}, wg *sync.WaitGroup) {
	b.js.startBackground(stopCh, wg)
	if !b.history.EnabledPersist() {
		return
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		var timer *time.Timer
		var timerC <-chan time.Time
		defer func() {
			if timer != nil {
				timer.Stop()
			}
		}()

		for {
			select {
			case <-b.history.NotifyCh():
				if timer == nil {
					timer = time.NewTimer(100 * time.Millisecond)
					timerC = timer.C
				}
			case <-timerC:
				timer = nil
				timerC = nil
				_ = b.history.Flush(false)
			case <-stopCh:
				_ = b.history.Flush(true)
				return
			}
		}
	}()
}

// FlushHistory flushes pending history records and JetStream state atomically to disk.
func (b *Broker) FlushHistory(force bool) error {
	err1 := b.history.Flush(force)
	err2 := b.js.Flush(force)
	if err1 != nil {
		return err1
	}
	return err2
}

func (b *Broker) onSubscribe(subject, queueGroup string) {
	if b.js != nil {
		b.js.OnSubscribe(subject, queueGroup)
	}
}

// HasSubscriberInGroup reports whether at least one client subscription matches subject,
// scoped to queueGroup when non-empty.
func (r *SubjectRouter) HasSubscriberInGroup(subject, queueGroup string) bool {
	if queueGroup == "" {
		return r.SubscriberCount(subject) > 0
	}
	_, qGroups := r.collectCandidates(subject, 0)
	qc := qGroups[queueGroup]
	if qc == nil {
		return false
	}
	for _, sub := range qc.members {
		if sub.ClientID != 0 {
			return true
		}
	}
	return false
}

// MatchAndClaimForGroup matches and claims delivery slots for subject,
// restricted strictly to queueGroup when non-empty.
func (r *SubjectRouter) MatchAndClaimForGroup(subject, queueGroup string) (claimed []*Subscription, autoUnsubs []*Subscription) {
	if queueGroup == "" {
		return r.MatchAndClaim(subject, 0)
	}
	_, qGroups := r.collectCandidates(subject, 0)
	qc := qGroups[queueGroup]
	if qc == nil || len(qc.members) == 0 {
		return nil, nil
	}
	n := len(qc.members)
	start := 0
	if n > 1 && qc.rr != nil {
		start = int((qc.rr.Add(1) - 1) % uint64(n))
	}
	for offset := 0; offset < n; offset++ {
		cand := qc.members[(start+offset)%n]
		allow, autoUnsub := cand.TryClaimDelivery()
		if autoUnsub {
			autoUnsubs = append(autoUnsubs, cand)
		}
		if allow {
			claimed = append(claimed, cand)
			break
		}
	}
	return claimed, autoUnsubs
}

// deliverWithWireSubject routes a server-originated message to subscribers matching routeSubject
// (scoped to deliverGroup when non-empty), while encoding wireSubject as the MSG/HMSG subject field.
func (b *Broker) deliverWithWireSubject(routeSubject, deliverGroup, wireSubject, replyTo string, rawHeaders, payload []byte) int {
	claimed, autoUnsubs := b.router.MatchAndClaimForGroup(routeSubject, deliverGroup)
	delivered := len(claimed)
	for _, sub := range claimed {
		if sub.onDeliver != nil {
			sub.onDeliver(wireSubject, replyTo, rawHeaders, payload)
		} else if sub.client != nil {
			var frame []byte
			if len(rawHeaders) > 0 && sub.client.getHeaders() {
				frame = FormatHMSG(wireSubject, sub.SID, replyTo, rawHeaders, payload)
			} else {
				frame = FormatMSG(wireSubject, sub.SID, replyTo, payload)
			}
			if sub.client.send(frame) {
				sub.client.outMsgs.Add(1)
				sub.client.outBytes.Add(int64(len(payload)))
				b.outMsgs.Add(1)
				b.outBytes.Add(int64(len(payload)))
			}
		}
	}
	for _, sub := range autoUnsubs {
		b.removeSubscription(sub)
	}
	return delivered
}

// CloseAll disconnects all active NATS clients.
func (b *Broker) CloseAll() {
	b.clientsMu.RLock()
	list := make([]*clientConn, 0, len(b.clients))
	for _, c := range b.clients {
		list = append(list, c)
	}
	b.clientsMu.RUnlock()

	for _, c := range list {
		c.closeNow()
	}
}

// KickClient forcefully disconnects a client by ID.
func (b *Broker) KickClient(clientID uint64) bool {
	b.clientsMu.RLock()
	c, ok := b.clients[clientID]
	b.clientsMu.RUnlock()
	if !ok {
		return false
	}
	clientName := c.displayName()
	c.closeNow()
	if b.logger.Active() {
		b.logger.Warn("client.kicked", fmt.Sprintf("kicked NATS client %d (%s)", clientID, clientName), map[string]any{
			"client_id":   clientID,
			"client_name": clientName,
		})
	}
	return true
}

// ListClients returns snapshots of all currently connected clients.
func (b *Broker) ListClients() []ClientView {
	b.clientsMu.RLock()
	list := make([]*clientConn, 0, len(b.clients))
	for _, c := range b.clients {
		list = append(list, c)
	}
	b.clientsMu.RUnlock()

	out := make([]ClientView, 0, len(list))
	for _, c := range list {
		out = append(out, c.snapshot())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Publish publishes a message from an internal source (console/demo) into the broker.
func (b *Broker) Publish(clientName, subject, replyTo string, rawHeaders, payload []byte) (uint64, int) {
	return b.publish(nil, clientName, subject, replyTo, rawHeaders, payload)
}

func (b *Broker) publish(pubClient *clientConn, clientName, subject, replyTo string, rawHeaders, payload []byte) (uint64, int) {
	var clientID uint64
	var excludeClientID uint64
	if pubClient != nil {
		clientID = pubClient.id
		clientName = pubClient.displayName()
		if !pubClient.getEcho() {
			excludeClientID = pubClient.id
		}
	}
	if clientName == "" {
		clientName = "console"
	}

	if b.js != nil && b.js.Enabled() {
		handled, continueCore := b.js.HandlePublish(subject, replyTo, rawHeaders, payload)
		if handled && !continueCore {
			b.inMsgs.Add(1)
			b.inBytes.Add(int64(len(payload)))
			b.totalOps.Add(1)
			return 0, 1
		}
		if handled {
			return b.publishCore(pubClient, clientID, excludeClientID, clientName, subject, replyTo, rawHeaders, payload, true)
		}
	}
	return b.publishCore(pubClient, clientID, excludeClientID, clientName, subject, replyTo, rawHeaders, payload, false)
}

func (b *Broker) publishCore(pubClient *clientConn, clientID, excludeClientID uint64, clientName, subject, replyTo string, rawHeaders, payload []byte, jsHandled bool) (uint64, int) {
	msg := b.history.Append(subject, replyTo, rawHeaders, payload, clientID, clientName)
	b.subjects.Record(subject, len(payload), time.Now().UTC())
	b.inMsgs.Add(1)
	b.inBytes.Add(int64(len(payload)))
	b.totalOps.Add(1)

	claimed, autoUnsubs := b.router.MatchAndClaim(subject, excludeClientID)
	delivered := len(claimed)
	for _, sub := range claimed {
		if sub.onDeliver != nil {
			sub.onDeliver(subject, replyTo, rawHeaders, payload)
		} else if sub.client != nil {
			var frame []byte
			if len(rawHeaders) > 0 && sub.client.getHeaders() {
				frame = FormatHMSG(subject, sub.SID, replyTo, rawHeaders, payload)
			} else {
				frame = FormatMSG(subject, sub.SID, replyTo, payload)
			}
			if sub.client.send(frame) {
				sub.client.outMsgs.Add(1)
				sub.client.outBytes.Add(int64(len(payload)))
				b.outMsgs.Add(1)
				b.outBytes.Add(int64(len(payload)))
			}
		}
	}
	for _, sub := range autoUnsubs {
		b.removeSubscription(sub)
	}

	if delivered == 0 && !jsHandled && replyTo != "" && pubClient != nil && pubClient.getHeaders() && pubClient.getNoResponders() {
		replySubs := pubClient.matchingSubs(replyTo)
		sentNoResp := false
		for _, rsub := range replySubs {
			allow, autoUnsub := rsub.TryClaimDelivery()
			if allow {
				if pubClient.send(FormatNoRespondersHMSG(replyTo, rsub.SID)) {
					pubClient.outMsgs.Add(1)
					b.outMsgs.Add(1)
					sentNoResp = true
				}
			}
			if autoUnsub {
				b.removeSubscription(rsub)
			}
		}
		if sentNoResp && b.logger.Active() {
			b.logger.WarnLimited("no_responders", fmt.Sprintf("no responders for NATS subject %q", subject), map[string]any{
				"subject":     subject,
				"client_name": clientName,
			})
		}
	}

	if jsHandled && delivered == 0 {
		delivered = 1
	}
	return msg.Seq, delivered
}

func (b *Broker) removeSubscription(sub *Subscription) {
	b.router.Unsubscribe(sub)
	if sub.client != nil {
		sub.client.removeSubIfMatch(sub.SID, sub)
	}
}

// Request performs a real NATS request-reply against active subscribers using an internal inbox subscription.
func (b *Broker) Request(ctx context.Context, subject string, rawHeaders, payload []byte, timeout time.Duration) (*RequestResult, error) {
	if err := validateClientPubSubject(subject, b.js.Enabled()); err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	if timeout > 30*time.Second {
		timeout = 30 * time.Second
	}

	inbox := fmt.Sprintf("_INBOX.midbox.%d.%d", time.Now().UnixNano(), b.inboxSeq.Add(1))
	type replyMsg struct {
		rawHeaders []byte
		payload    []byte
	}
	replyCh := make(chan replyMsg, 1)

	inboxSub := &Subscription{
		ClientID:   0,
		ClientName: "console-request",
		SID:        inbox,
		Subject:    inbox,
		maxMsgs:    1,
		onDeliver: func(_ string, _ string, hdrs, body []byte) {
			hc := append([]byte(nil), hdrs...)
			bc := append([]byte(nil), body...)
			select {
			case replyCh <- replyMsg{rawHeaders: hc, payload: bc}:
			default:
			}
		},
	}

	if err := b.router.Subscribe(inboxSub); err != nil {
		return nil, err
	}
	defer b.router.Unsubscribe(inboxSub)

	start := time.Now()
	_, matched := b.publish(nil, "console", subject, inbox, rawHeaders, payload)
	if matched == 0 {
		if b.logger.Active() {
			b.logger.WarnLimited("no_responders", fmt.Sprintf("no responders for NATS subject %q", subject), map[string]any{
				"subject":     subject,
				"client_name": "console",
			})
		}
		return &RequestResult{
			Status:       "no_responders",
			Subject:      subject,
			ReplySubject: inbox,
			HeaderStatus: "503",
			LatencyMs:    time.Since(start).Milliseconds(),
			Error:        "no responders available for request",
		}, nil
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case rep := <-replyCh:
		hdrStatus, hdrs, _ := ParseHeaderBlock(rep.rawHeaders)
		return &RequestResult{
			Status:       "ok",
			Subject:      subject,
			ReplySubject: inbox,
			Headers:      hdrs,
			HeaderStatus: hdrStatus,
			Payload:      string(rep.payload),
			PayloadB64:   base64.StdEncoding.EncodeToString(rep.payload),
			Size:         len(rep.payload),
			IsBinary:     !utf8.Valid(rep.payload),
			LatencyMs:    time.Since(start).Milliseconds(),
		}, nil
	case <-timer.C:
		return &RequestResult{
			Status:       "timeout",
			Subject:      subject,
			ReplySubject: inbox,
			LatencyMs:    time.Since(start).Milliseconds(),
			Error:        fmt.Sprintf("request timed out after %dms", timeout.Milliseconds()),
		}, nil
	case <-ctx.Done():
		return &RequestResult{
			Status:       "timeout",
			Subject:      subject,
			ReplySubject: inbox,
			LatencyMs:    time.Since(start).Milliseconds(),
			Error:        ctx.Err().Error(),
		}, nil
	}
}
