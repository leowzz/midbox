package rabbitmq

import (
	"encoding/base64"
	"fmt"
	"sort"
	"time"
	"unicode/utf8"
)

// ActivityEvent represents a recent broker event for the Console Publish/Activity view.
type ActivityEvent struct {
	Seq          uint64         `json:"seq"`
	Timestamp    int64          `json:"timestamp"`
	Event        string         `json:"event"` // publish | deliver | ack | nack | dlx | return
	Exchange     string         `json:"exchange"`
	RoutingKey   string         `json:"routing_key"`
	Queue        string         `json:"queue,omitempty"`
	Payload      string         `json:"payload"`
	Size         int            `json:"size"`
	IsBinary     bool           `json:"is_binary"`
	ContentType  string         `json:"content_type,omitempty"`
	DeliveryMode uint8          `json:"delivery_mode,omitempty"`
	Headers      map[string]any `json:"headers,omitempty"`
	Client       string         `json:"client,omitempty"`
}

// ConnectionView describes a live AMQP TCP connection for the Console Inspector.
type ConnectionView struct {
	ID            uint64 `json:"id"`
	RemoteAddr    string `json:"remote_addr"`
	Username      string `json:"username"`
	VHost         string `json:"vhost"`
	ClientProduct string `json:"client_product,omitempty"`
	Channels      int    `json:"channels"`
	Consumers     int    `json:"consumers"`
	HeartbeatSec  uint16 `json:"heartbeat_sec"`
	ConnectedAt   string `json:"connected_at"`
}

// --- Activity Ring & Stats / Inspector Queries ---

func (b *Broker) recordActivity(ev ActivityEvent) {
	b.activityMu.Lock()
	b.activitySeq++
	ev.Seq = b.activitySeq
	if len(b.activity) >= defaultActivityRing {
		copy(b.activity, b.activity[1:])
		b.activity[len(b.activity)-1] = ev
	} else {
		b.activity = append(b.activity, ev)
	}
	b.activityMu.Unlock()
}

func (b *Broker) RecentActivity(limit int) []ActivityEvent {
	if limit <= 0 || limit > defaultActivityRing {
		limit = 100
	}
	b.activityMu.RLock()
	defer b.activityMu.RUnlock()
	n := len(b.activity)
	if n == 0 {
		return []ActivityEvent{}
	}
	start := 0
	if n > limit {
		start = n - limit
	}
	out := make([]ActivityEvent, n-start)
	copy(out, b.activity[start:])
	return out
}

// BrokerStats summarizes current broker state.
type BrokerStats struct {
	Exchanges       int
	Queues          int
	Bindings        int
	Connections     int64
	Consumers       int
	ReadyMessages   int64
	UnackedMessages int64
	StorageBytes    int64
}

func (b *Broker) Stats() BrokerStats {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := BrokerStats{
		Exchanges:    len(b.exchanges),
		Queues:       len(b.queues),
		Bindings:     len(b.bindings),
		Connections:  b.connectedConns.Load(),
		StorageBytes: b.store.StorageBytes(),
	}
	for _, q := range b.queues {
		st.Consumers += len(q.Consumers)
		st.ReadyMessages += int64(len(q.Ready))
		st.UnackedMessages += int64(q.UnackedCnt)
	}
	return st
}

// ExchangeView is returned by the `exchanges` inspector action.
type ExchangeView struct {
	Name       string     `json:"name"`
	Type       string     `json:"type"`
	Durable    bool       `json:"durable"`
	AutoDelete bool       `json:"auto_delete"`
	Internal   bool       `json:"internal"`
	BuiltIn    bool       `json:"built_in"`
	Bindings   int        `json:"bindings"`
	Arguments  FieldTable `json:"arguments,omitempty"`
}

func (b *Broker) ListExchanges() []ExchangeView {
	b.mu.Lock()
	defer b.mu.Unlock()
	bindCnt := make(map[string]int, len(b.exchanges))
	for _, bind := range b.bindings {
		bindCnt[bind.Exchange]++
	}
	out := make([]ExchangeView, 0, len(b.exchanges))
	for _, ex := range b.exchanges {
		out = append(out, ExchangeView{
			Name:       ex.Name,
			Type:       ex.Type,
			Durable:    ex.Durable,
			AutoDelete: ex.AutoDelete,
			Internal:   ex.Internal,
			BuiltIn:    ex.BuiltIn,
			Bindings:   bindCnt[ex.Name],
			Arguments:  cloneFieldTable(ex.Arguments),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// QueueView is returned by the `queues` inspector action.
type QueueView struct {
	Name                 string     `json:"name"`
	Durable              bool       `json:"durable"`
	Exclusive            bool       `json:"exclusive"`
	AutoDelete           bool       `json:"auto_delete"`
	Ready                int        `json:"ready"`
	Unacked              int        `json:"unacked"`
	Total                int        `json:"total"`
	Consumers            int        `json:"consumers"`
	DeadLetterExchange   string     `json:"dlx,omitempty"`
	DeadLetterRoutingKey string     `json:"dlx_routing_key,omitempty"`
	MessageTTLMs         int64      `json:"message_ttl_ms,omitempty"`
	Arguments            FieldTable `json:"arguments,omitempty"`
}

func (b *Broker) ListQueues() []QueueView {
	b.mu.Lock()
	now := time.Now()
	var notify []*amqpConn
	out := make([]QueueView, 0, len(b.queues))
	for _, q := range b.queues {
		notify = append(notify, b.expireQueueHeadLocked(q, now)...)
		out = append(out, QueueView{
			Name:                 q.Name,
			Durable:              q.Durable,
			Exclusive:            q.Exclusive,
			AutoDelete:           q.AutoDelete,
			Ready:                len(q.Ready),
			Unacked:              q.UnackedCnt,
			Total:                len(q.Ready) + q.UnackedCnt,
			Consumers:            len(q.Consumers),
			DeadLetterExchange:   q.DeadLetterExchange,
			DeadLetterRoutingKey: q.DeadLetterRoutingKey,
			MessageTTLMs:         q.MessageTTLMs,
			Arguments:            cloneFieldTable(q.Arguments),
		})
	}
	b.mu.Unlock()
	flushConns(notify)
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (b *Broker) ListBindings(exchangeFilter, queueFilter string) []Binding {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]Binding, 0, len(b.bindings))
	for _, bind := range b.bindings {
		if exchangeFilter != "" && bind.Exchange != exchangeFilter {
			continue
		}
		if queueFilter != "" && bind.Queue != queueFilter {
			continue
		}
		out = append(out, Binding{
			Exchange:   bind.Exchange,
			Queue:      bind.Queue,
			RoutingKey: bind.RoutingKey,
			Arguments:  cloneFieldTable(bind.Arguments),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Exchange != out[j].Exchange {
			return out[i].Exchange < out[j].Exchange
		}
		if out[i].Queue != out[j].Queue {
			return out[i].Queue < out[j].Queue
		}
		return out[i].RoutingKey < out[j].RoutingKey
	})
	return out
}

// PeekMessage is a non-destructive snapshot of a queued message for the Console UI.
type PeekMessage struct {
	ID          uint64          `json:"id"`
	Exchange    string          `json:"exchange"`
	RoutingKey  string          `json:"routing_key"`
	Payload     string          `json:"payload"`
	PayloadB64  string          `json:"payload_b64"`
	Size        int             `json:"size"`
	IsBinary    bool            `json:"is_binary"`
	Redelivered bool            `json:"redelivered"`
	EnqueuedAt  int64           `json:"enqueued_at"`
	ExpiresAt   int64           `json:"expires_at,omitempty"`
	Properties  BasicProperties `json:"properties"`
}

func (b *Broker) PeekQueue(queueName string, limit int) ([]PeekMessage, int, error) {
	if limit <= 0 {
		limit = 20
	}
	if limit > 200 {
		limit = 200
	}
	b.mu.Lock()
	q, ok := b.queues[queueName]
	if !ok {
		b.mu.Unlock()
		return nil, 0, fmt.Errorf("queue %q not found", queueName)
	}
	notify := b.expireQueueHeadLocked(q, time.Now())
	total := len(q.Ready)
	n := total
	if n > limit {
		n = limit
	}
	out := make([]PeekMessage, 0, n)
	for i := 0; i < n; i++ {
		m := q.Ready[i]
		var exp int64
		if !m.ExpiresAt.IsZero() {
			exp = m.ExpiresAt.UnixMilli()
		}
		out = append(out, PeekMessage{
			ID:          m.ID,
			Exchange:    m.Exchange,
			RoutingKey:  m.RoutingKey,
			Payload:     string(m.Body),
			PayloadB64:  base64.StdEncoding.EncodeToString(m.Body),
			Size:        len(m.Body),
			IsBinary:    !utf8.Valid(m.Body),
			Redelivered: m.Redelivered,
			EnqueuedAt:  m.EnqueuedAt.UnixMilli(),
			ExpiresAt:   exp,
			Properties:  m.Properties.Clone(),
		})
	}
	b.mu.Unlock()
	flushConns(notify)
	return out, total, nil
}

func (b *Broker) ListConnections() []ConnectionView {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]ConnectionView, 0, len(b.conns))
	for _, c := range b.conns {
		consCount := 0
		for _, ch := range c.channels {
			consCount += len(ch.consumers)
		}
		out = append(out, ConnectionView{
			ID:            c.id,
			RemoteAddr:    c.remoteAddr,
			Username:      c.username,
			VHost:         c.vhost,
			ClientProduct: c.clientProduct,
			Channels:      len(c.channels),
			Consumers:     consCount,
			HeartbeatSec:  c.heartbeatSec,
			ConnectedAt:   c.connectedAt.UTC().Format(time.RFC3339),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
