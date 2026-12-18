package rabbitmq

import (
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

const (
	maxDLXDepth         = 8
	defaultActivityRing = 200
	ttlLogRateBurst     = 5
	ttlLogRateRefill    = 2 * time.Second
)

// BrokerConfig configures the embedded AMQP 0-9-1 broker.
type BrokerConfig struct {
	VHost            string
	MaxQueueMessages int
	DataDir          string
	Fsync            string
	Logger           *core.ServiceLogger
}

// Exchange represents an AMQP 0-9-1 exchange.
type Exchange struct {
	Name       string
	Type       string
	Durable    bool
	AutoDelete bool
	Internal   bool
	BuiltIn    bool
	Arguments  FieldTable
	HadBinding bool
}

// Binding links an exchange to a queue with a routing key and optional arguments.
type Binding struct {
	Exchange   string     `json:"exchange"`
	Queue      string     `json:"queue"`
	RoutingKey string     `json:"routing_key"`
	Arguments  FieldTable `json:"arguments,omitempty"`
}

func bindingEqual(a, b Binding) bool {
	if a.Exchange != b.Exchange || a.Queue != b.Queue || a.RoutingKey != b.RoutingKey {
		return false
	}
	return fieldTablesEqual(a.Arguments, b.Arguments)
}

func fieldTablesEqual(a, b FieldTable) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok || !fieldValuesEqual(va, vb) {
			return false
		}
	}
	return true
}

// Message is a queued AMQP message.
type Message struct {
	ID          uint64
	Exchange    string
	RoutingKey  string
	Body        []byte
	Properties  BasicProperties
	Redelivered bool
	EnqueuedAt  time.Time
	ExpiresAt   time.Time
	DeathCount  int
}

func (m *Message) isExpired(now time.Time) bool {
	return !m.ExpiresAt.IsZero() && !now.Before(m.ExpiresAt)
}

// Queue represents an AMQP 0-9-1 message queue.
type Queue struct {
	Name        string
	Durable     bool
	Exclusive   bool
	AutoDelete  bool
	OwnerConnID uint64
	Arguments   FieldTable

	DeadLetterExchange   string
	HasDLX               bool
	DeadLetterRoutingKey string
	MessageTTLMs         int64

	Ready       []*Message
	UnackedCnt  int
	Consumers   []*Consumer
	HadConsumer bool
	RRIdx       int
}

func (q *Queue) parseArguments() {
	q.DeadLetterExchange = ""
	q.HasDLX = false
	q.DeadLetterRoutingKey = ""
	q.MessageTTLMs = 0
	if q.Arguments == nil {
		return
	}
	if v, ok := q.Arguments["x-dead-letter-exchange"]; ok {
		if s, ok := v.(string); ok {
			q.DeadLetterExchange = s
			q.HasDLX = true
		}
	}
	if v, ok := q.Arguments["x-dead-letter-routing-key"]; ok {
		if s, ok := v.(string); ok {
			q.DeadLetterRoutingKey = s
		}
	}
	if v, ok := q.Arguments["x-message-ttl"]; ok {
		if ms, ok := asInt64(v); ok && ms >= 0 {
			q.MessageTTLMs = ms
		}
	}
}

// Consumer represents an active Basic.Consume subscription on a queue.
type Consumer struct {
	Tag          string
	QueueName    string
	Conn         *amqpConn
	Channel      *amqpChannel
	NoAck        bool
	Exclusive    bool
	Active       bool
	UnackedCount int
}

type unackedEntry struct {
	DeliveryTag uint64
	QueueName   string
	ConsumerTag string
	Message     *Message
}

type pendingDelivery struct {
	Conn        *amqpConn
	ChannelID   uint16
	ConsumerTag string
	DeliveryTag uint64
	Redelivered bool
	Exchange    string
	RoutingKey  string
	Properties  BasicProperties
	Body        []byte
}

// Broker is the central AMQP 0-9-1 message broker.
type Broker struct {
	cfg    BrokerConfig
	store  *Store
	logger *core.ServiceLogger

	authMu    sync.RWMutex
	authCheck func(mechanism, username, password string) bool

	mu        sync.Mutex
	exchanges map[string]*Exchange
	queues    map[string]*Queue
	bindings  []Binding
	conns     map[uint64]*amqpConn

	ttlLogInit       bool
	ttlLogTokens     int
	ttlLogLastRefill time.Time
	ttlLogSuppressed int64

	nextMsgID  uint64
	nextConnID uint64
	nextGenID  uint64

	activityMu  sync.RWMutex
	activity    []ActivityEvent
	activitySeq uint64

	connectedConns atomic.Int64
	totalOps       atomic.Int64
	errorCount     atomic.Int64
	publishedTotal atomic.Int64
	deliveredTotal atomic.Int64
	ackedTotal     atomic.Int64
	nackedTotal    atomic.Int64
	dlxTotal       atomic.Int64
}

func newBroker(cfg BrokerConfig) (*Broker, error) {
	if cfg.VHost == "" {
		cfg.VHost = "/"
	}
	if cfg.MaxQueueMessages < 100 {
		cfg.MaxQueueMessages = 100000
	}
	store, err := newStore(cfg.DataDir, cfg.Fsync)
	if err != nil {
		return nil, err
	}

	b := &Broker{
		cfg:       cfg,
		store:     store,
		logger:    cfg.Logger,
		exchanges: make(map[string]*Exchange),
		queues:    make(map[string]*Queue),
		conns:     make(map[uint64]*amqpConn),
		activity:  make([]ActivityEvent, 0, defaultActivityRing),
	}
	b.initBuiltInExchanges()

	if err := b.loadPersisted(); err != nil {
		_ = store.Close()
		return nil, err
	}
	return b, nil
}

func (b *Broker) setAuthCheck(fn func(mechanism, username, password string) bool) {
	b.authMu.Lock()
	b.authCheck = fn
	b.authMu.Unlock()
}

func (b *Broker) checkAuth(mechanism, username, password string) bool {
	b.authMu.RLock()
	fn := b.authCheck
	b.authMu.RUnlock()
	if fn == nil {
		return true
	}
	return fn(mechanism, username, password)
}

func (b *Broker) initBuiltInExchanges() {
	builtins := []struct {
		name string
		typ  string
	}{
		{"", ExchangeDirect},
		{"amq.direct", ExchangeDirect},
		{"amq.fanout", ExchangeFanout},
		{"amq.topic", ExchangeTopic},
		{"amq.headers", ExchangeHeaders},
	}
	for _, bi := range builtins {
		b.exchanges[bi.name] = &Exchange{
			Name:    bi.name,
			Type:    bi.typ,
			Durable: true,
			BuiltIn: true,
		}
	}
}

func (b *Broker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.store.Enabled() {
		_ = b.compactLocked()
		_ = b.saveTopologyLocked()
		return b.store.Close()
	}
	return nil
}

func (b *Broker) registerConn(c *amqpConn) uint64 {
	b.mu.Lock()
	b.nextConnID++
	id := b.nextConnID
	c.id = id
	b.conns[id] = c
	b.mu.Unlock()
	b.connectedConns.Add(1)
	return id
}

func (b *Broker) unregisterConn(c *amqpConn) {
	b.mu.Lock()
	delete(b.conns, c.id)

	var affectedQueues []*Queue
	affectedSet := make(map[string]struct{})
	addAffected := func(q *Queue) {
		if _, ok := affectedSet[q.Name]; !ok {
			affectedSet[q.Name] = struct{}{}
			affectedQueues = append(affectedQueues, q)
		}
	}

	// 1. Clean up all channels: cancel consumers and requeue unacked messages.
	for _, ch := range c.channels {
		b.cleanupChannelLocked(ch, addAffected)
	}

	// 2. Delete exclusive queues owned by this connection.
	var topoChanged bool
	for name, q := range b.queues {
		if q.Exclusive && q.OwnerConnID == c.id {
			b.deleteQueueInternalLocked(name)
			topoChanged = true
		}
	}

	// 3. Dispatch requeued messages to remaining active consumers on affected queues.
	var notify []*amqpConn
	for _, q := range affectedQueues {
		if cur, ok := b.queues[q.Name]; ok {
			notify = append(notify, b.collectDeliveriesLocked(cur)...)
		}
	}
	if topoChanged {
		_ = b.saveTopologyLocked()
	}
	b.mu.Unlock()

	b.connectedConns.Add(-1)
	flushConns(notify)
}

func (b *Broker) CloseAllConns() {
	b.mu.Lock()
	conns := make([]*amqpConn, 0, len(b.conns))
	for _, c := range b.conns {
		conns = append(conns, c)
	}
	b.mu.Unlock()
	for _, c := range conns {
		c.closeNow()
	}
}

func (b *Broker) cleanupChannelLocked(ch *amqpChannel, addAffected func(*Queue)) {
	// Remove consumers registered by this channel.
	var autoDeleteQueues []string
	for tag, cons := range ch.consumers {
		if q, ok := b.queues[cons.QueueName]; ok {
			removeConsumerFromQueue(q, cons)
			if q.AutoDelete && q.HadConsumer && len(q.Consumers) == 0 {
				autoDeleteQueues = append(autoDeleteQueues, q.Name)
			}
		}
		delete(ch.consumers, tag)
	}

	// Requeue unacked messages in ascending deliveryTag order so queue order is preserved.
	if len(ch.unacked) > 0 {
		tags := make([]uint64, 0, len(ch.unacked))
		for tag := range ch.unacked {
			tags = append(tags, tag)
		}
		sort.Slice(tags, func(i, j int) bool { return tags[i] < tags[j] })

		// Group per queue in delivery order, then prepend to each queue's Ready slice.
		byQueue := make(map[string][]*Message)
		for _, tag := range tags {
			entry := ch.unacked[tag]
			delete(ch.unacked, tag)
			if q, ok := b.queues[entry.QueueName]; ok {
				if q.UnackedCnt > 0 {
					q.UnackedCnt--
				}
				entry.Message.Redelivered = true
				byQueue[q.Name] = append(byQueue[q.Name], entry.Message)
			}
		}
		for qName, msgs := range byQueue {
			if q, ok := b.queues[qName]; ok {
				q.Ready = append(msgs, q.Ready...)
				addAffected(q)
			}
		}
	}

	// Delete auto-delete queues that lost their last consumer.
	topoChanged := false
	for _, qName := range autoDeleteQueues {
		if q, ok := b.queues[qName]; ok && q.AutoDelete && len(q.Consumers) == 0 {
			b.deleteQueueInternalLocked(qName)
			topoChanged = true
		}
	}
	if topoChanged {
		_ = b.saveTopologyLocked()
	}
}

func removeConsumerFromQueue(q *Queue, target *Consumer) {
	for i, c := range q.Consumers {
		if c == target {
			q.Consumers = append(q.Consumers[:i], q.Consumers[i+1:]...)
			if q.RRIdx >= len(q.Consumers) {
				q.RRIdx = 0
			}
			return
		}
	}
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint64:
		return int64(n), true
	case float32:
		return int64(n), true
	case float64:
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	case string:
		i, err := strconv.ParseInt(strings.TrimSpace(n), 10, 64)
		return i, err == nil
	default:
		return 0, false
	}
}
