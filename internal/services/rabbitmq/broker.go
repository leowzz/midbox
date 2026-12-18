package rabbitmq

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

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

func (m *Message) toPersisted() PersistedMessage {
	var exp int64
	if !m.ExpiresAt.IsZero() {
		exp = m.ExpiresAt.UnixMilli()
	}
	return PersistedMessage{
		ID:          m.ID,
		Exchange:    m.Exchange,
		RoutingKey:  m.RoutingKey,
		Body:        append([]byte(nil), m.Body...),
		Properties:  m.Properties.Clone(),
		Redelivered: m.Redelivered,
		EnqueuedAt:  m.EnqueuedAt.UnixMilli(),
		ExpiresAt:   exp,
		DeathCount:  m.DeathCount,
	}
}

func messageFromPersisted(pm PersistedMessage) *Message {
	var exp time.Time
	if pm.ExpiresAt > 0 {
		exp = time.UnixMilli(pm.ExpiresAt)
	}
	return &Message{
		ID:          pm.ID,
		Exchange:    pm.Exchange,
		RoutingKey:  pm.RoutingKey,
		Body:        append([]byte(nil), pm.Body...),
		Properties:  pm.Properties.Clone(),
		Redelivered: pm.Redelivered,
		EnqueuedAt:  time.UnixMilli(pm.EnqueuedAt),
		ExpiresAt:   exp,
		DeathCount:  pm.DeathCount,
	}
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

func (b *Broker) loadPersisted() error {
	topo, err := b.store.LoadTopology()
	if err != nil {
		return fmt.Errorf("load rabbitmq topology: %w", err)
	}
	for _, ex := range topo.Exchanges {
		if existing, ok := b.exchanges[ex.Name]; ok && existing.BuiltIn {
			continue
		}
		b.exchanges[ex.Name] = &Exchange{
			Name:       ex.Name,
			Type:       ex.Type,
			Durable:    ex.Durable,
			AutoDelete: ex.AutoDelete,
			Internal:   ex.Internal,
			Arguments:  cloneFieldTable(ex.Arguments),
		}
	}
	for _, q := range topo.Queues {
		qu := &Queue{
			Name:       q.Name,
			Durable:    q.Durable,
			AutoDelete: q.AutoDelete,
			Arguments:  cloneFieldTable(q.Arguments),
		}
		qu.parseArguments()
		b.queues[q.Name] = qu
	}
	for _, bind := range topo.Bindings {
		if _, ok := b.exchanges[bind.Exchange]; !ok {
			continue
		}
		if _, ok := b.queues[bind.Queue]; !ok {
			continue
		}
		b.bindings = append(b.bindings, Binding{
			Exchange:   bind.Exchange,
			Queue:      bind.Queue,
			RoutingKey: bind.RoutingKey,
			Arguments:  cloneFieldTable(bind.Arguments),
		})
	}

	msgsByQueue, maxID, err := b.store.LoadMessages()
	if err != nil {
		return fmt.Errorf("load rabbitmq messages: %w", err)
	}
	b.nextMsgID = maxID
	now := time.Now()
	for qName, list := range msgsByQueue {
		q, ok := b.queues[qName]
		if !ok {
			continue
		}
		for _, pm := range list {
			m := messageFromPersisted(pm)
			if m.isExpired(now) {
				continue
			}
			q.Ready = append(q.Ready, m)
		}
	}
	return nil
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

func (b *Broker) SyncWAL() {
	if b.store != nil {
		_ = b.store.SyncWAL()
	}
}

func (b *Broker) SweepExpired() {
	b.mu.Lock()
	var notify []*amqpConn
	now := time.Now()
	for _, q := range b.queues {
		notify = append(notify, b.expireQueueHeadLocked(q, now)...)
	}
	b.mu.Unlock()
	flushConns(notify)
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

func (b *Broker) saveTopologyLocked() error {
	if !b.store.Enabled() {
		return nil
	}
	var snap TopologySnapshot
	for _, ex := range b.exchanges {
		if ex.BuiltIn || !ex.Durable {
			continue
		}
		snap.Exchanges = append(snap.Exchanges, PersistedExchange{
			Name:       ex.Name,
			Type:       ex.Type,
			Durable:    ex.Durable,
			AutoDelete: ex.AutoDelete,
			Internal:   ex.Internal,
			Arguments:  cloneFieldTable(ex.Arguments),
		})
	}
	for _, q := range b.queues {
		if !q.Durable || q.Exclusive {
			continue
		}
		snap.Queues = append(snap.Queues, PersistedQueue{
			Name:       q.Name,
			Durable:    q.Durable,
			AutoDelete: q.AutoDelete,
			Arguments:  cloneFieldTable(q.Arguments),
		})
	}
	for _, bind := range b.bindings {
		ex, okEx := b.exchanges[bind.Exchange]
		q, okQ := b.queues[bind.Queue]
		if !okEx || !okQ || !ex.Durable || !q.Durable || q.Exclusive {
			continue
		}
		snap.Bindings = append(snap.Bindings, PersistedBinding{
			Exchange:   bind.Exchange,
			Queue:      bind.Queue,
			RoutingKey: bind.RoutingKey,
			Arguments:  cloneFieldTable(bind.Arguments),
		})
	}
	return b.store.SaveTopology(snap)
}

func (b *Broker) compactLocked() error {
	if !b.store.Enabled() {
		return nil
	}
	now := time.Now()
	qs := make(map[string][]PersistedMessage)
	for _, q := range b.queues {
		if !q.Durable || q.Exclusive {
			continue
		}
		var list []PersistedMessage
		// Include unacked messages too so in-flight durable messages aren't lost on crash/restart.
		for _, c := range b.conns {
			for _, ch := range c.channels {
				for _, entry := range ch.unacked {
					if entry.QueueName == q.Name && !entry.Message.isExpired(now) {
						pm := entry.Message.toPersisted()
						pm.Redelivered = true
						list = append(list, pm)
					}
				}
			}
		}
		for _, m := range q.Ready {
			if m.isExpired(now) {
				continue
			}
			list = append(list, m.toPersisted())
		}
		if len(list) > 0 {
			sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
			qs[q.Name] = list
		}
	}
	totalMsgs := 0
	for _, list := range qs {
		totalMsgs += len(list)
	}
	err := b.store.Compact(b.nextMsgID, qs)
	if err == nil && b.logger.Active() {
		snapBytes := b.store.snapSize.Load()
		b.logger.Info("wal.compacted", fmt.Sprintf("compacted RabbitMQ WAL (%d messages, %d bytes)", totalMsgs, snapBytes), map[string]any{
			"messages": totalMsgs,
			"bytes":    snapBytes,
		})
	}
	return err
}

// --- Exchange Operations ---

func (b *Broker) DeclareExchange(name, exType string, passive, durable, autoDelete, internal bool, args FieldTable) error {
	b.mu.Lock()

	if existing, ok := b.exchanges[name]; ok {
		b.mu.Unlock()
		if passive {
			return nil
		}
		if existing.BuiltIn {
			if name == "" {
				return newChannelError(ReplyAccessRefused, "cannot redeclare default exchange", ClassExchange, MethodExchangeDeclare)
			}
			if existing.Type != exType || !durable {
				return newChannelError(ReplyPreconditionFailed, fmt.Sprintf("inequivalent arg for exchange %q", name), ClassExchange, MethodExchangeDeclare)
			}
			return nil
		}
		if existing.Type != exType || existing.Durable != durable || existing.AutoDelete != autoDelete || existing.Internal != internal {
			return newChannelError(ReplyPreconditionFailed, fmt.Sprintf("inequivalent arg for exchange %q", name), ClassExchange, MethodExchangeDeclare)
		}
		return nil
	}

	if passive {
		b.mu.Unlock()
		return newChannelError(ReplyNotFound, fmt.Sprintf("no exchange %q in vhost %q", name, b.cfg.VHost), ClassExchange, MethodExchangeDeclare)
	}
	if strings.HasPrefix(name, "amq.") {
		b.mu.Unlock()
		return newChannelError(ReplyAccessRefused, fmt.Sprintf("exchange name %q uses reserved prefix 'amq.'", name), ClassExchange, MethodExchangeDeclare)
	}
	if !isValidExchangeType(exType) {
		b.mu.Unlock()
		return newChannelError(ReplyCommandInvalid, fmt.Sprintf("unknown exchange type %q", exType), ClassExchange, MethodExchangeDeclare)
	}

	b.exchanges[name] = &Exchange{
		Name:       name,
		Type:       exType,
		Durable:    durable,
		AutoDelete: autoDelete,
		Internal:   internal,
		Arguments:  cloneFieldTable(args),
	}
	if durable {
		_ = b.saveTopologyLocked()
	}
	b.mu.Unlock()

	if b.logger.Active() {
		b.logger.Info("exchange.declared", fmt.Sprintf("declared exchange %q (%s)", name, exType), map[string]any{
			"exchange": name,
			"type":     exType,
			"durable":  durable,
		})
	}
	return nil
}

func (b *Broker) DeleteExchange(name string, ifUnused bool) error {
	b.mu.Lock()

	ex, ok := b.exchanges[name]
	if !ok {
		b.mu.Unlock()
		return nil // idempotent in AMQP 0-9-1 / RabbitMQ 3.x+
	}
	if ex.BuiltIn {
		b.mu.Unlock()
		return newChannelError(ReplyAccessRefused, fmt.Sprintf("cannot delete built-in exchange %q", name), ClassExchange, MethodExchangeDelete)
	}
	if ifUnused {
		for _, bind := range b.bindings {
			if bind.Exchange == name {
				b.mu.Unlock()
				return newChannelError(ReplyPreconditionFailed, fmt.Sprintf("exchange %q in use", name), ClassExchange, MethodExchangeDelete)
			}
		}
	}
	exName, exType, exDurable := ex.Name, ex.Type, ex.Durable
	delete(b.exchanges, name)
	kept := b.bindings[:0]
	for _, bind := range b.bindings {
		if bind.Exchange != name {
			kept = append(kept, bind)
		}
	}
	b.bindings = kept
	if exDurable {
		_ = b.saveTopologyLocked()
	}
	b.mu.Unlock()

	if b.logger.Active() {
		b.logger.Info("exchange.deleted", fmt.Sprintf("deleted exchange %q (%s)", exName, exType), map[string]any{
			"exchange": exName,
			"type":     exType,
			"durable":  exDurable,
		})
	}
	return nil
}

// --- Queue Operations ---

func (b *Broker) generateQueueNameLocked() string {
	var raw [12]byte
	if _, err := rand.Read(raw[:]); err == nil {
		return "amq.gen-" + base64.RawURLEncoding.EncodeToString(raw[:])
	}
	b.nextGenID++
	return fmt.Sprintf("amq.gen-%d", b.nextGenID)
}

func (b *Broker) DeclareQueue(connID uint64, name string, passive, durable, exclusive, autoDelete bool, args FieldTable) (string, uint32, uint32, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if name == "" && !passive {
		name = b.generateQueueNameLocked()
	}

	if existing, ok := b.queues[name]; ok {
		if existing.Exclusive && existing.OwnerConnID != connID {
			return "", 0, 0, newChannelError(ReplyResourceLocked, fmt.Sprintf("cannot obtain exclusive access to locked queue %q", name), ClassQueue, MethodQueueDeclare)
		}
		if passive {
			return existing.Name, uint32(len(existing.Ready)), uint32(len(existing.Consumers)), nil
		}
		if existing.Durable != durable || existing.Exclusive != exclusive || existing.AutoDelete != autoDelete {
			return "", 0, 0, newChannelError(ReplyPreconditionFailed, fmt.Sprintf("inequivalent arg for queue %q", name), ClassQueue, MethodQueueDeclare)
		}
		if !queueArgsCompatible(existing.Arguments, args) {
			return "", 0, 0, newChannelError(ReplyPreconditionFailed, fmt.Sprintf("inequivalent arguments for queue %q", name), ClassQueue, MethodQueueDeclare)
		}
		return existing.Name, uint32(len(existing.Ready)), uint32(len(existing.Consumers)), nil
	}

	if passive {
		return "", 0, 0, newChannelError(ReplyNotFound, fmt.Sprintf("no queue %q in vhost %q", name, b.cfg.VHost), ClassQueue, MethodQueueDeclare)
	}
	if strings.HasPrefix(name, "amq.") && !strings.HasPrefix(name, "amq.gen-") {
		return "", 0, 0, newChannelError(ReplyAccessRefused, fmt.Sprintf("queue name %q uses reserved prefix 'amq.'", name), ClassQueue, MethodQueueDeclare)
	}

	q := &Queue{
		Name:        name,
		Durable:     durable,
		Exclusive:   exclusive,
		AutoDelete:  autoDelete,
		OwnerConnID: connID,
		Arguments:   cloneFieldTable(args),
	}
	q.parseArguments()
	b.queues[name] = q
	if durable && !exclusive {
		_ = b.saveTopologyLocked()
	}
	if b.logger.Active() {
		b.logger.Info("queue.declared", fmt.Sprintf("declared queue %q", q.Name), map[string]any{
			"queue":   q.Name,
			"durable": q.Durable,
		})
	}
	return q.Name, 0, 0, nil
}

func queueArgsCompatible(a, b FieldTable) bool {
	checkKeys := []string{"x-dead-letter-exchange", "x-dead-letter-routing-key", "x-message-ttl"}
	for _, k := range checkKeys {
		va, okA := a[k]
		vb, okB := b[k]
		if okA != okB {
			return false
		}
		if okA && !fieldValuesEqual(va, vb) {
			return false
		}
	}
	return true
}

func (b *Broker) BindQueue(connID uint64, queueName, exchangeName, routingKey string, args FieldTable) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if exchangeName == "" {
		return newChannelError(ReplyAccessRefused, "cannot bind queue to default exchange", ClassQueue, MethodQueueBind)
	}
	ex, ok := b.exchanges[exchangeName]
	if !ok {
		return newChannelError(ReplyNotFound, fmt.Sprintf("no exchange %q in vhost %q", exchangeName, b.cfg.VHost), ClassQueue, MethodQueueBind)
	}
	q, ok := b.queues[queueName]
	if !ok {
		return newChannelError(ReplyNotFound, fmt.Sprintf("no queue %q in vhost %q", queueName, b.cfg.VHost), ClassQueue, MethodQueueBind)
	}
	if q.Exclusive && connID != 0 && q.OwnerConnID != connID {
		return newChannelError(ReplyResourceLocked, fmt.Sprintf("queue %q is exclusive to another connection", queueName), ClassQueue, MethodQueueBind)
	}

	bind := Binding{
		Exchange:   exchangeName,
		Queue:      queueName,
		RoutingKey: routingKey,
		Arguments:  cloneFieldTable(args),
	}
	for _, existing := range b.bindings {
		if bindingEqual(existing, bind) {
			return nil
		}
	}
	b.bindings = append(b.bindings, bind)
	ex.HadBinding = true
	if ex.Durable && q.Durable && !q.Exclusive {
		_ = b.saveTopologyLocked()
	}
	return nil
}

func (b *Broker) UnbindQueue(connID uint64, queueName, exchangeName, routingKey string, args FieldTable) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if exchangeName == "" {
		return newChannelError(ReplyAccessRefused, "cannot unbind queue from default exchange", ClassQueue, MethodQueueUnbind)
	}
	ex, ok := b.exchanges[exchangeName]
	if !ok {
		return newChannelError(ReplyNotFound, fmt.Sprintf("no exchange %q in vhost %q", exchangeName, b.cfg.VHost), ClassQueue, MethodQueueUnbind)
	}
	q, ok := b.queues[queueName]
	if !ok {
		return newChannelError(ReplyNotFound, fmt.Sprintf("no queue %q in vhost %q", queueName, b.cfg.VHost), ClassQueue, MethodQueueUnbind)
	}
	if q.Exclusive && connID != 0 && q.OwnerConnID != connID {
		return newChannelError(ReplyResourceLocked, fmt.Sprintf("queue %q is exclusive to another connection", queueName), ClassQueue, MethodQueueUnbind)
	}

	target := Binding{
		Exchange:   exchangeName,
		Queue:      queueName,
		RoutingKey: routingKey,
		Arguments:  cloneFieldTable(args),
	}
	removed := false
	kept := b.bindings[:0]
	for _, existing := range b.bindings {
		if !removed && bindingEqual(existing, target) {
			removed = true
			continue
		}
		kept = append(kept, existing)
	}
	b.bindings = kept

	// Auto-delete exchange if it had bindings and now has none.
	var autoDeletedEx *Exchange
	if removed && ex.AutoDelete && ex.HadBinding && !ex.BuiltIn {
		hasAny := false
		for _, bind := range b.bindings {
			if bind.Exchange == exchangeName {
				hasAny = true
				break
			}
		}
		if !hasAny {
			autoDeletedEx = ex
			delete(b.exchanges, exchangeName)
		}
	}

	if removed && ex.Durable && q.Durable {
		_ = b.saveTopologyLocked()
	}
	if autoDeletedEx != nil && b.logger.Active() {
		b.logger.Info("exchange.deleted", fmt.Sprintf("deleted exchange %q (%s)", autoDeletedEx.Name, autoDeletedEx.Type), map[string]any{
			"exchange": autoDeletedEx.Name,
			"type":     autoDeletedEx.Type,
			"durable":  autoDeletedEx.Durable,
		})
	}
	return nil
}

func (b *Broker) PurgeQueue(connID uint64, queueName string) (uint32, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q, ok := b.queues[queueName]
	if !ok {
		return 0, newChannelError(ReplyNotFound, fmt.Sprintf("no queue %q in vhost %q", queueName, b.cfg.VHost), ClassQueue, MethodQueuePurge)
	}
	if q.Exclusive && connID != 0 && q.OwnerConnID != connID {
		return 0, newChannelError(ReplyResourceLocked, fmt.Sprintf("queue %q is exclusive to another connection", queueName), ClassQueue, MethodQueuePurge)
	}
	n := uint32(len(q.Ready))
	q.Ready = nil
	if q.Durable && !q.Exclusive && n > 0 {
		if needCompact, _ := b.store.AppendPurge(q.Name); needCompact {
			_ = b.compactLocked()
		}
	}
	if n > 0 && b.logger.Active() {
		b.logger.Info("queue.purged", fmt.Sprintf("purged %d messages from queue %q", n, q.Name), map[string]any{
			"queue":   q.Name,
			"durable": q.Durable,
			"purged":  int(n),
		})
	}
	return n, nil
}

func (b *Broker) DeleteQueue(connID uint64, queueName string, ifUnused, ifEmpty bool) (uint32, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q, ok := b.queues[queueName]
	if !ok {
		return 0, nil // idempotent
	}
	if q.Exclusive && connID != 0 && q.OwnerConnID != connID {
		return 0, newChannelError(ReplyResourceLocked, fmt.Sprintf("queue %q is exclusive to another connection", queueName), ClassQueue, MethodQueueDelete)
	}
	if ifUnused && len(q.Consumers) > 0 {
		return 0, newChannelError(ReplyPreconditionFailed, fmt.Sprintf("queue %q in use", queueName), ClassQueue, MethodQueueDelete)
	}
	if ifEmpty && len(q.Ready) > 0 {
		return 0, newChannelError(ReplyPreconditionFailed, fmt.Sprintf("queue %q not empty", queueName), ClassQueue, MethodQueueDelete)
	}
	purged := uint32(len(q.Ready))
	durable := q.Durable && !q.Exclusive
	b.deleteQueueInternalLocked(queueName)
	if durable {
		_ = b.saveTopologyLocked()
	}
	return purged, nil
}

func (b *Broker) deleteQueueInternalLocked(queueName string) {
	q, ok := b.queues[queueName]
	if !ok {
		return
	}
	purged := len(q.Ready)
	for _, cons := range q.Consumers {
		delete(cons.Channel.consumers, cons.Tag)
	}
	delete(b.queues, queueName)

	kept := b.bindings[:0]
	for _, bind := range b.bindings {
		if bind.Queue != queueName {
			kept = append(kept, bind)
		}
	}
	b.bindings = kept

	if q.Durable && !q.Exclusive {
		if needCompact, _ := b.store.AppendDeleteQueue(queueName); needCompact {
			_ = b.compactLocked()
		}
	}
	if b.logger.Active() {
		b.logger.Info("queue.deleted", fmt.Sprintf("deleted queue %q (purged %d)", q.Name, purged), map[string]any{
			"queue":   q.Name,
			"durable": q.Durable,
			"purged":  purged,
		})
	}
}

// --- Publish / Route / Dead-Letter ---

// Publish routes a message through the specified exchange and dispatches to eligible consumers.
// Returns routedCount (number of queues that received the message) and any protocol error.
func (b *Broker) Publish(exchangeName, routingKey string, body []byte, props BasicProperties, clientLabel string) (int, error) {
	routed, notify, err := b.PublishCollect(exchangeName, routingKey, body, props, clientLabel)
	if err != nil {
		return 0, err
	}
	flushConns(notify)
	return routed, nil
}

// PublishCollect routes a message and returns affected connections without flushing yet,
// allowing the caller to emit Basic.Return / publisher confirm Basic.Ack before flushing Basic.Deliver.
func (b *Broker) PublishCollect(exchangeName, routingKey string, body []byte, props BasicProperties, clientLabel string) (int, []*amqpConn, error) {
	b.mu.Lock()
	routed, notify, err := b.publishLocked(exchangeName, routingKey, body, props, 0, clientLabel)
	b.mu.Unlock()
	return routed, notify, err
}

func (b *Broker) publishLocked(exchangeName, routingKey string, body []byte, props BasicProperties, deathDepth int, clientLabel string) (int, []*amqpConn, error) {
	ex, ok := b.exchanges[exchangeName]
	if !ok {
		return 0, nil, newChannelError(ReplyNotFound, fmt.Sprintf("no exchange %q in vhost %q", exchangeName, b.cfg.VHost), ClassBasic, MethodBasicPublish)
	}

	var matchedQueues []*Queue
	if exchangeName == "" {
		// Default direct exchange implicitly routes routingKey -> queue with same name.
		if q, ok := b.queues[routingKey]; ok {
			matchedQueues = append(matchedQueues, q)
		}
	} else {
		seen := make(map[string]struct{})
		for _, bind := range b.bindings {
			if bind.Exchange != exchangeName {
				continue
			}
			if _, dup := seen[bind.Queue]; dup {
				continue
			}
			if MatchBinding(ex.Type, bind.RoutingKey, bind.Arguments, routingKey, props.Headers) {
				if q, ok := b.queues[bind.Queue]; ok {
					seen[bind.Queue] = struct{}{}
					matchedQueues = append(matchedQueues, q)
				}
			}
		}
	}

	now := time.Now()
	b.publishedTotal.Add(1)

	evName := "publish"
	if deathDepth > 0 {
		evName = "dlx"
	}
	var firstQueue string
	if len(matchedQueues) == 1 {
		firstQueue = matchedQueues[0].Name
	} else if len(matchedQueues) > 1 {
		firstQueue = fmt.Sprintf("%s (+%d)", matchedQueues[0].Name, len(matchedQueues)-1)
	}
	b.recordActivity(ActivityEvent{
		Timestamp:    now.UnixMilli(),
		Event:        evName,
		Exchange:     exchangeName,
		RoutingKey:   routingKey,
		Queue:        firstQueue,
		Payload:      string(body),
		Size:         len(body),
		IsBinary:     !utf8.Valid(body),
		ContentType:  props.ContentType,
		DeliveryMode: props.DeliveryMode,
		Headers:      map[string]any(props.Headers),
		Client:       clientLabel,
	})

	if len(matchedQueues) == 0 {
		return 0, nil, nil
	}

	var notify []*amqpConn
	for _, q := range matchedQueues {
		b.nextMsgID++
		msg := &Message{
			ID:         b.nextMsgID,
			Exchange:   exchangeName,
			RoutingKey: routingKey,
			Body:       append([]byte(nil), body...),
			Properties: props.Clone(),
			EnqueuedAt: now,
			ExpiresAt:  computeExpiresAt(now, q.MessageTTLMs, props.Expiration),
			DeathCount: deathDepth,
		}

		// Enforce max_queue_messages by dropping oldest head message if full.
		if len(q.Ready) >= b.cfg.MaxQueueMessages {
			dropped := q.Ready[0]
			q.Ready = q.Ready[1:]
			if q.Durable && !q.Exclusive {
				_, _ = b.store.AppendAck(q.Name, dropped.ID)
			}
		}

		q.Ready = append(q.Ready, msg)
		if q.Durable && !q.Exclusive {
			if needCompact, _ := b.store.AppendEnqueue(q.Name, msg.toPersisted()); needCompact {
				_ = b.compactLocked()
			}
		}
		notify = append(notify, b.collectDeliveriesLocked(q)...)
	}
	return len(matchedQueues), notify, nil
}

func computeExpiresAt(now time.Time, queueTTLMs int64, msgExpStr string) time.Time {
	var minTTL int64 = -1
	if queueTTLMs > 0 {
		minTTL = queueTTLMs
	} else if queueTTLMs == 0 {
		// 0 means unset unless explicitly configured as 0; treat > 0 as active TTL.
	}
	if msgExpStr != "" {
		if ms, err := strconv.ParseInt(strings.TrimSpace(msgExpStr), 10, 64); err == nil && ms >= 0 {
			if minTTL < 0 || ms < minTTL {
				minTTL = ms
			}
		}
	}
	if minTTL < 0 {
		return time.Time{}
	}
	return now.Add(time.Duration(minTTL) * time.Millisecond)
}

func (b *Broker) deadLetterLocked(q *Queue, msg *Message, reason string) []*amqpConn {
	if !q.HasDLX || msg.DeathCount >= maxDLXDepth {
		return nil
	}
	if _, ok := b.exchanges[q.DeadLetterExchange]; !ok {
		return nil
	}
	rk := msg.RoutingKey
	if q.DeadLetterRoutingKey != "" {
		rk = q.DeadLetterRoutingKey
	}
	props := msg.Properties.Clone()
	props.Expiration = "" // prevent immediate re-expiration in DLQ
	if props.Headers == nil {
		props.Headers = make(FieldTable)
	}
	if _, exists := props.Headers["x-first-death-reason"]; !exists {
		props.Headers["x-first-death-exchange"] = msg.Exchange
		props.Headers["x-first-death-queue"] = q.Name
		props.Headers["x-first-death-reason"] = reason
	}
	deathEntry := FieldTable{
		"queue":        q.Name,
		"reason":       reason,
		"exchange":     msg.Exchange,
		"routing-keys": []any{msg.RoutingKey},
		"count":        int64(msg.DeathCount + 1),
		"time":         time.Now().UTC(),
	}
	if existing, ok := props.Headers["x-death"].([]any); ok {
		props.Headers["x-death"] = append([]any{deathEntry}, existing...)
	} else {
		props.Headers["x-death"] = []any{deathEntry}
	}

	b.dlxTotal.Add(1)
	if b.logger.Active() {
		b.logger.WarnLimited("dlx.routed", fmt.Sprintf("routed dead-letter from queue %q to %q (%s)", q.Name, q.DeadLetterExchange, reason), map[string]any{
			"queue":       q.Name,
			"dlx":         q.DeadLetterExchange,
			"routing_key": rk,
			"reason":      reason,
		})
	}
	_, notify, _ := b.publishLocked(q.DeadLetterExchange, rk, msg.Body, props, msg.DeathCount+1, "dlx:"+q.Name)
	return notify
}

func (b *Broker) expireQueueHeadLocked(q *Queue, now time.Time) []*amqpConn {
	var notify []*amqpConn
	expiredCount := 0
	for len(q.Ready) > 0 && q.Ready[0].isExpired(now) {
		expired := q.Ready[0]
		q.Ready = q.Ready[1:]
		expiredCount++
		if q.Durable && !q.Exclusive {
			if needCompact, _ := b.store.AppendAck(q.Name, expired.ID); needCompact {
				_ = b.compactLocked()
			}
		}
		notify = append(notify, b.deadLetterLocked(q, expired, "expired")...)
	}
	if expiredCount > 0 {
		b.logTTLExpiredLocked(q.Name, expiredCount, now)
	}
	return notify
}

func (b *Broker) logTTLExpiredLocked(queueName string, expired int, now time.Time) {
	if !b.logger.Active() {
		return
	}
	if !b.ttlLogInit {
		b.ttlLogInit = true
		b.ttlLogTokens = ttlLogRateBurst - 1
		b.ttlLogLastRefill = now
	} else {
		if now.After(b.ttlLogLastRefill) {
			if added := int(now.Sub(b.ttlLogLastRefill) / ttlLogRateRefill); added > 0 {
				b.ttlLogTokens += added
				if b.ttlLogTokens >= ttlLogRateBurst {
					b.ttlLogTokens = ttlLogRateBurst
					b.ttlLogLastRefill = now
				} else {
					b.ttlLogLastRefill = b.ttlLogLastRefill.Add(time.Duration(added) * ttlLogRateRefill)
				}
			}
		}
		if b.ttlLogTokens <= 0 {
			b.ttlLogSuppressed++
			return
		}
		if b.ttlLogTokens == ttlLogRateBurst {
			b.ttlLogLastRefill = now
		}
		b.ttlLogTokens--
	}
	attrs := map[string]any{
		"queue":   queueName,
		"expired": expired,
	}
	if b.ttlLogSuppressed > 0 {
		attrs["midbox.suppressed_count"] = b.ttlLogSuppressed
		b.ttlLogSuppressed = 0
	}
	b.logger.Info("ttl.expired", fmt.Sprintf("expired %d messages from queue %q due to TTL", expired, queueName), attrs)
}

// --- Consume / Cancel / Get / Ack / Nack / Reject / Recover ---

func (b *Broker) Consume(ch *amqpChannel, queueName, consumerTag string, noAck, exclusive, activateNow bool) (string, []*amqpConn, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q, ok := b.queues[queueName]
	if !ok {
		return "", nil, newChannelError(ReplyNotFound, fmt.Sprintf("no queue %q in vhost %q", queueName, b.cfg.VHost), ClassBasic, MethodBasicConsume)
	}
	if q.Exclusive && q.OwnerConnID != ch.conn.id {
		return "", nil, newChannelError(ReplyResourceLocked, fmt.Sprintf("queue %q is exclusive to another connection", queueName), ClassBasic, MethodBasicConsume)
	}
	if exclusive && len(q.Consumers) > 0 {
		return "", nil, newChannelError(ReplyAccessRefused, fmt.Sprintf("queue %q already has consumers", queueName), ClassBasic, MethodBasicConsume)
	}
	for _, existing := range q.Consumers {
		if existing.Exclusive {
			return "", nil, newChannelError(ReplyAccessRefused, fmt.Sprintf("queue %q has an exclusive consumer", queueName), ClassBasic, MethodBasicConsume)
		}
	}

	if consumerTag == "" {
		b.nextGenID++
		consumerTag = fmt.Sprintf("amq.ctag-%d-%d", ch.conn.id, b.nextGenID)
	}
	if _, dup := ch.consumers[consumerTag]; dup {
		return "", nil, newChannelError(ReplyNotImplemented, fmt.Sprintf("duplicate consumer tag %q", consumerTag), ClassBasic, MethodBasicConsume)
	}

	cons := &Consumer{
		Tag:       consumerTag,
		QueueName: queueName,
		Conn:      ch.conn,
		Channel:   ch,
		NoAck:     noAck,
		Exclusive: exclusive,
		Active:    activateNow,
	}
	q.Consumers = append(q.Consumers, cons)
	q.HadConsumer = true
	ch.consumers[consumerTag] = cons

	var notify []*amqpConn
	if activateNow {
		notify = b.collectDeliveriesLocked(q)
	}
	return consumerTag, notify, nil
}

// ActivateConsumer enables a newly registered consumer after Basic.Consume-Ok has been sent,
// guaranteeing no Basic.Deliver can overtake Basic.Consume-Ok on the wire.
func (b *Broker) ActivateConsumer(ch *amqpChannel, consumerTag string) {
	b.mu.Lock()
	var notify []*amqpConn
	if cons, ok := ch.consumers[consumerTag]; ok {
		cons.Active = true
		if q, ok := b.queues[cons.QueueName]; ok {
			notify = b.collectDeliveriesLocked(q)
		}
	}
	b.mu.Unlock()
	flushConns(notify)
}

func (b *Broker) Cancel(ch *amqpChannel, consumerTag string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	cons, ok := ch.consumers[consumerTag]
	if !ok {
		return nil // idempotent
	}
	delete(ch.consumers, consumerTag)
	if q, ok := b.queues[cons.QueueName]; ok {
		removeConsumerFromQueue(q, cons)
		if q.AutoDelete && q.HadConsumer && len(q.Consumers) == 0 {
			durable := q.Durable && !q.Exclusive
			b.deleteQueueInternalLocked(q.Name)
			if durable {
				_ = b.saveTopologyLocked()
			}
		}
	}
	return nil
}

func (b *Broker) Get(ch *amqpChannel, queueName string, noAck bool) (*Message, uint64, uint32, []*amqpConn, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q, ok := b.queues[queueName]
	if !ok {
		return nil, 0, 0, nil, newChannelError(ReplyNotFound, fmt.Sprintf("no queue %q in vhost %q", queueName, b.cfg.VHost), ClassBasic, MethodBasicGet)
	}
	if q.Exclusive && q.OwnerConnID != ch.conn.id {
		return nil, 0, 0, nil, newChannelError(ReplyResourceLocked, fmt.Sprintf("queue %q is exclusive to another connection", queueName), ClassBasic, MethodBasicGet)
	}

	notify := b.expireQueueHeadLocked(q, time.Now())
	if len(q.Ready) == 0 {
		return nil, 0, 0, notify, nil
	}

	msg := q.Ready[0]
	q.Ready = q.Ready[1:]
	rem := uint32(len(q.Ready))

	ch.deliveryTag++
	tag := ch.deliveryTag
	if noAck {
		if q.Durable && !q.Exclusive {
			if needCompact, _ := b.store.AppendAck(q.Name, msg.ID); needCompact {
				_ = b.compactLocked()
			}
		}
	} else {
		q.UnackedCnt++
		ch.unacked[tag] = &unackedEntry{
			DeliveryTag: tag,
			QueueName:   q.Name,
			Message:     msg,
		}
	}
	b.deliveredTotal.Add(1)
	snap := &Message{
		ID:          msg.ID,
		Exchange:    msg.Exchange,
		RoutingKey:  msg.RoutingKey,
		Body:        append([]byte(nil), msg.Body...),
		Properties:  msg.Properties.Clone(),
		Redelivered: msg.Redelivered,
	}
	return snap, tag, rem, notify, nil
}

func (b *Broker) Ack(ch *amqpChannel, deliveryTag uint64, multiple bool) error {
	b.mu.Lock()
	entries, err := selectUnackedLocked(ch, deliveryTag, multiple, ClassBasic, MethodBasicAck)
	if err != nil {
		b.mu.Unlock()
		return err
	}

	var notify []*amqpConn
	affected := make(map[string]struct{})
	for _, entry := range entries {
		delete(ch.unacked, entry.DeliveryTag)
		if cons, ok := ch.consumers[entry.ConsumerTag]; ok && cons.UnackedCount > 0 {
			cons.UnackedCount--
		}
		if q, ok := b.queues[entry.QueueName]; ok {
			if q.UnackedCnt > 0 {
				q.UnackedCnt--
			}
			if q.Durable && !q.Exclusive {
				if needCompact, _ := b.store.AppendAck(q.Name, entry.Message.ID); needCompact {
					_ = b.compactLocked()
				}
			}
			affected[q.Name] = struct{}{}
		}
		b.ackedTotal.Add(1)
	}

	for qName := range affected {
		if q, ok := b.queues[qName]; ok {
			notify = append(notify, b.collectDeliveriesLocked(q)...)
		}
	}
	b.mu.Unlock()

	flushConns(notify)
	return nil
}

func (b *Broker) Nack(ch *amqpChannel, deliveryTag uint64, multiple, requeue bool, methodID uint16) error {
	b.mu.Lock()
	entries, err := selectUnackedLocked(ch, deliveryTag, multiple, ClassBasic, methodID)
	if err != nil {
		b.mu.Unlock()
		return err
	}

	var notify []*amqpConn
	affected := make(map[string]struct{})
	requeueByQueue := make(map[string][]*Message)

	for _, entry := range entries {
		delete(ch.unacked, entry.DeliveryTag)
		if cons, ok := ch.consumers[entry.ConsumerTag]; ok && cons.UnackedCount > 0 {
			cons.UnackedCount--
		}
		q, ok := b.queues[entry.QueueName]
		if ok {
			if q.UnackedCnt > 0 {
				q.UnackedCnt--
			}
			affected[q.Name] = struct{}{}
			if requeue {
				entry.Message.Redelivered = true
				requeueByQueue[q.Name] = append(requeueByQueue[q.Name], entry.Message)
			} else {
				if q.Durable && !q.Exclusive {
					if needCompact, _ := b.store.AppendAck(q.Name, entry.Message.ID); needCompact {
						_ = b.compactLocked()
					}
				}
				notify = append(notify, b.deadLetterLocked(q, entry.Message, "rejected")...)
			}
		}
		b.nackedTotal.Add(1)
	}

	for qName, msgs := range requeueByQueue {
		if q, ok := b.queues[qName]; ok {
			q.Ready = append(msgs, q.Ready...)
		}
	}
	for qName := range affected {
		if q, ok := b.queues[qName]; ok {
			notify = append(notify, b.collectDeliveriesLocked(q)...)
		}
	}
	b.mu.Unlock()

	flushConns(notify)
	return nil
}

// RecoverPrepare requeues all unacked messages on ch while pausing ch deliveries
// until Basic.Recover-Ok has been sent to the wire.
func (b *Broker) RecoverPrepare(ch *amqpChannel, pauseChannel bool) []string {
	b.mu.Lock()
	defer b.mu.Unlock()

	if pauseChannel {
		ch.pausedForReply = true
	}
	if len(ch.unacked) == 0 {
		return nil
	}
	tags := make([]uint64, 0, len(ch.unacked))
	for tag := range ch.unacked {
		tags = append(tags, tag)
	}
	sort.Slice(tags, func(i, j int) bool { return tags[i] < tags[j] })

	byQueue := make(map[string][]*Message)
	for _, tag := range tags {
		entry := ch.unacked[tag]
		delete(ch.unacked, tag)
		if cons, ok := ch.consumers[entry.ConsumerTag]; ok && cons.UnackedCount > 0 {
			cons.UnackedCount--
		}
		if q, ok := b.queues[entry.QueueName]; ok {
			if q.UnackedCnt > 0 {
				q.UnackedCnt--
			}
			entry.Message.Redelivered = true
			byQueue[q.Name] = append(byQueue[q.Name], entry.Message)
		}
	}

	affected := make([]string, 0, len(byQueue))
	for qName, msgs := range byQueue {
		if q, ok := b.queues[qName]; ok {
			q.Ready = append(msgs, q.Ready...)
			affected = append(affected, qName)
		}
	}
	return affected
}

// RecoverFinish unpauses ch and dispatches queued messages on all affected queues.
func (b *Broker) RecoverFinish(ch *amqpChannel, affectedQueues []string) {
	b.mu.Lock()
	ch.pausedForReply = false
	var notify []*amqpConn
	seen := make(map[string]struct{}, len(affectedQueues))
	for _, qName := range affectedQueues {
		seen[qName] = struct{}{}
		if q, ok := b.queues[qName]; ok {
			notify = append(notify, b.collectDeliveriesLocked(q)...)
		}
	}
	for _, cons := range ch.consumers {
		if _, dup := seen[cons.QueueName]; dup {
			continue
		}
		seen[cons.QueueName] = struct{}{}
		if q, ok := b.queues[cons.QueueName]; ok {
			notify = append(notify, b.collectDeliveriesLocked(q)...)
		}
	}
	b.mu.Unlock()
	flushConns(notify)
}

func (b *Broker) SetQos(ch *amqpChannel, prefetchCount uint16, global bool) {
	b.mu.Lock()
	if global {
		ch.channelPrefetch = prefetchCount
	} else {
		ch.consumerPrefetch = prefetchCount
	}
	var notify []*amqpConn
	seen := make(map[string]struct{})
	for _, cons := range ch.consumers {
		if _, dup := seen[cons.QueueName]; dup {
			continue
		}
		seen[cons.QueueName] = struct{}{}
		if q, ok := b.queues[cons.QueueName]; ok {
			notify = append(notify, b.collectDeliveriesLocked(q)...)
		}
	}
	b.mu.Unlock()
	flushConns(notify)
}

func (b *Broker) SetChannelFlow(ch *amqpChannel, active bool) {
	b.mu.Lock()
	ch.flowActive = active
	var notify []*amqpConn
	if active {
		seen := make(map[string]struct{})
		for _, cons := range ch.consumers {
			if _, dup := seen[cons.QueueName]; dup {
				continue
			}
			seen[cons.QueueName] = struct{}{}
			if q, ok := b.queues[cons.QueueName]; ok {
				notify = append(notify, b.collectDeliveriesLocked(q)...)
			}
		}
	}
	b.mu.Unlock()
	flushConns(notify)
}

func (b *Broker) CloseChannel(ch *amqpChannel) {
	b.mu.Lock()
	var affected []*Queue
	seen := make(map[string]struct{})
	b.cleanupChannelLocked(ch, func(q *Queue) {
		if _, ok := seen[q.Name]; !ok {
			seen[q.Name] = struct{}{}
			affected = append(affected, q)
		}
	})
	var notify []*amqpConn
	for _, q := range affected {
		if cur, ok := b.queues[q.Name]; ok {
			notify = append(notify, b.collectDeliveriesLocked(cur)...)
		}
	}
	b.mu.Unlock()
	flushConns(notify)
}

func selectUnackedLocked(ch *amqpChannel, deliveryTag uint64, multiple bool, classID, methodID uint16) ([]*unackedEntry, error) {
	if !multiple {
		entry, ok := ch.unacked[deliveryTag]
		if !ok {
			return nil, newChannelError(ReplyPreconditionFailed, fmt.Sprintf("unknown delivery tag %d", deliveryTag), classID, methodID)
		}
		return []*unackedEntry{entry}, nil
	}
	// Per AMQP 0-9-1: multiple=true with deliveryTag=0 selects all unacked deliveries;
	// any non-zero deliveryTag must exist in the channel's unacked set.
	if deliveryTag != 0 {
		if _, ok := ch.unacked[deliveryTag]; !ok {
			return nil, newChannelError(ReplyPreconditionFailed, fmt.Sprintf("unknown delivery tag %d", deliveryTag), classID, methodID)
		}
	}
	tags := make([]uint64, 0, len(ch.unacked))
	for tag := range ch.unacked {
		if deliveryTag == 0 || tag <= deliveryTag {
			tags = append(tags, tag)
		}
	}
	sort.Slice(tags, func(i, j int) bool { return tags[i] < tags[j] })
	out := make([]*unackedEntry, 0, len(tags))
	for _, tag := range tags {
		out = append(out, ch.unacked[tag])
	}
	return out, nil
}

// collectDeliveriesLocked pops ready messages from q, enqueues immutable deliveries
// onto each target connection's FIFO outbox under b.mu -> c.outMu, and returns the
// connections to flush once b.mu is released.
func (b *Broker) collectDeliveriesLocked(q *Queue) []*amqpConn {
	now := time.Now()
	notify := b.expireQueueHeadLocked(q, now)

	for len(q.Ready) > 0 && len(q.Consumers) > 0 {
		if q.Ready[0].isExpired(now) {
			notify = append(notify, b.expireQueueHeadLocked(q, now)...)
			continue
		}

		cons := nextEligibleConsumer(q)
		if cons == nil {
			break
		}

		msg := q.Ready[0]
		q.Ready = q.Ready[1:]

		ch := cons.Channel
		ch.deliveryTag++
		dtag := ch.deliveryTag

		if cons.NoAck {
			if q.Durable && !q.Exclusive {
				if needCompact, _ := b.store.AppendAck(q.Name, msg.ID); needCompact {
					_ = b.compactLocked()
				}
			}
		} else {
			q.UnackedCnt++
			cons.UnackedCount++
			ch.unacked[dtag] = &unackedEntry{
				DeliveryTag: dtag,
				QueueName:   q.Name,
				ConsumerTag: cons.Tag,
				Message:     msg,
			}
		}
		b.deliveredTotal.Add(1)
		cons.Conn.enqueueDelivery(pendingDelivery{
			Conn:        cons.Conn,
			ChannelID:   ch.id,
			ConsumerTag: cons.Tag,
			DeliveryTag: dtag,
			Redelivered: msg.Redelivered,
			Exchange:    msg.Exchange,
			RoutingKey:  msg.RoutingKey,
			Properties:  msg.Properties.Clone(),
			Body:        append([]byte(nil), msg.Body...),
		})
		notify = append(notify, cons.Conn)
	}
	return notify
}

func nextEligibleConsumer(q *Queue) *Consumer {
	n := len(q.Consumers)
	if n == 0 {
		return nil
	}
	for i := 0; i < n; i++ {
		idx := (q.RRIdx + i) % n
		c := q.Consumers[idx]
		if consumerCanReceive(c) {
			q.RRIdx = (idx + 1) % n
			return c
		}
	}
	return nil
}

func consumerCanReceive(c *Consumer) bool {
	if c == nil || c.Channel == nil || c.Conn == nil {
		return false
	}
	if !c.Active || c.Conn.closed.Load() {
		return false
	}
	if !c.Channel.flowActive || c.Channel.closed || c.Channel.pausedForReply {
		return false
	}
	if c.NoAck {
		return true
	}
	if c.Channel.consumerPrefetch > 0 && c.UnackedCount >= int(c.Channel.consumerPrefetch) {
		return false
	}
	if c.Channel.channelPrefetch > 0 && len(c.Channel.unacked) >= int(c.Channel.channelPrefetch) {
		return false
	}
	return true
}

func flushConns(conns []*amqpConn) {
	if len(conns) == 0 {
		return
	}
	if len(conns) == 1 {
		conns[0].flushDeliveries()
		return
	}
	seen := make(map[*amqpConn]struct{}, len(conns))
	for _, c := range conns {
		if c == nil {
			continue
		}
		if _, dup := seen[c]; dup {
			continue
		}
		seen[c] = struct{}{}
		c.flushDeliveries()
	}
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
	ID              uint64          `json:"id"`
	Exchange        string          `json:"exchange"`
	RoutingKey      string          `json:"routing_key"`
	Payload         string          `json:"payload"`
	PayloadB64      string          `json:"payload_b64"`
	Size            int             `json:"size"`
	IsBinary        bool            `json:"is_binary"`
	Redelivered     bool            `json:"redelivered"`
	EnqueuedAt      int64           `json:"enqueued_at"`
	ExpiresAt       int64           `json:"expires_at,omitempty"`
	Properties      BasicProperties `json:"properties"`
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
