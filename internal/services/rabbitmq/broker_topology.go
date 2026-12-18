package rabbitmq

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"strings"
)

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
