package rabbitmq

import (
	"fmt"
	"sort"
	"time"
)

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

func (b *Broker) SyncWAL() {
	if b.store != nil {
		_ = b.store.SyncWAL()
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
