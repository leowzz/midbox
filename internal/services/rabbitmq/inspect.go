package rabbitmq

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"time"
)

// Inspect implements core.Inspector for the MidBox AMQP Console Workbench.
func (s *Service) Inspect(ctx context.Context, action string, params map[string]any) (any, error) {
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()

	if !s.running.Load() || s.broker == nil {
		return nil, fmt.Errorf("rabbitmq service is not running")
	}
	b := s.broker

	switch action {
	case "overview":
		st := b.Stats()
		return map[string]any{
			"exchanges":        st.Exchanges,
			"queues":           st.Queues,
			"bindings":         st.Bindings,
			"connections":      st.Connections,
			"consumers":        st.Consumers,
			"ready":            st.ReadyMessages,
			"unacked":          st.UnackedMessages,
			"total_messages":   st.ReadyMessages + st.UnackedMessages,
			"storage_bytes":    st.StorageBytes,
			"published_total":  b.publishedTotal.Load(),
			"delivered_total":  b.deliveredTotal.Load(),
			"acked_total":      b.ackedTotal.Load(),
			"nacked_total":     b.nackedTotal.Load(),
			"dlx_total":        b.dlxTotal.Load(),
			"vhost":            s.vhost,
			"username":         s.username,
			"auth_enabled":     s.username != "" || s.password != "",
			"amqp_url":         fmt.Sprintf("amqp://%s:%s@%s:%d%s", s.username, s.password, s.opts.Host, s.opts.Port, vhostURLSuffix(s.vhost)),
			"uptime_seconds":   int64(time.Since(s.startedAt).Seconds()),
		}, nil

	case "exchanges":
		list := b.ListExchanges()
		return map[string]any{
			"exchanges": list,
			"total":     len(list),
		}, nil

	case "declare_exchange":
		name := strings.TrimSpace(optString(params, "name", ""))
		if name == "" {
			return nil, fmt.Errorf("missing exchange name")
		}
		exType := strings.TrimSpace(optString(params, "type", ExchangeDirect))
		durable := optBool(params, "durable", true)
		autoDelete := optBool(params, "auto_delete", false)
		internal := optBool(params, "internal", false)
		args := optFieldTable(params, "arguments")
		if err := b.DeclareExchange(name, exType, false, durable, autoDelete, internal, args); err != nil {
			return nil, err
		}
		b.totalOps.Add(1)
		return map[string]any{
			"status":      "declared",
			"name":        name,
			"type":        exType,
			"durable":     durable,
			"auto_delete": autoDelete,
		}, nil

	case "delete_exchange":
		name := strings.TrimSpace(optString(params, "name", ""))
		if name == "" {
			return nil, fmt.Errorf("missing exchange name")
		}
		ifUnused := optBool(params, "if_unused", false)
		if err := b.DeleteExchange(name, ifUnused); err != nil {
			return nil, err
		}
		b.totalOps.Add(1)
		return map[string]any{
			"status": "deleted",
			"name":   name,
		}, nil

	case "queues":
		list := b.ListQueues()
		return map[string]any{
			"queues": list,
			"total":  len(list),
		}, nil

	case "declare_queue":
		name := strings.TrimSpace(optString(params, "name", ""))
		durable := optBool(params, "durable", true)
		autoDelete := optBool(params, "auto_delete", false)
		args := optFieldTable(params, "arguments")
		if dlx := strings.TrimSpace(optString(params, "dlx", "")); dlx != "" {
			if args == nil {
				args = make(FieldTable)
			}
			args["x-dead-letter-exchange"] = dlx
		}
		if dlxRK := strings.TrimSpace(optString(params, "dlx_routing_key", "")); dlxRK != "" {
			if args == nil {
				args = make(FieldTable)
			}
			args["x-dead-letter-routing-key"] = dlxRK
		}
		if ttl := optInt(params, "message_ttl_ms", 0); ttl > 0 {
			if args == nil {
				args = make(FieldTable)
			}
			args["x-message-ttl"] = int64(ttl)
		}
		qName, msgCnt, consCnt, err := b.DeclareQueue(0, name, false, durable, false, autoDelete, args)
		if err != nil {
			return nil, err
		}
		b.totalOps.Add(1)
		return map[string]any{
			"status":    "declared",
			"name":      qName,
			"ready":     msgCnt,
			"consumers": consCnt,
			"durable":   durable,
		}, nil

	case "delete_queue":
		name := strings.TrimSpace(optString(params, "name", ""))
		if name == "" {
			return nil, fmt.Errorf("missing queue name")
		}
		ifUnused := optBool(params, "if_unused", false)
		ifEmpty := optBool(params, "if_empty", false)
		purged, err := b.DeleteQueue(0, name, ifUnused, ifEmpty)
		if err != nil {
			return nil, err
		}
		b.totalOps.Add(1)
		return map[string]any{
			"status": "deleted",
			"name":   name,
			"purged": purged,
		}, nil

	case "purge_queue":
		name := strings.TrimSpace(optString(params, "name", ""))
		if name == "" {
			return nil, fmt.Errorf("missing queue name")
		}
		purged, err := b.PurgeQueue(0, name)
		if err != nil {
			return nil, err
		}
		b.totalOps.Add(1)
		return map[string]any{
			"status": "purged",
			"name":   name,
			"purged": purged,
		}, nil

	case "bindings":
		exFilter := strings.TrimSpace(optString(params, "exchange", ""))
		qFilter := strings.TrimSpace(optString(params, "queue", ""))
		list := b.ListBindings(exFilter, qFilter)
		return map[string]any{
			"bindings": list,
			"total":    len(list),
		}, nil

	case "bind_queue":
		queueName := strings.TrimSpace(optString(params, "queue", ""))
		exchangeName := strings.TrimSpace(optString(params, "exchange", ""))
		routingKey := optString(params, "routing_key", "")
		args := optFieldTable(params, "arguments")
		if queueName == "" || exchangeName == "" {
			return nil, fmt.Errorf("exchange and queue are required")
		}
		if err := b.BindQueue(0, queueName, exchangeName, routingKey, args); err != nil {
			return nil, err
		}
		b.totalOps.Add(1)
		return map[string]any{
			"status":      "bound",
			"exchange":    exchangeName,
			"queue":       queueName,
			"routing_key": routingKey,
		}, nil

	case "unbind_queue":
		queueName := strings.TrimSpace(optString(params, "queue", ""))
		exchangeName := strings.TrimSpace(optString(params, "exchange", ""))
		routingKey := optString(params, "routing_key", "")
		args := optFieldTable(params, "arguments")
		if queueName == "" || exchangeName == "" {
			return nil, fmt.Errorf("exchange and queue are required")
		}
		if err := b.UnbindQueue(0, queueName, exchangeName, routingKey, args); err != nil {
			return nil, err
		}
		b.totalOps.Add(1)
		return map[string]any{
			"status":      "unbound",
			"exchange":    exchangeName,
			"queue":       queueName,
			"routing_key": routingKey,
		}, nil

	case "publish":
		exchangeName := optString(params, "exchange", "")
		routingKey := optString(params, "routing_key", "")
		var payloadBytes []byte
		if b64 := optString(params, "payload_b64", ""); b64 != "" {
			decoded, err := base64.StdEncoding.DecodeString(b64)
			if err != nil {
				return nil, fmt.Errorf("invalid payload_b64: %w", err)
			}
			payloadBytes = decoded
		} else {
			payloadBytes = []byte(optString(params, "payload", ""))
		}
		deliveryMode := uint8(optInt(params, "delivery_mode", 2))
		if deliveryMode != 1 && deliveryMode != 2 {
			deliveryMode = 2
		}
		props := BasicProperties{
			ContentType:   optString(params, "content_type", "application/json"),
			DeliveryMode:  deliveryMode,
			Headers:       optFieldTable(params, "headers"),
			Expiration:    strings.TrimSpace(optString(params, "expiration", "")),
			CorrelationID: optString(params, "correlation_id", ""),
			MessageID:     optString(params, "message_id", ""),
			Timestamp:     uint64(time.Now().Unix()),
			AppID:         "midbox-console",
		}
		routed, err := b.Publish(exchangeName, routingKey, payloadBytes, props, "console")
		if err != nil {
			return nil, err
		}
		b.totalOps.Add(1)
		return map[string]any{
			"status":        "published",
			"exchange":      exchangeName,
			"routing_key":   routingKey,
			"routed_queues": routed,
			"size":          len(payloadBytes),
		}, nil

	case "peek":
		queueName := strings.TrimSpace(optString(params, "queue", ""))
		if queueName == "" {
			return nil, fmt.Errorf("missing queue name")
		}
		limit := optInt(params, "limit", 25)
		msgs, totalReady, err := b.PeekQueue(queueName, limit)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"queue":       queueName,
			"messages":    msgs,
			"count":       len(msgs),
			"total_ready": totalReady,
		}, nil

	case "connections":
		list := b.ListConnections()
		return map[string]any{
			"connections": list,
			"total":       len(list),
		}, nil

	case "activity":
		limit := optInt(params, "limit", 100)
		list := b.RecentActivity(limit)
		return map[string]any{
			"events": list,
			"total":  len(list),
		}, nil

	case "seed_demo":
		res, err := s.seedDemo(b)
		if err != nil {
			return nil, err
		}
		return res, nil

	default:
		return nil, fmt.Errorf("unsupported rabbitmq inspect action %q", action)
	}
}

func (s *Service) seedDemo(b *Broker) (map[string]any, error) {
	// Exchanges
	_ = b.DeclareExchange("orders.topic", ExchangeTopic, false, true, false, false, nil)
	_ = b.DeclareExchange("notifications.fanout", ExchangeFanout, false, true, false, false, nil)
	_ = b.DeclareExchange("dlx.dead-letters", ExchangeDirect, false, true, false, false, nil)

	// Queues (including DLQ + main queue with DLX configured)
	_, _, _, _ = b.DeclareQueue(0, "orders.dlq", false, true, false, false, nil)
	_, _, _, _ = b.DeclareQueue(0, "orders.created", false, true, false, false, FieldTable{
		"x-dead-letter-exchange":    "dlx.dead-letters",
		"x-dead-letter-routing-key": "orders.dead",
	})
	_, _, _, _ = b.DeclareQueue(0, "orders.audit", false, true, false, false, nil)
	_, _, _, _ = b.DeclareQueue(0, "notifications.email", false, true, false, false, nil)
	_, _, _, _ = b.DeclareQueue(0, "notifications.webhook", false, true, false, false, nil)

	// Bindings
	_ = b.BindQueue(0, "orders.dlq", "dlx.dead-letters", "orders.dead", nil)
	_ = b.BindQueue(0, "orders.created", "orders.topic", "order.created.*", nil)
	_ = b.BindQueue(0, "orders.audit", "orders.topic", "order.#", nil)
	_ = b.BindQueue(0, "notifications.email", "notifications.fanout", "", nil)
	_ = b.BindQueue(0, "notifications.webhook", "notifications.fanout", "", nil)

	now := time.Now().UTC().Format(time.RFC3339)
	samples := []struct {
		exchange   string
		routingKey string
		payload    string
		headers    FieldTable
	}{
		{
			exchange:   "orders.topic",
			routingKey: "order.created.us",
			payload:    fmt.Sprintf(`{"order_id":"ORD-1042","region":"us-east","amount":149.50,"currency":"USD","ts":"%s"}`, now),
			headers:    FieldTable{"source": "checkout-api", "region": "us"},
		},
		{
			exchange:   "orders.topic",
			routingKey: "order.created.eu",
			payload:    fmt.Sprintf(`{"order_id":"ORD-1043","region":"eu-west","amount":89.00,"currency":"EUR","ts":"%s"}`, now),
			headers:    FieldTable{"source": "checkout-api", "region": "eu"},
		},
		{
			exchange:   "orders.topic",
			routingKey: "order.paid.us",
			payload:    fmt.Sprintf(`{"order_id":"ORD-1042","status":"paid","gateway":"stripe","ts":"%s"}`, now),
			headers:    FieldTable{"source": "billing-svc"},
		},
		{
			exchange:   "notifications.fanout",
			routingKey: "",
			payload:    fmt.Sprintf(`{"event":"order.confirmed","order_id":"ORD-1042","channel":"all","ts":"%s"}`, now),
			headers:    FieldTable{"priority": "normal"},
		},
	}

	published := 0
	for i, sample := range samples {
		_, err := b.Publish(sample.exchange, sample.routingKey, []byte(sample.payload), BasicProperties{
			ContentType:  "application/json",
			DeliveryMode: 2,
			Headers:      sample.headers,
			MessageID:    fmt.Sprintf("demo-%d", i+1),
			Timestamp:    uint64(time.Now().Unix()),
			AppID:        "midbox-demo",
		}, "seed_demo")
		if err == nil {
			published++
			b.totalOps.Add(1)
		}
	}

	st := b.Stats()
	return map[string]any{
		"status":    "seeded",
		"published": published,
		"exchanges": st.Exchanges,
		"queues":    st.Queues,
		"bindings":  st.Bindings,
		"ready":     st.ReadyMessages,
	}, nil
}

func vhostURLSuffix(vhost string) string {
	if vhost == "" || vhost == "/" {
		return "/"
	}
	if strings.HasPrefix(vhost, "/") {
		return vhost
	}
	return "/" + vhost
}
