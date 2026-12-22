package mqtt

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"time"
)

func (b *Broker) handleRawConn(raw net.Conn) {
	br := bufio.NewReaderSize(raw, 32*1024)
	transport := "tcp"
	conn := raw
	remoteAddr := connRemoteAddr(raw)

	// Auto-detect HTTP WebSocket upgrade ("GET ") on the same TCP listener.
	_ = raw.SetReadDeadline(time.Now().Add(15 * time.Second))
	peek, err := br.Peek(4)
	if err != nil {
		_ = raw.Close()
		return
	}
	if string(peek) == "GET " {
		wsc, err := upgradeWebSocket(raw, br)
		if err != nil {
			b.errorCount.Add(1)
			b.logProtocolError("", remoteAddr, "MQTT websocket upgrade failed", err.Error())
			_ = raw.Close()
			return
		}
		transport = "ws"
		conn = wsc
		br = bufio.NewReaderSize(wsc, 32*1024)
	}

	c := newClientConn(b, conn, br, transport)
	writerStarted := false
	defer func() {
		c.close()
		if writerStarted {
			<-c.writerDone
		}
	}()

	// Step 1: Expect CONNECT packet.
	_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	firstPkt, err := ReadPacket(br, Proto311)
	if err != nil {
		if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
			b.errorCount.Add(1)
			b.logProtocolError("", remoteAddr, "MQTT failed reading CONNECT packet", err.Error())
		}
		return
	}
	connectPkt, ok := firstPkt.(*ConnectPacket)
	if !ok {
		b.errorCount.Add(1)
		b.logProtocolError("", remoteAddr, "MQTT first packet must be CONNECT", fmt.Sprintf("unexpected packet type %d", firstPkt.Type()))
		return
	}

	c.protoVersion = connectPkt.ProtocolVersion
	if connectPkt.ProtocolName != "MQTT" && connectPkt.ProtocolName != "MQIsdp" {
		b.errorCount.Add(1)
		b.logProtocolError(connectPkt.ClientID, remoteAddr, "MQTT invalid protocol name", fmt.Sprintf("invalid protocol name %q", connectPkt.ProtocolName))
		return
	}
	if connectPkt.ProtocolVersion != Proto311 && connectPkt.ProtocolVersion != Proto5 {
		rc := V3ConnUnacceptableProtocol
		if connectPkt.ProtocolVersion > Proto5 {
			c.protoVersion = Proto5
			rc = ReasonUnsupportedProtoVersion
		} else {
			c.protoVersion = Proto311
		}
		_ = c.sendSync(&ConnAckPacket{ReasonCode: rc})
		b.errorCount.Add(1)
		b.logProtocolError(connectPkt.ClientID, remoteAddr, "MQTT unsupported protocol version", fmt.Sprintf("unsupported protocol version %d", connectPkt.ProtocolVersion))
		return
	}

	// MidBox dev mode enforces no authentication: accept any username/password
	// (including empty credentials or MQTT 5.0 enhanced AuthMethod/AuthData).

	// Validate or assign ClientID.
	clientID := connectPkt.ClientID
	assignedClientID := ""
	if clientID == "" {
		if c.protoVersion == Proto311 && !connectPkt.CleanStart {
			_ = c.sendSync(&ConnAckPacket{ReasonCode: V3ConnIdentifierRejected})
			b.errorCount.Add(1)
			b.logProtocolError("", remoteAddr, "MQTT empty client_id rejected with CleanSession=0", "empty client_id requires CleanSession=1 in MQTT 3.1.1")
			return
		}
		clientID = generateClientID()
		if c.protoVersion == Proto5 {
			assignedClientID = clientID
		}
	}

	// MQTT 5.0 §3.1.2.11.3: Receive Maximum must not be 0.
	if c.protoVersion == Proto5 && connectPkt.Props != nil && connectPkt.Props.ReceiveMaximum != nil {
		if *connectPkt.Props.ReceiveMaximum == 0 {
			_ = c.sendSync(&ConnAckPacket{ReasonCode: ReasonProtocolError})
			b.errorCount.Add(1)
			b.logProtocolError(clientID, remoteAddr, "MQTT invalid ReceiveMaximum=0 in CONNECT", "receive maximum must not be 0")
			return
		}
		c.receiveMaximum = *connectPkt.Props.ReceiveMaximum
	}

	if connectPkt.WillFlag {
		if err := ValidatePublishTopic(connectPkt.WillTopic); err != nil {
			rc := ReasonTopicNameInvalid
			if c.protoVersion == Proto311 {
				rc = V3ConnNotAuthorized
			}
			_ = c.sendSync(&ConnAckPacket{ReasonCode: rc})
			b.errorCount.Add(1)
			b.logProtocolError(clientID, remoteAddr, "MQTT invalid will topic in CONNECT", err.Error())
			return
		}
		willProps := connectPkt.WillProps.Clone()
		var willDelay uint32
		if c.protoVersion == Proto5 && willProps != nil && willProps.WillDelayInterval != nil {
			willDelay = *willProps.WillDelayInterval
			willProps.WillDelayInterval = nil
			if willProps.IsEmpty() {
				willProps = nil
			}
		}
		c.will = &willMessage{
			Topic:         connectPkt.WillTopic,
			Payload:       append([]byte(nil), connectPkt.WillPayload...),
			QoS:           connectPkt.WillQoS,
			Retain:        connectPkt.WillRetain,
			Props:         willProps,
			DelayInterval: willDelay,
		}
	}

	c.keepAlive = connectPkt.KeepAlive
	session, sessionPresent, prevClient := b.attachSession(clientID, connectPkt, c)
	c.session = session

	// Disconnect taken-over client if one was active with the same ClientID.
	if prevClient != nil {
		prevClient.takenOver.Store(true)
		if prevClient.protoVersion == Proto5 {
			prevClient.trySend(&DisconnectPacket{ReasonCode: ReasonSessionTakenOver})
		}
		prevClient.close()
		b.logger.Warn("client.taken_over", fmt.Sprintf("MQTT client %q session taken over by %s", clientID, remoteAddr), map[string]any{
			"client_id":   clientID,
			"remote_addr": remoteAddr,
		})
	}

	// Send CONNACK.
	connAck := &ConnAckPacket{
		SessionPresent: sessionPresent,
		ReasonCode:     ReasonSuccess,
	}
	if c.protoVersion == Proto5 {
		// MQTT 5.0 §3.2.2.3.4: Maximum QoS MUST only be 0 or 1; when the broker
		// supports QoS 2, Maximum QoS MUST be omitted (sending 2 is a Protocol Error).
		avail := byte(1)
		aliasMax := uint16(topicAliasMax)
		connAck.Props = &Properties{
			AssignedClientID:     assignedClientID,
			RetainAvailable:      &avail,
			WildcardSubAvailable: &avail,
			SubIDAvailable:       &avail,
			SharedSubAvailable:   &avail,
			TopicAliasMaximum:    &aliasMax,
		}
	}
	c.startWriter()
	writerStarted = true
	if !c.send(connAck) {
		b.detachClient(c)
		return
	}

	b.totalOps.Add(1)
	b.connectedClients.Add(1)
	defer func() {
		b.connectedClients.Add(-1)
		b.detachClient(c)
	}()

	// Replay queued offline & inflight messages for resumed persistent sessions.
	if sessionPresent {
		b.flushSessionQueue(session, c)
	}

	// Main packet read loop with KeepAlive deadline enforcement.
	for {
		if c.keepAlive > 0 {
			timeout := time.Duration(c.keepAlive) * time.Second * 3 / 2
			if timeout < 1500*time.Millisecond {
				timeout = 1500 * time.Millisecond
			}
			_ = conn.SetReadDeadline(time.Now().Add(timeout))
		} else {
			_ = conn.SetReadDeadline(time.Time{})
		}

		pkt, err := ReadPacket(br, c.protoVersion)
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				if c.protoVersion == Proto5 {
					c.trySend(&DisconnectPacket{ReasonCode: ReasonKeepAliveTimeout})
				}
			} else if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				b.errorCount.Add(1)
				b.logProtocolError(clientID, remoteAddr, "MQTT packet decode error", err.Error())
			}
			return
		}

		session.mu.Lock()
		session.LastActive = time.Now()
		session.mu.Unlock()
		b.totalOps.Add(1)

		switch p := pkt.(type) {
		case *PublishPacket:
			if !b.handleInboundPublish(c, p) {
				return
			}
		case *AckPacket:
			b.handleInboundAck(c, p)
		case *SubscribePacket:
			b.handleSubscribe(c, p)
		case *UnsubscribePacket:
			b.handleUnsubscribe(c, p)
		case *PingReqPacket:
			c.send(&PingRespPacket{})
		case *AuthPacket:
			// MidBox dev mode accepts any MQTT 5.0 AUTH / re-authentication packet.
			if c.protoVersion == Proto5 {
				c.send(&AuthPacket{ReasonCode: ReasonSuccess})
			}
		case *DisconnectPacket:
			if c.protoVersion == Proto5 && p.ReasonCode == ReasonDisconnectWithWill {
				// Client explicitly requested LWT publication on disconnect.
				c.gracefulDisconnect.Store(false)
			} else {
				c.gracefulDisconnect.Store(true)
			}
			if c.protoVersion == Proto5 && p.Props != nil && p.Props.SessionExpiryInterval != nil {
				session.mu.Lock()
				wasPersisted := session.persisted
				session.SessionExpiryInterval = *p.Props.SessionExpiryInterval
				if session.isPersistentLocked() {
					session.persisted = true
				}
				shouldMark := wasPersisted || session.persisted
				session.mu.Unlock()
				if shouldMark {
					b.sessionStore.MarkDirty()
				}
			}
			return
		case *ConnectPacket:
			// Duplicate CONNECT is a protocol error.
			b.errorCount.Add(1)
			b.logProtocolError(clientID, remoteAddr, "MQTT duplicate CONNECT packet", "duplicate CONNECT packet")
			return
		}
	}
}

func (b *Broker) attachSession(clientID string, pkt *ConnectPacket, c *clientConn) (*Session, bool, *clientConn) {
	var sessionExpiry uint32
	if pkt.ProtocolVersion == Proto5 {
		if pkt.Props != nil && pkt.Props.SessionExpiryInterval != nil {
			sessionExpiry = *pkt.Props.SessionExpiryInterval
		}
		// Per MQTT 5.0 §3.1.2.11.2, omitted SessionExpiryInterval defaults to 0 regardless of CleanStart.
	} else if !pkt.CleanStart {
		// MQTT 3.1.1 CleanSession=0 persists indefinitely until a CleanSession=1 reconnect.
		sessionExpiry = sessionExpiryInfinite
	}

	now := time.Now()
	b.sessionsMu.Lock()
	// Cancel any pending delayed Will timer atomically before attaching the new connection.
	b.cancelPendingWill(clientID)

	existing := b.sessions[clientID]
	var prevClient *clientConn
	sessionPresent := false
	markDirty := false
	expiredPrior := false

	if existing != nil {
		existing.mu.Lock()
		prevClient = existing.ActiveClient
		expiredOffline := prevClient == nil && existing.isExpiredLocked(now)
		expiredPrior = expiredOffline
		if pkt.CleanStart || expiredOffline {
			// Wipe old subscriptions from router and start a clean session.
			for filter := range existing.Subs {
				b.router.Unsubscribe(clientID, filter)
			}
			if existing.persisted {
				markDirty = true
			}
			existing.ActiveClient = nil
			existing.mu.Unlock()
			existing = newSession(clientID, pkt.CleanStart)
			b.sessions[clientID] = existing
		} else {
			sessionPresent = true
			existing.mu.Unlock()
		}
	} else {
		existing = newSession(clientID, pkt.CleanStart)
		b.sessions[clientID] = existing
	}

	existing.mu.Lock()
	existing.CleanStart = pkt.CleanStart
	existing.SessionExpiryInterval = sessionExpiry
	existing.ProtocolVersion = pkt.ProtocolVersion
	existing.KeepAlive = pkt.KeepAlive
	existing.Username = pkt.Username
	existing.RemoteAddr = connRemoteAddr(c.conn)
	existing.Transport = c.transport
	existing.ConnectedAt = now
	existing.LastActive = now
	existing.DisconnectedAt = 0
	existing.ActiveClient = c
	if existing.isPersistentLocked() {
		existing.persisted = true
		markDirty = true
	} else if existing.persisted {
		markDirty = true
	}
	existing.mu.Unlock()

	b.online.Store(clientID, c)
	b.sessionsMu.Unlock()

	if expiredPrior {
		b.logger.Info("session.expired", fmt.Sprintf("MQTT session expired for client %q", clientID), map[string]any{
			"client_id": clientID,
		})
	}
	if markDirty {
		b.sessionStore.MarkDirty()
	}

	return existing, sessionPresent, prevClient
}

func (b *Broker) detachClient(c *clientConn) {
	if c.session == nil {
		return
	}
	sess := c.session
	clientID := sess.ClientID
	now := time.Now()

	// Detach ActiveClient and expire clean session BEFORE publishing LWT so a disconnecting
	// client subscribed to its own Will topic never receives LWT on its dying connection.
	var publishWillNow bool
	var markDirty bool

	b.sessionsMu.Lock()
	sess.mu.Lock()
	isActive := sess.ActiveClient == c
	sessionReplaced := b.sessions[clientID] != sess
	sessionExpiry := sess.SessionExpiryInterval

	if isActive {
		sess.ActiveClient = nil
		sess.LastActive = now
		if cur, ok := b.online.Load(clientID); ok && cur == c {
			b.online.Delete(clientID)
		}
		shouldExpire := !sess.isPersistentLocked()
		if shouldExpire {
			for filter := range sess.Subs {
				b.router.Unsubscribe(clientID, filter)
			}
			delete(b.sessions, clientID)
			if sess.persisted {
				markDirty = true
			}
		} else {
			sess.DisconnectedAt = now.UnixMilli()
			sess.persisted = true
			markDirty = true
		}

		if !c.gracefulDisconnect.Load() && c.will != nil {
			if c.protoVersion == Proto5 && c.will.DelayInterval > 0 {
				if shouldExpire || sessionExpiry == 0 {
					// MQTT 5.0 §3.1.3.2.2: session ends immediately -> publish Will immediately.
					publishWillNow = true
				} else {
					delaySec := c.will.DelayInterval
					if sessionExpiry < delaySec {
						delaySec = sessionExpiry
					}
					b.schedulePendingWill(clientID, c.will, time.Duration(delaySec)*time.Second)
				}
			} else {
				publishWillNow = true
			}
		}
	} else if !c.gracefulDisconnect.Load() && c.will != nil {
		// Connection was taken over by a newer connection with the same ClientID.
		if c.protoVersion == Proto5 && c.will.DelayInterval > 0 {
			// If the takeover replaced the session (CleanStart=true) or session expired immediately,
			// the old session ended so publish Will immediately; if the new connection resumed the
			// same session, suppress the delayed Will per MQTT 5.0 §3.1.3.2.2.
			if sessionReplaced || sessionExpiry == 0 {
				publishWillNow = true
			}
		} else {
			publishWillNow = true
		}
	}
	sess.mu.Unlock()
	b.sessionsMu.Unlock()

	if markDirty {
		b.sessionStore.MarkDirty()
	}
	if publishWillNow {
		b.publishWill(clientID, c.will)
	}
}

func (b *Broker) flushSessionQueue(sess *Session, c *clientConn) {
	var toSend []Packet
	now := time.Now()
	var markDirty bool

	sess.mu.Lock()
	if sess.ActiveClient != c {
		sess.mu.Unlock()
		return
	}
	// Re-send any unacknowledged inflight packets in deterministic PacketID order.
	if len(sess.InflightOut) > 0 {
		pids := make([]uint16, 0, len(sess.InflightOut))
		for pid := range sess.InflightOut {
			pids = append(pids, pid)
		}
		sort.Slice(pids, func(i, j int) bool { return pids[i] < pids[j] })
		for _, pid := range pids {
			inf := sess.InflightOut[pid]
			if inf.state == inflightWaitPubComp {
				inf.sentAt = now
				toSend = append(toSend, &AckPacket{Kind: PacketPubRel, PacketID: pid, ReasonCode: ReasonSuccess})
				continue
			}
			dup, ok := preparePublishForSend(inf.pkt, inf.expiresAt, c.protoVersion, true, now)
			if !ok {
				delete(sess.InflightOut, pid)
				markDirty = true
				continue
			}
			inf.sentAt = now
			toSend = append(toSend, dup)
		}
	}
	// Drain offline queued QoS 1/2 messages up to client's ReceiveMaximum.
	drained := drainOfflineLocked(sess, c, now)
	if len(drained) > 0 {
		toSend = append(toSend, drained...)
		markDirty = true
	}
	shouldMark := markDirty && sess.persisted
	sess.mu.Unlock()

	if shouldMark {
		b.sessionStore.MarkDirty()
	}
	b.sendPackets(c, toSend)
}
