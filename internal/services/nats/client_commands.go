package nats

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
)

func (c *clientConn) requireAuth() bool {
	if !c.broker.authRequired() || c.isAuthenticated() {
		return true
	}
	c.broker.errorCount.Add(1)
	c.broker.logAuthFailed(c.displayName(), c.remoteAddr)
	c.sendAndClose(FormatErrLine("Authorization Violation"))
	return false
}

func (c *clientConn) handleConnect(rest string) bool {
	rest = strings.TrimSpace(rest)
	var opts ConnectOpts
	if rest != "" {
		if err := json.Unmarshal([]byte(rest), &opts); err != nil {
			c.broker.errorCount.Add(1)
			c.sendAndClose(FormatErrLine("Parse Error"))
			return false
		}
	}

	if !c.broker.checkAuth(opts) {
		c.broker.errorCount.Add(1)
		name := opts.Name
		if name == "" {
			name = c.displayName()
		}
		c.broker.logAuthFailed(name, c.remoteAddr)
		c.sendAndClose(FormatErrLine("Authorization Violation"))
		return false
	}

	verbose := true
	if opts.Verbose != nil {
		verbose = *opts.Verbose
	}
	echo := true
	if opts.Echo != nil {
		echo = *opts.Echo
	}

	c.optMu.Lock()
	c.authenticated = true
	c.verbose = verbose
	c.pedantic = opts.Pedantic
	c.headers = opts.Headers
	c.noResponders = opts.NoResponders
	c.echo = echo
	c.name = opts.Name
	c.lang = opts.Lang
	c.version = opts.Version
	c.optMu.Unlock()

	if verbose {
		c.send(okBytes)
	}
	c.broker.totalOps.Add(1)
	return true
}

func (c *clientConn) handleSub(rest string) {
	fields := strings.Fields(rest)
	var subject, queue, sid string
	switch len(fields) {
	case 2:
		subject, sid = fields[0], fields[1]
	case 3:
		subject, queue, sid = fields[0], fields[1], fields[2]
	default:
		c.broker.errorCount.Add(1)
		c.send(FormatErrLine("Unknown Protocol Operation"))
		return
	}

	if err := ValidateSubscribeSubject(subject); err != nil {
		c.broker.errorCount.Add(1)
		c.send(FormatErrLine("Invalid Subject"))
		return
	}
	if queue != "" {
		if err := ValidateQueueGroup(queue); err != nil {
			c.broker.errorCount.Add(1)
			c.send(FormatErrLine("Unknown Protocol Operation"))
			return
		}
	}
	if err := ValidateSID(sid); err != nil {
		c.broker.errorCount.Add(1)
		c.send(FormatErrLine("Unknown Protocol Operation"))
		return
	}

	sub := &Subscription{
		ClientID:   c.id,
		ClientName: c.displayName(),
		SID:        sid,
		Subject:    subject,
		QueueGroup: queue,
		client:     c,
	}

	c.subsMu.Lock()
	old := c.subs[sid]
	c.subs[sid] = sub
	c.subsMu.Unlock()

	if old != nil {
		c.broker.router.Unsubscribe(old)
	}
	_ = c.broker.router.Subscribe(sub)

	if c.getVerbose() {
		c.send(okBytes)
	}
	c.broker.onSubscribe(subject, queue)
	c.broker.totalOps.Add(1)
}

func (c *clientConn) handleUnsub(rest string) {
	fields := strings.Fields(rest)
	if len(fields) < 1 || len(fields) > 2 {
		c.broker.errorCount.Add(1)
		c.send(FormatErrLine("Unknown Protocol Operation"))
		return
	}
	sid := fields[0]
	hasMax := len(fields) == 2
	var maxMsgs int64
	if hasMax {
		n, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			c.broker.errorCount.Add(1)
			c.send(FormatErrLine("Unknown Protocol Operation"))
			return
		}
		maxMsgs = n
	}

	c.subsMu.Lock()
	sub := c.subs[sid]
	if sub != nil {
		if !hasMax || sub.SetMaxMsgs(maxMsgs) {
			delete(c.subs, sid)
			c.subsMu.Unlock()
			c.broker.router.Unsubscribe(sub)
		} else {
			c.subsMu.Unlock()
		}
	} else {
		c.subsMu.Unlock()
	}

	if c.getVerbose() {
		c.send(okBytes)
	}
	c.broker.totalOps.Add(1)
}

func (c *clientConn) handlePub(br *bufio.Reader, rest string) bool {
	fields := strings.Fields(rest)
	var subject, replyTo, sizeStr string
	switch len(fields) {
	case 2:
		subject, sizeStr = fields[0], fields[1]
	case 3:
		subject, replyTo, sizeStr = fields[0], fields[1], fields[2]
	default:
		c.broker.errorCount.Add(1)
		c.sendAndClose(FormatErrLine("Unknown Protocol Operation"))
		return false
	}

	size, err := strconv.ParseInt(sizeStr, 10, 64)
	if err != nil || size < 0 {
		c.broker.errorCount.Add(1)
		c.sendAndClose(FormatErrLine("Parse Error"))
		return false
	}
	if size > c.broker.cfg.MaxPayloadBytes {
		c.broker.errorCount.Add(1)
		c.broker.logPayloadExceeded(size, c.displayName())
		c.sendAndClose(FormatErrLine("Maximum Payload Violation"))
		return false
	}

	payload, err := readPayloadWithCRLF(br, int(size))
	if err != nil {
		c.broker.errorCount.Add(1)
		c.sendAndClose(FormatErrLine("Parse Error"))
		return false
	}

	if err := validateClientPubSubject(subject, c.broker.js.Enabled()); err != nil {
		c.broker.errorCount.Add(1)
		c.send(FormatErrLine("Invalid Subject"))
		return true
	}
	if replyTo != "" {
		if err := ValidatePublishSubject(replyTo); err != nil {
			c.broker.errorCount.Add(1)
			c.send(FormatErrLine("Invalid Subject"))
			return true
		}
	}

	if c.getVerbose() {
		c.send(okBytes)
	}
	c.inMsgs.Add(1)
	c.inBytes.Add(size)
	c.broker.publish(c, "", subject, replyTo, nil, payload)
	return true
}

func (c *clientConn) handleHPub(br *bufio.Reader, rest string) bool {
	fields := strings.Fields(rest)
	var subject, replyTo, hdrStr, totalStr string
	switch len(fields) {
	case 3:
		subject, hdrStr, totalStr = fields[0], fields[1], fields[2]
	case 4:
		subject, replyTo, hdrStr, totalStr = fields[0], fields[1], fields[2], fields[3]
	default:
		c.broker.errorCount.Add(1)
		c.sendAndClose(FormatErrLine("Unknown Protocol Operation"))
		return false
	}

	hdrSize, err1 := strconv.ParseInt(hdrStr, 10, 64)
	totalSize, err2 := strconv.ParseInt(totalStr, 10, 64)
	if err1 != nil || err2 != nil || hdrSize < 0 || totalSize < hdrSize {
		c.broker.errorCount.Add(1)
		c.sendAndClose(FormatErrLine("Parse Error"))
		return false
	}
	if totalSize > c.broker.cfg.MaxPayloadBytes {
		c.broker.errorCount.Add(1)
		c.broker.logPayloadExceeded(totalSize, c.displayName())
		c.sendAndClose(FormatErrLine("Maximum Payload Violation"))
		return false
	}

	body, err := readPayloadWithCRLF(br, int(totalSize))
	if err != nil {
		c.broker.errorCount.Add(1)
		c.sendAndClose(FormatErrLine("Parse Error"))
		return false
	}

	if err := validateClientPubSubject(subject, c.broker.js.Enabled()); err != nil {
		c.broker.errorCount.Add(1)
		c.send(FormatErrLine("Invalid Subject"))
		return true
	}
	if replyTo != "" {
		if err := ValidatePublishSubject(replyTo); err != nil {
			c.broker.errorCount.Add(1)
			c.send(FormatErrLine("Invalid Subject"))
			return true
		}
	}

	rawHeaders := body[:hdrSize]
	payload := body[hdrSize:]
	if len(rawHeaders) > 0 {
		if _, _, err := ParseHeaderBlock(rawHeaders); err != nil {
			c.broker.errorCount.Add(1)
			c.send(FormatErrLine("Invalid Header"))
			return true
		}
	}

	if c.getVerbose() {
		c.send(okBytes)
	}
	c.inMsgs.Add(1)
	c.inBytes.Add(totalSize)
	c.broker.publish(c, "", subject, replyTo, rawHeaders, payload)
	return true
}

func validateClientPubSubject(subject string, jsEnabled bool) error {
	if jsEnabled && strings.HasPrefix(subject, "$JS.API.") {
		return ValidateSubscribeSubject(subject)
	}
	return ValidatePublishSubject(subject)
}

func readControlLine(br *bufio.Reader, maxLen int) (string, error) {
	var buf []byte
	for {
		chunk, isPrefix, err := br.ReadLine()
		if err != nil {
			return "", err
		}
		buf = append(buf, chunk...)
		if len(buf) > maxLen {
			return "", errors.New("nats: control line too long")
		}
		if !isPrefix {
			return string(buf), nil
		}
	}
}

func readPayloadWithCRLF(br *bufio.Reader, size int) ([]byte, error) {
	buf := make([]byte, size+2)
	if _, err := io.ReadFull(br, buf); err != nil {
		return nil, err
	}
	if buf[size] != '\r' || buf[size+1] != '\n' {
		return nil, errors.New("nats: missing trailing CRLF after payload")
	}
	return buf[:size], nil
}

func splitOp(line string) (op, rest string) {
	line = strings.TrimLeft(line, " \t")
	idx := strings.IndexAny(line, " \t")
	if idx < 0 {
		return strings.ToUpper(line), ""
	}
	return strings.ToUpper(line[:idx]), strings.TrimLeft(line[idx+1:], " \t")
}
