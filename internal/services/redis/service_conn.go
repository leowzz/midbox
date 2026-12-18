package redis

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func (s *Service) handleConn(conn net.Conn) {
	reader := bufio.NewReaderSize(conn, 32*1024)
	writer := bufio.NewWriterSize(conn, 32*1024)
	var writeMu sync.Mutex
	var remoteAddr string
	if addr := conn.RemoteAddr(); addr != nil {
		remoteAddr = addr.String()
	}

	dbIdx := 0
	clientName := ""
	inTx := false
	var txQueue [][]string
	var watches []watchedKey

	var sub *subscriber
	var subStop chan struct{}

	cleanupSub := func() {
		if sub != nil {
			s.store.unsubscribeEverything(sub)
			if subStop != nil {
				close(subStop)
				subStop = nil
			}
			sub = nil
		}
	}
	defer cleanupSub()

	writeReply := func(rep Reply, forceFlush bool) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		if err := rep.WriteTo(writer); err != nil {
			return err
		}
		if forceFlush || reader.Buffered() == 0 {
			return writer.Flush()
		}
		return nil
	}

	ensureSub := func() {
		if sub != nil {
			return
		}
		sub = s.store.newSubscriber()
		subStop = make(chan struct{})
		go func(localSub *subscriber, stop <-chan struct{}) {
			for {
				select {
				case msg := <-localSub.ch:
					var frame Reply
					if msg.Pattern != "" {
						frame = ArrayReply([]Reply{
							BulkString("pmessage"),
							BulkString(msg.Pattern),
							BulkString(msg.Channel),
							BulkString(msg.Payload),
						})
					} else {
						frame = ArrayReply([]Reply{
							BulkString("message"),
							BulkString(msg.Channel),
							BulkString(msg.Payload),
						})
					}
					if err := writeReply(frame, true); err != nil {
						return
					}
				case <-stop:
					return
				}
			}
		}(sub, subStop)
	}

	for {
		args, err := ReadCommand(reader)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) && s.running.Load() {
				s.errorCount.Add(1)
				_ = writeReply(ErrorReply(err.Error()), true)
			}
			return
		}
		if len(args) == 0 {
			continue
		}

		cmd := strings.ToUpper(args[0])
		s.totalOps.Add(1)

		if cmd == "QUIT" {
			_ = writeReply(replyOK, true)
			return
		}

		if cmd == "AUTH" {
			if len(args) < 2 || len(args) > 3 {
				s.logger.WarnLimited("auth.failed", "redis AUTH failed: wrong number of arguments", map[string]any{
					"remote_addr": remoteAddr,
				})
				_ = writeReply(wrongArgs("auth"), false)
				continue
			}
			// MidBox dev mode enforces no authentication: accept any username/password.
			_ = writeReply(replyOK, false)
			continue
		}

		if cmd == "HELLO" {
			if len(args) >= 2 {
				protoVer, err := strconv.Atoi(args[1])
				if err != nil {
					s.errorCount.Add(1)
					_ = writeReply(ErrorReply("ERR Protocol version is not an integer or out of range"), false)
					continue
				}
				if protoVer != 2 {
					s.errorCount.Add(1)
					_ = writeReply(ErrorReply("NOPROTO unsupported protocol version"), false)
					continue
				}
			}
			authErr := false
			for i := 2; i < len(args); {
				opt := strings.ToUpper(args[i])
				switch opt {
				case "AUTH":
					if i+2 >= len(args) {
						authErr = true
						s.logger.WarnLimited("auth.failed", "redis HELLO AUTH failed: syntax error", map[string]any{
							"remote_addr": remoteAddr,
						})
						_ = writeReply(ErrorReply("ERR Syntax error in HELLO option 'AUTH'"), false)
						break
					}
					// MidBox dev mode enforces no authentication: accept any credentials.
					i += 3
				case "SETNAME":
					if i+1 >= len(args) {
						authErr = true
						_ = writeReply(ErrorReply("ERR Syntax error in HELLO option 'SETNAME'"), false)
						break
					}
					clientName = args[i+1]
					i += 2
				default:
					i++
				}
				if authErr {
					break
				}
			}
			if authErr {
				continue
			}
			// Return RESP2 handshake map encoded as flat array for RESP2 clients.
			rep := ArrayReply([]Reply{
				BulkString("server"), BulkString("midbox-redis"),
				BulkString("version"), BulkString("7.2.0"),
				BulkString("proto"), IntReply(2),
				BulkString("mode"), BulkString("standalone"),
			})
			_ = writeReply(rep, false)
			continue
		}

		// Connection-scoped commands
		switch cmd {
		case "SELECT":
			if inTx {
				break
			}
			if len(args) != 2 {
				_ = writeReply(wrongArgs("select"), false)
				continue
			}
			idx, err := strconv.Atoi(args[1])
			if err != nil || idx < 0 || idx >= s.numDBs {
				_ = writeReply(ErrorReply("ERR DB index is out of range"), false)
				continue
			}
			dbIdx = idx
			_ = writeReply(replyOK, false)
			continue
		case "CLIENT":
			rep := handleClientCmd(args[1:], &clientName)
			_ = writeReply(rep, false)
			continue
		case "INFO":
			_ = writeReply(BulkString(s.buildInfo()), false)
			continue
		case "WATCH":
			if inTx {
				s.errorCount.Add(1)
				_ = writeReply(ErrorReply("ERR WATCH inside MULTI is not allowed"), false)
				continue
			}
			if len(args) < 2 {
				_ = writeReply(wrongArgs("watch"), false)
				continue
			}
			snaps := s.store.watchKeys(dbIdx, args[1:])
			for _, snap := range snaps {
				already := false
				for _, w := range watches {
					if w.db == snap.db && w.key == snap.key {
						already = true
						break
					}
				}
				if !already {
					watches = append(watches, snap)
				}
			}
			_ = writeReply(replyOK, false)
			continue
		case "UNWATCH":
			if inTx {
				break
			}
			watches = watches[:0]
			_ = writeReply(replyOK, false)
			continue
		case "MULTI":
			if inTx {
				_ = writeReply(ErrorReply("ERR MULTI calls can not be nested"), false)
				continue
			}
			inTx = true
			txQueue = txQueue[:0]
			_ = writeReply(replyOK, false)
			continue
		case "DISCARD":
			if !inTx {
				_ = writeReply(ErrorReply("ERR DISCARD without MULTI"), false)
				continue
			}
			inTx = false
			txQueue = txQueue[:0]
			watches = watches[:0]
			_ = writeReply(replyOK, false)
			continue
		case "EXEC":
			if !inTx {
				_ = writeReply(ErrorReply("ERR EXEC without MULTI"), false)
				continue
			}
			inTx = false
			var rep Reply
			rep, dbIdx = s.store.execTransaction(dbIdx, watches, txQueue, true)
			txQueue = txQueue[:0]
			watches = watches[:0]
			_ = writeReply(rep, false)
			continue
		case "SUBSCRIBE":
			if len(args) < 2 {
				_ = writeReply(wrongArgs("subscribe"), true)
				continue
			}
			ensureSub()
			for _, ch := range args[1:] {
				n := s.store.subscribe(sub, ch)
				_ = writeReply(ArrayReply([]Reply{
					BulkString("subscribe"),
					BulkString(ch),
					IntReply(int64(n)),
				}), true)
			}
			continue
		case "UNSUBSCRIBE":
			if sub == nil {
				_ = writeReply(ArrayReply([]Reply{BulkString("unsubscribe"), NullBulk(), IntReply(0)}), true)
				continue
			}
			targets := args[1:]
			if len(targets) == 0 {
				removed, remaining := s.store.unsubscribeAllChannels(sub)
				if len(removed) == 0 {
					_ = writeReply(ArrayReply([]Reply{BulkString("unsubscribe"), NullBulk(), IntReply(int64(remaining))}), true)
				} else {
					for i, ch := range removed {
						_ = writeReply(ArrayReply([]Reply{
							BulkString("unsubscribe"),
							BulkString(ch),
							IntReply(int64(remaining + len(removed) - 1 - i)),
						}), true)
					}
				}
				if remaining == 0 {
					cleanupSub()
				}
			} else {
				var remaining int
				for _, ch := range targets {
					remaining = s.store.unsubscribe(sub, ch)
					_ = writeReply(ArrayReply([]Reply{
						BulkString("unsubscribe"),
						BulkString(ch),
						IntReply(int64(remaining)),
					}), true)
				}
				if remaining == 0 {
					cleanupSub()
				}
			}
			continue
		case "PSUBSCRIBE":
			if len(args) < 2 {
				_ = writeReply(wrongArgs("psubscribe"), true)
				continue
			}
			ensureSub()
			for _, pat := range args[1:] {
				n := s.store.psubscribe(sub, pat)
				_ = writeReply(ArrayReply([]Reply{
					BulkString("psubscribe"),
					BulkString(pat),
					IntReply(int64(n)),
				}), true)
			}
			continue
		case "PUNSUBSCRIBE":
			if sub == nil {
				_ = writeReply(ArrayReply([]Reply{BulkString("punsubscribe"), NullBulk(), IntReply(0)}), true)
				continue
			}
			targets := args[1:]
			if len(targets) == 0 {
				removed, remaining := s.store.punsubscribeAll(sub)
				if len(removed) == 0 {
					_ = writeReply(ArrayReply([]Reply{BulkString("punsubscribe"), NullBulk(), IntReply(int64(remaining))}), true)
				} else {
					for i, pat := range removed {
						_ = writeReply(ArrayReply([]Reply{
							BulkString("punsubscribe"),
							BulkString(pat),
							IntReply(int64(remaining + len(removed) - 1 - i)),
						}), true)
					}
				}
				if remaining == 0 {
					cleanupSub()
				}
			} else {
				var remaining int
				for _, pat := range targets {
					remaining = s.store.punsubscribe(sub, pat)
					_ = writeReply(ArrayReply([]Reply{
						BulkString("punsubscribe"),
						BulkString(pat),
						IntReply(int64(remaining)),
					}), true)
				}
				if remaining == 0 {
					cleanupSub()
				}
			}
			continue
		}

		if inTx {
			cp := make([]string, len(args))
			copy(cp, args)
			txQueue = append(txQueue, cp)
			_ = writeReply(SimpleString("QUEUED"), false)
			continue
		}

		var rep Reply
		if isBlockingCommand(args) {
			var disconnected bool
			rep, disconnected = s.execBlockingOnConn(conn, reader, dbIdx, args)
			if disconnected {
				return
			}
		} else {
			rep = s.store.Execute(dbIdx, args, true)
		}
		if rep.Type == ReplyError {
			s.errorCount.Add(1)
		}
		if err := writeReply(rep, false); err != nil {
			return
		}
	}
}

// execBlockingOnConn runs a blocking command while watching for peer disconnect or service shutdown.
// While the peek goroutine is active, the caller does not touch reader, preserving bufio.Reader safety.
func (s *Service) execBlockingOnConn(conn net.Conn, reader *bufio.Reader, dbIdx int, args []string) (Reply, bool) {
	baseCtx := s.svcCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	waitCtx, cancelWait := context.WithCancel(baseCtx)
	defer cancelWait()

	var peekDone chan struct{}
	var peerClosed atomic.Bool
	if reader.Buffered() == 0 {
		peekDone = make(chan struct{})
		go func() {
			defer close(peekDone)
			_, err := reader.Peek(1)
			if err == nil {
				// Client pipelined another command; keep buffered bytes intact.
				return
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				// Expected wakeup from SetReadDeadline below when blocking command completes.
				return
			}
			peerClosed.Store(true)
			cancelWait()
		}()
	}

	rep := s.store.ExecuteBlocking(waitCtx, dbIdx, args, true)

	if peekDone != nil {
		_ = conn.SetReadDeadline(time.Unix(1, 0))
		<-peekDone
		_ = conn.SetReadDeadline(time.Time{})
	}
	return rep, peerClosed.Load() || baseCtx.Err() != nil
}

func handleClientCmd(args []string, clientName *string) Reply {
	if len(args) == 0 {
		return wrongArgs("client")
	}
	switch strings.ToUpper(args[0]) {
	case "SETNAME":
		if len(args) != 2 {
			return wrongArgs("client|setname")
		}
		*clientName = args[1]
		return replyOK
	case "GETNAME":
		if *clientName == "" {
			return NullBulk()
		}
		return BulkString(*clientName)
	case "ID":
		return IntReply(1)
	case "SETINFO":
		return replyOK
	default:
		return replyOK
	}
}
