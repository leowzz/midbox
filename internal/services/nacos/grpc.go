package nacos

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/leo/midbox/internal/core"
)

const grpcPortScanLimit = 64

type grpcClientConn struct {
	id          string
	mu          sync.Mutex
	w           http.ResponseWriter
	flusher     http.Flusher
	closed      bool
	watchedCfgs map[ConfigKey]struct{}
	watchedSvcs map[ServiceKey]string
	fuzzyCfgs   map[string]struct{}
	fuzzySvcs   map[string]string // pattern -> namespace
	pushSeq     atomic.Int64
}

func (c *grpcClientConn) sendPayload(p grpcPayload) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.w == nil {
		return io.ErrClosedPipe
	}
	raw := encodeGRPCPayload(p)
	if _, err := c.w.Write(frameGRPCMessage(raw)); err != nil {
		return err
	}
	if c.flusher != nil {
		c.flusher.Flush()
	}
	return nil
}

type grpcHandler struct {
	store  *Store
	logger *core.ServiceLogger
	onOp   func()
	onErr  func()

	mu       sync.RWMutex
	conns    map[string]*grpcClientConn
	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

func newGRPCHandler(store *Store, logger *core.ServiceLogger, onOp, onErr func()) *grpcHandler {
	h := &grpcHandler{
		store:  store,
		logger: logger,
		onOp:   onOp,
		onErr:  onErr,
		conns:  make(map[string]*grpcClientConn),
		stopCh: make(chan struct{}),
	}
	h.wg.Add(2)
	go h.configPushLoop()
	go h.namingPushLoop()
	return h
}

func (h *grpcHandler) Close() {
	h.stopOnce.Do(func() {
		close(h.stopCh)
	})
	h.wg.Wait()
}

func (h *grpcHandler) ActiveConnections() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.conns)
}

func (h *grpcHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required for Nacos gRPC", http.StatusMethodNotAllowed)
		return
	}
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if !strings.HasPrefix(ct, "application/grpc") {
		http.Error(w, "Content-Type must be application/grpc", http.StatusUnsupportedMediaType)
		return
	}

	switch r.URL.Path {
	case grpcPathUnary:
		h.handleUnary(w, r)
	case grpcPathBiStream:
		h.handleBiStream(w, r)
	default:
		writeGRPCError(w, grpcStatusUnimplemented, "unknown Nacos gRPC method "+r.URL.Path)
	}
}

func (h *grpcHandler) handleUnary(w http.ResponseWriter, r *http.Request) {
	if h.onOp != nil {
		h.onOp()
	}
	raw, err := readNextGRPCFrame(r.Body, r.Header.Get("Grpc-Encoding"))
	if err != nil {
		if h.onErr != nil {
			h.onErr()
		}
		writeGRPCError(w, grpcStatusInvalidArgument, err.Error())
		return
	}
	reqPayload, err := decodeGRPCPayload(raw)
	if err != nil {
		if h.onErr != nil {
			h.onErr()
		}
		writeGRPCError(w, grpcStatusInvalidArgument, err.Error())
		return
	}

	respPayload := h.dispatchRequest(reqPayload, clientIP(r))
	encoded := encodeGRPCPayload(respPayload)

	w.Header().Set("Content-Type", "application/grpc")
	w.Header().Set("Grpc-Accept-Encoding", "gzip, identity")
	w.Header().Add("Trailer", "Grpc-Status")
	w.Header().Add("Trailer", "Grpc-Message")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(frameGRPCMessage(encoded))
	w.Header().Set("Grpc-Status", "0")
}

func (h *grpcHandler) handleBiStream(w http.ResponseWriter, r *http.Request) {
	flusher, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "application/grpc")
	w.Header().Set("Grpc-Accept-Encoding", "gzip, identity")
	w.Header().Add("Trailer", "Grpc-Status")
	w.Header().Add("Trailer", "Grpc-Message")
	w.WriteHeader(http.StatusOK)
	if flusher != nil {
		flusher.Flush()
	}

	enc := r.Header.Get("Grpc-Encoding")
	var boundConnID string
	defer func() {
		if boundConnID != "" {
			h.detachBiStream(boundConnID)
		}
		w.Header().Set("Grpc-Status", "0")
	}()

	for {
		raw, err := readNextGRPCFrame(r.Body, enc)
		if err != nil {
			if errors.Is(err, io.EOF) || r.Context().Err() != nil {
				return
			}
			return
		}
		payload, err := decodeGRPCPayload(raw)
		if err != nil {
			continue
		}
		switch payload.Metadata.Type {
		case "ConnectionSetupRequest":
			connID := extractConnID(payload)
			if connID == "" {
				connID = newConnID()
			}
			boundConnID = connID
			h.attachBiStream(connID, w, flusher)
			h.sendSetupAckIfRequested(h.ensureConn(connID), payload)
		case "ClientDetectionResponse", "ConfigChangeNotifyResponse", "NotifySubscriberResponse",
			"SetupAckResponse", "ConfigFuzzyWatchSyncResponse", "ConfigFuzzyWatchChangeNotifyResponse",
			"NamingFuzzyWatchSyncResponse", "NamingFuzzyWatchChangeNotifyResponse":
			// Client acks for server-initiated pushes.
		default:
			if connID := extractConnID(payload); connID != "" && boundConnID == "" {
				boundConnID = connID
				h.attachBiStream(connID, w, flusher)
			}
		}
	}
}

func (h *grpcHandler) ensureConn(connID string) *grpcClientConn {
	if connID == "" {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	c, ok := h.conns[connID]
	if !ok {
		c = &grpcClientConn{
			id:          connID,
			watchedCfgs: make(map[ConfigKey]struct{}),
			watchedSvcs: make(map[ServiceKey]string),
			fuzzyCfgs:   make(map[string]struct{}),
			fuzzySvcs:   make(map[string]string),
		}
		h.conns[connID] = c
	}
	return c
}

func (h *grpcHandler) attachBiStream(connID string, w http.ResponseWriter, flusher http.Flusher) {
	c := h.ensureConn(connID)
	c.mu.Lock()
	c.w = w
	c.flusher = flusher
	c.closed = false
	c.mu.Unlock()
}

func (h *grpcHandler) detachBiStream(connID string) {
	h.mu.Lock()
	c, ok := h.conns[connID]
	if ok {
		delete(h.conns, connID)
	}
	h.mu.Unlock()
	if ok {
		c.mu.Lock()
		c.closed = true
		c.w = nil
		c.flusher = nil
		c.mu.Unlock()
	}
	h.store.DeregisterConnectionInstances(connID)
}

func (h *grpcHandler) configPushLoop() {
	defer h.wg.Done()
	subID, ch := h.store.SubscribeConfigEvents()
	defer h.store.UnsubscribeConfigEvents(subID)

	for {
		select {
		case <-h.stopCh:
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			key := ConfigKey{Tenant: ev.Tenant, Group: ev.Group, DataID: ev.DataID}
			h.mu.RLock()
			targets := make([]*grpcClientConn, 0, len(h.conns))
			for _, c := range h.conns {
				targets = append(targets, c)
			}
			h.mu.RUnlock()

			for _, c := range targets {
				c.mu.Lock()
				_, interested := c.watchedCfgs[key]
				c.mu.Unlock()
				if !interested {
					continue
				}
				seq := c.pushSeq.Add(1)
				bodyBytes, _ := json.Marshal(map[string]any{
					"requestId": fmt.Sprintf("cfg-push-%d", seq),
					"dataId":    ev.DataID,
					"group":     ev.Group,
					"tenant":    ev.Tenant,
					"module":    "config",
				})
				_ = c.sendPayload(grpcPayload{
					Metadata: grpcMetadata{
						Type:    "ConfigChangeNotifyRequest",
						Headers: map[string]string{},
					},
					Body: bodyBytes,
				})
			}
			h.pushConfigFuzzyEvent(targets, ev)
		}
	}
}

func (h *grpcHandler) namingPushLoop() {
	defer h.wg.Done()
	subID, ch := h.store.SubscribeNamingEvents()
	defer h.store.UnsubscribeNamingEvents(subID)

	for {
		select {
		case <-h.stopCh:
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			h.mu.RLock()
			targets := make([]*grpcClientConn, 0, len(h.conns))
			for _, c := range h.conns {
				targets = append(targets, c)
			}
			h.mu.RUnlock()

			for _, c := range targets {
				c.mu.Lock()
				clusters, interested := c.watchedSvcs[ev.Key]
				c.mu.Unlock()
				if !interested {
					continue
				}
				info := ev.ServiceInfo
				if clusters != "" {
					info = h.store.QueryServiceInfo(ev.Key.NamespaceID, ev.Key.GroupName, ev.Key.ServiceName, clusters, false)
				}
				seq := c.pushSeq.Add(1)
				bodyBytes, _ := json.Marshal(map[string]any{
					"requestId":   fmt.Sprintf("ns-push-%d", seq),
					"namespace":   ev.Key.NamespaceID,
					"groupName":   ev.Key.GroupName,
					"serviceName": ev.Key.ServiceName,
					"serviceInfo": info,
					"module":      "naming",
				})
				_ = c.sendPayload(grpcPayload{
					Metadata: grpcMetadata{
						Type:    "NotifySubscriberRequest",
						Headers: map[string]string{},
					},
					Body: bodyBytes,
				})
			}
			h.pushNamingFuzzyEvent(targets, ev)
		}
	}
}

func extractConnID(p grpcPayload) string {
	for _, k := range []string{"connectionId", "ConnectionId", "connection_id"} {
		if v := strings.TrimSpace(p.Metadata.Headers[k]); v != "" {
			return v
		}
	}
	if len(p.Body) > 0 {
		var m map[string]any
		if json.Unmarshal(p.Body, &m) == nil {
			if v := strings.TrimSpace(jsonStr(m, "connectionId")); v != "" {
				return v
			}
		}
	}
	return ""
}

func newConnID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "midbox-nacos-" + hex.EncodeToString(b[:])
}

// listenGRPC binds the Nacos 2.x gRPC listener.
// When grpcPortOpt == 0 (auto), it tries httpPort + 1000 (standard Nacos 2.x offset, e.g. 8848 -> 9848),
// falling back gracefully if that port is out of range or occupied.
// When grpcPortOpt > 0, it binds that exact port strictly.
func listenGRPC(host string, grpcPortOpt, httpPort int, logger *core.ServiceLogger) (net.Listener, int, error) {
	if host == "" {
		host = "127.0.0.1"
	}
	tryListen := func(p int) (net.Listener, error) {
		return net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(p)))
	}

	if grpcPortOpt > 0 {
		if grpcPortOpt == httpPort {
			return nil, 0, fmt.Errorf("grpc_port %d conflicts with Nacos HTTP port", grpcPortOpt)
		}
		ln, err := tryListen(grpcPortOpt)
		if err != nil {
			return nil, 0, fmt.Errorf("listen nacos grpc %s:%d: %w", host, grpcPortOpt, err)
		}
		return ln, grpcPortOpt, nil
	}

	preferred := httpPort + DefaultGRPCOffset
	if preferred > 65535 {
		preferred = httpPort - DefaultGRPCOffset
	}
	if preferred > 0 && preferred != httpPort {
		if ln, err := tryListen(preferred); err == nil {
			return ln, preferred, nil
		}
	}

	for step := 1; step <= grpcPortScanLimit; step++ {
		cand := preferred + step
		if cand > 65535 || cand <= 0 || cand == httpPort {
			continue
		}
		if ln, err := tryListen(cand); err == nil {
			if logger.Active() {
				logger.Warn("grpc.port_fallback", fmt.Sprintf("Nacos gRPC preferred port %d occupied; bound %s:%d instead", preferred, host, cand), map[string]any{
					"preferred_port": preferred,
					"bound_port":     cand,
				})
			}
			return ln, cand, nil
		}
	}
	ln, err := tryListen(0)
	if err != nil {
		return nil, 0, fmt.Errorf("listen nacos grpc auto: %w", err)
	}
	bound := 0
	if ta, ok := ln.Addr().(*net.TCPAddr); ok {
		bound = ta.Port
	}
	return ln, bound, nil
}
