package otlp

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/leo/midbox/internal/core"
)

const maxOTLPBodyBytes = 32 << 20 // 32 MiB

type httpHandler struct {
	store       *Store
	selfMonitor bool
	grpcPort    int
	grpcAddr    string
	logger      *core.ServiceLogger
	onOp        func()
	onErr       func()
}

func newHTTPHandler(store *Store, selfMonitor bool, onOp, onErr func()) *httpHandler {
	return &httpHandler{
		store:       store,
		selfMonitor: selfMonitor,
		onOp:        onOp,
		onErr:       onErr,
	}
}

func (h *httpHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "*")

	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	switch r.URL.Path {
	case "/", "/health":
		if r.Method != http.MethodGet {
			h.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		h.handleHealth(w)
	case "/v1/traces":
		if r.Method != http.MethodPost {
			h.writeError(w, http.StatusMethodNotAllowed, "POST required for /v1/traces")
			return
		}
		h.handleTraces(w, r)
	case "/v1/metrics":
		if r.Method != http.MethodPost {
			h.writeError(w, http.StatusMethodNotAllowed, "POST required for /v1/metrics")
			return
		}
		h.handleMetrics(w, r)
	case "/v1/logs":
		if r.Method != http.MethodPost {
			h.writeError(w, http.StatusMethodNotAllowed, "POST required for /v1/logs")
			return
		}
		h.handleLogs(w, r)
	case "/api/v1/write", "/prom/api/v1/write":
		if r.Method != http.MethodPost {
			h.writeError(w, http.StatusMethodNotAllowed, fmt.Sprintf("POST required for %s", r.URL.Path))
			return
		}
		h.handlePromRemoteWrite(w, r)
	case "/loki/api/v1/push":
		if r.Method != http.MethodPost {
			h.writeError(w, http.StatusMethodNotAllowed, "POST required for /loki/api/v1/push")
			return
		}
		h.handleLokiPush(w, r)
	default:
		h.writeError(w, http.StatusNotFound, fmt.Sprintf("unknown endpoint %s", r.URL.Path))
	}
}

func (h *httpHandler) handleHealth(w http.ResponseWriter) {
	spans, traces, metrics, logs := h.store.Counts()
	protocol := "OTLP/HTTP"
	if h.grpcPort > 0 {
		protocol = "OTLP/HTTP + gRPC"
	}
	payload := map[string]any{
		"status":   "ok",
		"service":  "midbox-otlp",
		"protocol": protocol,
		"endpoints": []string{
			"/v1/traces",
			"/v1/metrics",
			"/v1/logs",
			"/api/v1/write",
			"/prom/api/v1/write",
			"/loki/api/v1/push",
		},
		"grpc_port":    h.grpcPort,
		"spans":        spans,
		"traces":       traces,
		"metrics":      metrics,
		"logs":         logs,
		"self_monitor": h.selfMonitor,
	}
	if h.grpcAddr != "" {
		payload["grpc_addr"] = h.grpcAddr
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(payload)
}

func (h *httpHandler) handleTraces(w http.ResponseWriter, r *http.Request) {
	body, isProto, err := readOTLPBody(r)
	if err != nil {
		h.recordIngestErr("traces", http.StatusBadRequest, err)
		h.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var spans []SpanRecord
	if isProto {
		spans, err = decodeTracesProtobuf(body)
	} else {
		spans, err = decodeTracesJSON(body)
	}
	if err != nil {
		h.recordIngestErr("traces", http.StatusBadRequest, err)
		h.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	h.store.AppendSpans(spans)
	h.recordOp()
	writeOTLPOK(w, isProto)
}

func (h *httpHandler) handleMetrics(w http.ResponseWriter, r *http.Request) {
	body, isProto, err := readOTLPBody(r)
	if err != nil {
		h.recordIngestErr("metrics", http.StatusBadRequest, err)
		h.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var metrics []MetricRecord
	if isProto {
		metrics, err = decodeMetricsProtobuf(body)
	} else {
		metrics, err = decodeMetricsJSON(body)
	}
	if err != nil {
		h.recordIngestErr("metrics", http.StatusBadRequest, err)
		h.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	h.store.AppendMetrics(metrics)
	h.recordOp()
	writeOTLPOK(w, isProto)
}

func (h *httpHandler) handleLogs(w http.ResponseWriter, r *http.Request) {
	body, isProto, err := readOTLPBody(r)
	if err != nil {
		h.recordIngestErr("logs", http.StatusBadRequest, err)
		h.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var logs []LogRecord
	if isProto {
		logs, err = decodeLogsProtobuf(body)
	} else {
		logs, err = decodeLogsJSON(body)
	}
	if err != nil {
		h.recordIngestErr("logs", http.StatusBadRequest, err)
		h.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	h.store.AppendLogs(logs)
	h.recordOp()
	writeOTLPOK(w, isProto)
}

func readOTLPBody(r *http.Request) ([]byte, bool, error) {
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	isProto := strings.Contains(ct, "application/x-protobuf") || strings.Contains(ct, "protobuf")

	var reader io.Reader = io.LimitReader(r.Body, maxOTLPBodyBytes+1)
	if strings.Contains(strings.ToLower(r.Header.Get("Content-Encoding")), "gzip") {
		gz, err := gzip.NewReader(reader)
		if err != nil {
			return nil, isProto, fmt.Errorf("invalid gzip body: %w", err)
		}
		defer gz.Close()
		reader = io.LimitReader(gz, maxOTLPBodyBytes+1)
	}

	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, isProto, fmt.Errorf("read request body: %w", err)
	}
	if len(data) > maxOTLPBodyBytes {
		return nil, isProto, fmt.Errorf("request body exceeds %d bytes", maxOTLPBodyBytes)
	}
	return data, isProto, nil
}

func writeOTLPOK(w http.ResponseWriter, isProto bool) {
	if isProto {
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("{}"))
}

func (h *httpHandler) writeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": msg})
}

func (h *httpHandler) recordOp() {
	if h.onOp != nil {
		h.onOp()
	}
}

func (h *httpHandler) recordErr() {
	if h.onErr != nil {
		h.onErr()
	}
}

func (h *httpHandler) recordIngestErr(signal string, status int, err error) {
	h.recordErr()
	if h.logger.Active() {
		errMsg := ""
		if err != nil {
			errMsg = err.Error()
		}
		h.logger.WarnLimited("ingest.error", fmt.Sprintf("OTLP %s ingest failed (status %d): %s", signal, status, errMsg), map[string]any{
			"signal": signal,
			"status": status,
			"err":    errMsg,
		})
	}
}
