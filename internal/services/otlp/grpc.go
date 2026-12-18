package otlp

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"

	"github.com/leo/midbox/internal/core"
)

const (
	// DefaultGRPCPort is the standard OpenTelemetry OTLP/gRPC port.
	DefaultGRPCPort = 4317

	grpcPathTraces  = "/opentelemetry.proto.collector.trace.v1.TraceService/Export"
	grpcPathMetrics = "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export"
	grpcPathLogs    = "/opentelemetry.proto.collector.logs.v1.LogsService/Export"

	grpcFrameHeaderLen = 5
	grpcPortScanLimit  = 64

	grpcStatusOK                = 0
	grpcStatusInvalidArgument   = 3
	grpcStatusResourceExhausted = 8
	grpcStatusUnimplemented     = 12
	grpcStatusInternal          = 13
)

// emptyGRPCFrame is a valid uncompressed length-prefixed frame carrying an empty
// protobuf Export*ServiceResponse message (5 zero bytes: flag=0, length=0).
var emptyGRPCFrame = []byte{0, 0, 0, 0, 0}

type grpcHandler struct {
	store  *Store
	logger *core.ServiceLogger
	onOp   func()
	onErr  func()
}

func newGRPCHandler(store *Store, logger *core.ServiceLogger, onOp, onErr func()) *grpcHandler {
	return &grpcHandler{
		store:  store,
		logger: logger,
		onOp:   onOp,
		onErr:  onErr,
	}
}

func (h *grpcHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required for OTLP/gRPC", http.StatusMethodNotAllowed)
		return
	}
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if !strings.HasPrefix(ct, "application/grpc") {
		http.Error(w, "Content-Type must be application/grpc", http.StatusUnsupportedMediaType)
		return
	}

	var signal string
	switch r.URL.Path {
	case grpcPathTraces:
		signal = "traces"
	case grpcPathMetrics:
		signal = "metrics"
	case grpcPathLogs:
		signal = "logs"
	default:
		h.writeGRPCError(w, grpcStatusUnimplemented, fmt.Sprintf("unknown gRPC method %s", r.URL.Path))
		return
	}

	payload, statusCode, err := readGRPCFrame(r)
	if err != nil {
		h.recordIngestErr(signal, statusCode, err)
		h.writeGRPCError(w, statusCode, err.Error())
		return
	}

	switch signal {
	case "traces":
		spans, err := decodeTracesProtobuf(payload)
		if err != nil {
			h.recordIngestErr(signal, grpcStatusInvalidArgument, err)
			h.writeGRPCError(w, grpcStatusInvalidArgument, err.Error())
			return
		}
		h.store.AppendSpans(spans)
	case "metrics":
		metrics, err := decodeMetricsProtobuf(payload)
		if err != nil {
			h.recordIngestErr(signal, grpcStatusInvalidArgument, err)
			h.writeGRPCError(w, grpcStatusInvalidArgument, err.Error())
			return
		}
		h.store.AppendMetrics(metrics)
	case "logs":
		logs, err := decodeLogsProtobuf(payload)
		if err != nil {
			h.recordIngestErr(signal, grpcStatusInvalidArgument, err)
			h.writeGRPCError(w, grpcStatusInvalidArgument, err.Error())
			return
		}
		h.store.AppendLogs(logs)
	}

	if h.onOp != nil {
		h.onOp()
	}
	writeGRPCOK(w)
}

func readGRPCFrame(r *http.Request) ([]byte, int, error) {
	limited := io.LimitReader(r.Body, int64(maxOTLPBodyBytes)+grpcFrameHeaderLen+1)
	raw, err := io.ReadAll(limited)
	if err != nil {
		return nil, grpcStatusInternal, fmt.Errorf("read gRPC frame: %w", err)
	}
	if len(raw) < grpcFrameHeaderLen {
		return nil, grpcStatusInvalidArgument, fmt.Errorf("truncated gRPC frame header (%d bytes)", len(raw))
	}

	compressed := raw[0]
	msgLen := binary.BigEndian.Uint32(raw[1:5])
	if msgLen > uint32(maxOTLPBodyBytes) {
		return nil, grpcStatusResourceExhausted, fmt.Errorf("gRPC message length %d exceeds limit %d", msgLen, maxOTLPBodyBytes)
	}

	expectedTotal := grpcFrameHeaderLen + int(msgLen)
	if len(raw) < expectedTotal {
		return nil, grpcStatusInvalidArgument, fmt.Errorf("truncated gRPC message: got %d bytes, expected %d", len(raw)-grpcFrameHeaderLen, msgLen)
	}
	if len(raw) > expectedTotal {
		return nil, grpcStatusInvalidArgument, fmt.Errorf("unexpected trailing bytes after unary gRPC message")
	}

	payload := raw[grpcFrameHeaderLen:expectedTotal]
	switch compressed {
	case 0:
		return payload, grpcStatusOK, nil
	case 1:
		enc := strings.ToLower(strings.TrimSpace(r.Header.Get("Grpc-Encoding")))
		switch enc {
		case "gzip":
			gz, err := gzip.NewReader(bytes.NewReader(payload))
			if err != nil {
				return nil, grpcStatusInvalidArgument, fmt.Errorf("invalid gzip gRPC payload: %w", err)
			}
			defer gz.Close()
			out, err := io.ReadAll(io.LimitReader(gz, int64(maxOTLPBodyBytes)+1))
			if err != nil {
				return nil, grpcStatusInvalidArgument, fmt.Errorf("decompress gzip gRPC payload: %w", err)
			}
			if len(out) > maxOTLPBodyBytes {
				return nil, grpcStatusResourceExhausted, fmt.Errorf("decompressed gRPC message exceeds %d bytes", maxOTLPBodyBytes)
			}
			return out, grpcStatusOK, nil
		case "", "identity":
			return nil, grpcStatusInvalidArgument, fmt.Errorf("gRPC compressed flag set without compression grpc-encoding")
		default:
			return nil, grpcStatusUnimplemented, fmt.Errorf("unsupported grpc-encoding %q", enc)
		}
	default:
		return nil, grpcStatusInternal, fmt.Errorf("invalid gRPC compression flag %d", compressed)
	}
}

func writeGRPCOK(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/grpc")
	w.Header().Set("Grpc-Accept-Encoding", "gzip, identity")
	w.Header().Add("Trailer", "Grpc-Status")
	w.Header().Add("Trailer", "Grpc-Message")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(emptyGRPCFrame)
	w.Header().Set("Grpc-Status", "0")
}

func (h *grpcHandler) writeGRPCError(w http.ResponseWriter, code int, msg string) {
	// Trailers-Only gRPC error response: initial HEADERS with END_STREAM.
	w.Header().Set("Content-Type", "application/grpc")
	w.Header().Set("Grpc-Accept-Encoding", "gzip, identity")
	w.Header().Set("Grpc-Status", strconv.Itoa(code))
	if msg != "" {
		w.Header().Set("Grpc-Message", encodeGRPCMessage(msg))
	}
	w.WriteHeader(http.StatusOK)
}

func (h *grpcHandler) recordIngestErr(signal string, grpcCode int, err error) {
	if h.onErr != nil {
		h.onErr()
	}
	if h.logger.Active() {
		errMsg := ""
		if err != nil {
			errMsg = err.Error()
		}
		h.logger.WarnLimited("grpc.ingest.error", fmt.Sprintf("OTLP/gRPC %s ingest failed (grpc-status %d): %s", signal, grpcCode, errMsg), map[string]any{
			"signal":      signal,
			"grpc_status": grpcCode,
			"err":         errMsg,
		})
	}
}

// encodeGRPCMessage percent-encodes bytes outside printable ASCII (0x20-0x7E) and '%'
// per the gRPC over HTTP/2 specification.
func encodeGRPCMessage(msg string) string {
	if msg == "" {
		return ""
	}
	var sb strings.Builder
	sb.Grow(len(msg))
	for i := 0; i < len(msg); i++ {
		c := msg[i]
		if c >= 0x20 && c <= 0x7e && c != '%' {
			sb.WriteByte(c)
		} else {
			fmt.Fprintf(&sb, "%%%02X", c)
		}
	}
	return sb.String()
}

// listenGRPC binds the OTLP/gRPC listener. When preferredPort is DefaultGRPCPort (4317)
// and that port is already occupied (or matches httpPort), it scans upward to avoid
// blocking multi-project MidBox setups or host collectors; custom explicit ports bind strictly.
func listenGRPC(host string, preferredPort, httpPort int, logger *core.ServiceLogger) (net.Listener, int, error) {
	if host == "" {
		host = "127.0.0.1"
	}
	tryListen := func(p int) (net.Listener, error) {
		return net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(p)))
	}

	if preferredPort != httpPort {
		if ln, err := tryListen(preferredPort); err == nil {
			return ln, preferredPort, nil
		} else if preferredPort != DefaultGRPCPort {
			return nil, 0, fmt.Errorf("listen grpc %s:%d: %w", host, preferredPort, err)
		}
	} else if preferredPort != DefaultGRPCPort {
		return nil, 0, fmt.Errorf("grpc_port %d conflicts with OTLP HTTP port", preferredPort)
	}

	var lastErr error
	for step := 1; step <= grpcPortScanLimit; step++ {
		candidate := preferredPort + step
		if candidate > 65535 {
			break
		}
		if candidate == httpPort {
			continue
		}
		ln, err := tryListen(candidate)
		if err == nil {
			if logger.Active() {
				logger.Warn("grpc.port_fallback", fmt.Sprintf("OTLP/gRPC default port %d occupied; bound %s:%d instead", preferredPort, host, candidate), map[string]any{
					"preferred_port": preferredPort,
					"bound_port":     candidate,
				})
			}
			return ln, candidate, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no available port near %d", preferredPort)
	}
	return nil, 0, fmt.Errorf("listen grpc %s:%d: %w", host, preferredPort, lastErr)
}
