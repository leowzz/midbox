package nats

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

const (
	serverVersion      = "2.10.0-midbox"
	serverName         = "midbox-nats"
	hdrLinePrefix      = "NATS/1.0"
	noRespondersHeader = "NATS/1.0 503\r\n\r\n"
)

var (
	crlfBytes = []byte("\r\n")
	okBytes   = []byte("+OK\r\n")
	pingBytes = []byte("PING\r\n")
	pongBytes = []byte("PONG\r\n")
)

// ServerInfo is the JSON payload sent in the initial NATS INFO greeting.
type ServerInfo struct {
	ServerID     string `json:"server_id"`
	ServerName   string `json:"server_name"`
	Version      string `json:"version"`
	Proto        int    `json:"proto"`
	Headers      bool   `json:"headers"`
	JetStream    bool   `json:"jetstream,omitempty"`
	MaxPayload   int64  `json:"max_payload"`
	AuthRequired bool   `json:"auth_required"`
	TLSAvailable bool   `json:"tls_available,omitempty"`
	ClientID     uint64 `json:"client_id"`
	ClientIP     string `json:"client_ip"`
	Host         string `json:"host,omitempty"`
	Port         int    `json:"port"`
}

// ConnectOpts holds the JSON options parsed from a client CONNECT command.
type ConnectOpts struct {
	Verbose      *bool  `json:"verbose,omitempty"`
	Pedantic     bool   `json:"pedantic,omitempty"`
	Headers      bool   `json:"headers,omitempty"`
	NoResponders bool   `json:"no_responders,omitempty"`
	Echo         *bool  `json:"echo,omitempty"`
	AuthToken    string `json:"auth_token,omitempty"`
	User         string `json:"user,omitempty"`
	Pass         string `json:"pass,omitempty"`
	Name         string `json:"name,omitempty"`
	Lang         string `json:"lang,omitempty"`
	Version      string `json:"version,omitempty"`
	Protocol     int    `json:"protocol,omitempty"`
}

// FormatInfoLine encodes INFO {...}\r\n.
func FormatInfoLine(info ServerInfo) ([]byte, error) {
	raw, err := json.Marshal(info)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(raw)+7)
	out = append(out, "INFO "...)
	out = append(out, raw...)
	out = append(out, '\r', '\n')
	return out, nil
}

// FormatErrLine encodes -ERR '<msg>'\r\n.
func FormatErrLine(msg string) []byte {
	out := make([]byte, 0, len(msg)+9)
	out = append(out, "-ERR '"...)
	out = append(out, msg...)
	out = append(out, '\'', '\r', '\n')
	return out
}

// FormatMSG encodes a wire MSG frame:
// MSG <subject> <sid> [reply-to] <#bytes>\r\n<payload>\r\n
func FormatMSG(subject, sid, replyTo string, payload []byte) []byte {
	size := len(subject) + len(sid) + len(replyTo) + len(payload) + 32
	buf := make([]byte, 0, size)
	buf = append(buf, "MSG "...)
	buf = append(buf, subject...)
	buf = append(buf, ' ')
	buf = append(buf, sid...)
	buf = append(buf, ' ')
	if replyTo != "" {
		buf = append(buf, replyTo...)
		buf = append(buf, ' ')
	}
	buf = strconv.AppendInt(buf, int64(len(payload)), 10)
	buf = append(buf, '\r', '\n')
	buf = append(buf, payload...)
	buf = append(buf, '\r', '\n')
	return buf
}

// FormatHMSG encodes a wire HMSG frame:
// HMSG <subject> <sid> [reply-to] <#header-bytes> <#total-bytes>\r\n<headers><payload>\r\n
func FormatHMSG(subject, sid, replyTo string, rawHeaders, payload []byte) []byte {
	hdrLen := len(rawHeaders)
	totalLen := hdrLen + len(payload)
	size := len(subject) + len(sid) + len(replyTo) + totalLen + 48
	buf := make([]byte, 0, size)
	buf = append(buf, "HMSG "...)
	buf = append(buf, subject...)
	buf = append(buf, ' ')
	buf = append(buf, sid...)
	buf = append(buf, ' ')
	if replyTo != "" {
		buf = append(buf, replyTo...)
		buf = append(buf, ' ')
	}
	buf = strconv.AppendInt(buf, int64(hdrLen), 10)
	buf = append(buf, ' ')
	buf = strconv.AppendInt(buf, int64(totalLen), 10)
	buf = append(buf, '\r', '\n')
	buf = append(buf, rawHeaders...)
	buf = append(buf, payload...)
	buf = append(buf, '\r', '\n')
	return buf
}

// FormatNoRespondersHMSG encodes the exact 503 No Responders HMSG frame:
// HMSG <reply-to> <sid> 16 16\r\nNATS/1.0 503\r\n\r\n
func FormatNoRespondersHMSG(replyTo, sid string) []byte {
	return FormatHMSG(replyTo, sid, "", []byte(noRespondersHeader), nil)
}

// BuildHeaderBlock formats a map of headers into a valid NATS/1.0 header block.
// Returns nil if headers is empty and status is empty.
func BuildHeaderBlock(headers map[string]string, status string) []byte {
	if len(headers) == 0 && status == "" {
		return nil
	}
	var sb strings.Builder
	sb.WriteString(hdrLinePrefix)
	if status != "" {
		sb.WriteByte(' ')
		sb.WriteString(strings.TrimSpace(status))
	}
	sb.WriteString("\r\n")

	if len(headers) > 0 {
		keys := make([]string, 0, len(headers))
		for k := range headers {
			if strings.TrimSpace(k) != "" {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			cleanKey := strings.NewReplacer("\r", "", "\n", "", ":", "").Replace(strings.TrimSpace(k))
			cleanVal := strings.NewReplacer("\r", "", "\n", "").Replace(headers[k])
			if cleanKey == "" {
				continue
			}
			sb.WriteString(cleanKey)
			sb.WriteString(": ")
			sb.WriteString(cleanVal)
			sb.WriteString("\r\n")
		}
	}
	sb.WriteString("\r\n")
	return []byte(sb.String())
}

// ParseHeaderBlock parses a raw NATS/1.0 header block into optional status line and key-value headers.
func ParseHeaderBlock(raw []byte) (status string, headers map[string]string, err error) {
	if len(raw) == 0 {
		return "", nil, nil
	}
	if !bytes.HasPrefix(raw, []byte(hdrLinePrefix)) || !bytes.HasSuffix(raw, []byte("\r\n\r\n")) {
		return "", nil, fmt.Errorf("nats: invalid header block")
	}
	if len(raw) > len(hdrLinePrefix) {
		next := raw[len(hdrLinePrefix)]
		if next != '\r' && next != ' ' {
			return "", nil, fmt.Errorf("nats: invalid header version line")
		}
	}
	lines := strings.Split(string(raw), "\r\n")
	if len(lines) == 0 {
		return "", nil, fmt.Errorf("nats: empty header block")
	}
	first := strings.TrimSpace(lines[0])
	if len(first) > len(hdrLinePrefix) {
		status = strings.TrimSpace(first[len(hdrLinePrefix):])
	}
	for _, line := range lines[1:] {
		if line == "" {
			break
		}
		idx := strings.IndexByte(line, ':')
		if idx <= 0 {
			continue
		}
		k := strings.TrimSpace(line[:idx])
		v := strings.TrimSpace(line[idx+1:])
		if k == "" {
			continue
		}
		if headers == nil {
			headers = make(map[string]string)
		}
		if prev, exists := headers[k]; exists && prev != "" {
			headers[k] = prev + ", " + v
		} else {
			headers[k] = v
		}
	}
	return status, headers, nil
}
