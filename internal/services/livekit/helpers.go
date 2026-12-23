package livekit

import (
	"fmt"
	"net"
	"strconv"
	"strings"
)

func connectHost(host string) string {
	h := strings.TrimSpace(host)
	if h == "" || h == "0.0.0.0" || h == "::" {
		return "127.0.0.1"
	}
	return h
}

func normalizeLogLevel(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug", "info", "warn", "error":
		return strings.ToLower(strings.TrimSpace(raw))
	default:
		return defaultLKLogLevel
	}
}

const secondaryPortScanLimit = 64

func resolveSecondaryTCPPort(host string, requested, httpPort int, explicit bool) (int, error) {
	if requested < 0 || requested > 65535 {
		return 0, fmt.Errorf("invalid rtc_tcp_port %d (must be 0..65535)", requested)
	}
	if requested == 0 {
		return 0, nil
	}
	if requested != httpPort && isTCPPortAvailable(host, requested) {
		return requested, nil
	}
	if explicit {
		if requested == httpPort {
			return 0, fmt.Errorf("rtc_tcp_port %d conflicts with LiveKit HTTP port", requested)
		}
		return 0, fmt.Errorf("rtc_tcp_port %d is already in use", requested)
	}
	for step := 1; step <= secondaryPortScanLimit; step++ {
		cand := requested + step
		if cand > 65535 {
			break
		}
		if cand == httpPort {
			continue
		}
		if isTCPPortAvailable(host, cand) {
			return cand, nil
		}
	}
	return allocFreeTCPPort(host)
}

func resolveSecondaryUDPPort(host string, requested int, explicit bool) (int, error) {
	if requested < 0 || requested > 65535 {
		return 0, fmt.Errorf("invalid rtc_udp_port %d (must be 0..65535)", requested)
	}
	if requested == 0 {
		return 0, nil
	}
	if isUDPPortAvailable(host, requested) {
		return requested, nil
	}
	if explicit {
		return 0, fmt.Errorf("rtc_udp_port %d is already in use", requested)
	}
	for step := 1; step <= secondaryPortScanLimit; step++ {
		cand := requested + step
		if cand > 65535 {
			break
		}
		if isUDPPortAvailable(host, cand) {
			return cand, nil
		}
	}
	return allocFreeUDPPort(host)
}

func isTCPPortAvailable(host string, port int) bool {
	ln, err := net.Listen("tcp", net.JoinHostPort(connectHost(host), strconv.Itoa(port)))
	if err != nil {
		return false
	}
	_ = ln.Close()
	return true
}

func allocFreeTCPPort(host string) (int, error) {
	ln, err := net.Listen("tcp", net.JoinHostPort(connectHost(host), "0"))
	if err != nil {
		return 0, fmt.Errorf("allocate free rtc_tcp_port: %w", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port, nil
}

func isUDPPortAvailable(host string, port int) bool {
	pc, err := net.ListenPacket("udp", net.JoinHostPort(connectHost(host), strconv.Itoa(port)))
	if err != nil {
		return false
	}
	_ = pc.Close()
	return true
}

func allocFreeUDPPort(host string) (int, error) {
	pc, err := net.ListenPacket("udp", net.JoinHostPort(connectHost(host), "0"))
	if err != nil {
		return 0, fmt.Errorf("allocate free rtc_udp_port: %w", err)
	}
	port := pc.LocalAddr().(*net.UDPAddr).Port
	_ = pc.Close()
	return port, nil
}

func optString(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func optBool(m map[string]any, key string, def bool) bool {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	switch x := v.(type) {
	case bool:
		return x
	case string:
		b, err := strconv.ParseBool(strings.TrimSpace(x))
		if err == nil {
			return b
		}
	}
	return def
}

func optIntExplicit(m map[string]any, key string, def int) (int, bool) {
	if m == nil {
		return def, false
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def, false
	}
	switch x := v.(type) {
	case int:
		return x, true
	case int64:
		return int(x), true
	case float64:
		return int(x), true
	case string:
		if strings.TrimSpace(x) == "" {
			return def, false
		}
		if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil {
			return n, true
		}
	}
	return def, false
}
