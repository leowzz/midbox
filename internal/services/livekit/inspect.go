package livekit

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/leo/midbox/internal/core"
	lkRuntime "github.com/leo/midbox/internal/runtime"
)

var (
	_ core.Inspector        = (*Service)(nil)
	_ core.OfflineInspector = (*Service)(nil)
)

// InspectOffline serves read-only runtime and configuration metadata while LiveKit is stopped.
func (s *Service) InspectOffline(_ context.Context, _ string, opts map[string]any, action string, _ map[string]any) (any, error) {
	switch strings.ToLower(strings.TrimSpace(action)) {
	case "runtime.status":
		return s.inspectRuntimeStatus(opts)
	case "overview":
		return s.inspectOfflineOverview(opts)
	default:
		return nil, fmt.Errorf("action %q requires livekit to be running", action)
	}
}

func (s *Service) inspectOfflineOverview(opts map[string]any) (any, error) {
	rtInfo, err := s.inspectRuntimeStatus(opts)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"running":        false,
		"version":        optString(opts, "version", defaultLKVersion),
		"api_key":        optString(opts, "api_key", defaultLKAPIKey),
		"api_secret":     optString(opts, "api_secret", defaultLKAPISecret),
		"node_ip":        optString(opts, "node_ip", defaultLKNodeIP),
		"rtc_tcp_port":   optIntVal(opts, "rtc_tcp_port", defaultLKTCPPort),
		"rtc_udp_port":   optIntVal(opts, "rtc_udp_port", defaultLKUDPPort),
		"rtc_force_tcp":  optBool(opts, "rtc_force_tcp", false),
		"runtime_status": rtInfo,
	}, nil
}

func (s *Service) inspectRuntimeStatus(opts map[string]any) (any, error) {
	s.mu.RLock()
	rtMgr := s.runtimeMgr
	resolved := s.resolved
	curVer := s.version
	s.mu.RUnlock()

	if rtMgr == nil {
		rtMgr = lkRuntime.NewManager(lkRuntime.DefaultCacheDir())
	}
	targetVer := optString(opts, "version", curVer)
	if targetVer == "" {
		targetVer = defaultLKVersion
	}

	if resolved == nil {
		if st, err := rtMgr.Status(lkRuntime.EngineLiveKit, targetVer); err == nil {
			resolved = st
		}
	}
	installed, _ := rtMgr.ListInstalled(lkRuntime.EngineLiveKit)
	if installed == nil {
		installed = []lkRuntime.Resolved{}
	}
	return map[string]any{
		"engine":             lkRuntime.EngineLiveKit,
		"version":            targetVer,
		"resolved":           resolved,
		"installed":          installed,
		"supported_versions": lkRuntime.SupportedVersions(lkRuntime.EngineLiveKit),
		"cache_dir":          rtMgr.CacheDir(),
	}, nil
}

// Inspect executes LiveKit RoomService & JWT inspection actions against the running server.
func (s *Service) Inspect(ctx context.Context, action string, params map[string]any) (any, error) {
	if params == nil {
		params = map[string]any{}
	}
	s.totalOps.Add(1)

	switch strings.ToLower(strings.TrimSpace(action)) {
	case "overview":
		return s.inspectOverview(ctx)
	case "runtime.status":
		return s.inspectRuntimeStatus(s.opts.Options)
	case "rooms":
		return s.inspectRooms(ctx, params)
	case "room.create":
		return s.inspectCreateRoom(ctx, params)
	case "room.delete":
		return s.inspectDeleteRoom(ctx, params)
	case "participants":
		return s.inspectParticipants(ctx, params)
	case "participant.remove":
		return s.inspectRemoveParticipant(ctx, params)
	case "token.mint":
		return s.inspectMintToken(params)
	case "seed_demo", "seed":
		return s.inspectSeedDemo(ctx)
	default:
		return nil, fmt.Errorf("unknown livekit inspect action %q", action)
	}
}

func (s *Service) inspectOverview(ctx context.Context) (any, error) {
	s.mu.RLock()
	host := connectHost(s.opts.Host)
	port := s.opts.Port
	apiKey := s.apiKey
	apiSecret := s.apiSecret
	nodeIP := s.nodeIP
	tcpPort := s.tcpPort
	udpPort := s.udpPort
	forceTCP := s.forceTCP
	version := s.displayVersionLocked()
	runtimeSource := ""
	binDir := ""
	if s.resolved != nil {
		runtimeSource = s.resolved.Source
		binDir = s.resolved.BinDir
	}
	var pid int
	if s.proc != nil {
		pid = s.proc.pid
	}
	s.mu.RUnlock()

	hostPort := net.JoinHostPort(host, strconv.Itoa(port))
	roomCount := s.roomCount.Load()
	partCount := s.partCount.Load()
	if client := s.newTwirpClient(); client != nil {
		if rooms, err := client.ListRooms(ctx, nil); err == nil {
			roomCount = int64(len(rooms))
			var totalParts int64
			for _, r := range rooms {
				totalParts += int64(r.NumParticipants)
			}
			partCount = totalParts
			s.roomCount.Store(roomCount)
			s.partCount.Store(partCount)
		}
	}

	return map[string]any{
		"running":        s.running.Load(),
		"version":        version,
		"runtime_source": runtimeSource,
		"bin_dir":        binDir,
		"host":           host,
		"port":           port,
		"ws_url":         "ws://" + hostPort,
		"http_url":       "http://" + hostPort,
		"rtc_tcp_port":   tcpPort,
		"rtc_udp_port":   udpPort,
		"rtc_force_tcp":  forceTCP,
		"node_ip":        nodeIP,
		"api_key":        apiKey,
		"api_secret":     apiSecret,
		"rooms":          roomCount,
		"participants":   partCount,
		"pid":            pid,
	}, nil
}

func (s *Service) inspectRooms(ctx context.Context, params map[string]any) (any, error) {
	client := s.newTwirpClient()
	if client == nil {
		return nil, fmt.Errorf("livekit is not running")
	}
	var names []string
	if raw := strings.TrimSpace(optString(params, "name", "")); raw != "" {
		names = []string{raw}
	}
	rooms, err := client.ListRooms(ctx, names)
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	var totalParts int64
	for _, r := range rooms {
		totalParts += int64(r.NumParticipants)
	}
	s.roomCount.Store(int64(len(rooms)))
	s.partCount.Store(totalParts)
	return map[string]any{
		"rooms": rooms,
		"count": len(rooms),
	}, nil
}

func (s *Service) inspectCreateRoom(ctx context.Context, params map[string]any) (any, error) {
	name := strings.TrimSpace(optString(params, "name", ""))
	if name == "" {
		return nil, fmt.Errorf("room name is required")
	}
	client := s.newTwirpClient()
	if client == nil {
		return nil, fmt.Errorf("livekit is not running")
	}
	emptyTimeout := uint32(maxInt(optIntVal(params, "empty_timeout", 300), 0))
	maxParticipants := uint32(maxInt(optIntVal(params, "max_participants", 0), 0))
	metadata := optString(params, "metadata", "")
	room, err := client.CreateRoom(ctx, name, emptyTimeout, maxParticipants, metadata)
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	s.refreshRoomCounts()
	return map[string]any{"room": room}, nil
}

func (s *Service) inspectDeleteRoom(ctx context.Context, params map[string]any) (any, error) {
	room := strings.TrimSpace(optString(params, "room", optString(params, "name", "")))
	if room == "" {
		return nil, fmt.Errorf("room name is required")
	}
	client := s.newTwirpClient()
	if client == nil {
		return nil, fmt.Errorf("livekit is not running")
	}
	if err := client.DeleteRoom(ctx, room); err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	s.refreshRoomCounts()
	return map[string]any{"deleted": room}, nil
}

func (s *Service) inspectParticipants(ctx context.Context, params map[string]any) (any, error) {
	room := strings.TrimSpace(optString(params, "room", ""))
	if room == "" {
		return nil, fmt.Errorf("room name is required")
	}
	client := s.newTwirpClient()
	if client == nil {
		return nil, fmt.Errorf("livekit is not running")
	}
	parts, err := client.ListParticipants(ctx, room)
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	return map[string]any{
		"room":         room,
		"participants": parts,
		"count":        len(parts),
	}, nil
}

func (s *Service) inspectRemoveParticipant(ctx context.Context, params map[string]any) (any, error) {
	room := strings.TrimSpace(optString(params, "room", ""))
	identity := strings.TrimSpace(optString(params, "identity", ""))
	if room == "" || identity == "" {
		return nil, fmt.Errorf("room and identity are required")
	}
	client := s.newTwirpClient()
	if client == nil {
		return nil, fmt.Errorf("livekit is not running")
	}
	if err := client.RemoveParticipant(ctx, room, identity); err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	s.refreshRoomCounts()
	return map[string]any{"removed": identity, "room": room}, nil
}

func (s *Service) inspectMintToken(params map[string]any) (any, error) {
	room := strings.TrimSpace(optString(params, "room", ""))
	identity := strings.TrimSpace(optString(params, "identity", ""))
	if room == "" || identity == "" {
		return nil, fmt.Errorf("room and identity are required")
	}
	name := strings.TrimSpace(optString(params, "name", identity))
	metadata := optString(params, "metadata", "")
	ttlSec := optIntVal(params, "ttl_sec", 3600)
	if ttlSec <= 0 {
		ttlSec = 3600
	}
	canPublish := optBool(params, "can_publish", true)
	canSubscribe := optBool(params, "can_subscribe", true)
	canPublishData := optBool(params, "can_publish_data", true)
	roomAdmin := optBool(params, "room_admin", false)

	s.mu.RLock()
	apiKey := s.apiKey
	apiSecret := s.apiSecret
	host := connectHost(s.opts.Host)
	port := s.opts.Port
	s.mu.RUnlock()

	now := time.Now().UTC()
	exp := now.Add(time.Duration(ttlSec) * time.Second)
	token, err := MintAccessToken(apiKey, apiSecret, TokenClaims{
		Issuer:    apiKey,
		Subject:   identity,
		Name:      name,
		Metadata:  metadata,
		NotBefore: now.Add(-5 * time.Second).Unix(),
		ExpiresAt: exp.Unix(),
		Video: &VideoGrant{
			RoomJoin:       true,
			Room:           room,
			RoomAdmin:      roomAdmin,
			CanPublish:     &canPublish,
			CanSubscribe:   &canSubscribe,
			CanPublishData: &canPublishData,
		},
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"token":      token,
		"room":       room,
		"identity":   identity,
		"name":       name,
		"ws_url":     "ws://" + net.JoinHostPort(host, strconv.Itoa(port)),
		"expires_at": exp.Format(time.RFC3339),
	}, nil
}

func (s *Service) inspectSeedDemo(ctx context.Context) (any, error) {
	client := s.newTwirpClient()
	if client == nil {
		return nil, fmt.Errorf("livekit is not running")
	}
	demoRooms := []struct {
		name string
		meta string
		max  uint32
	}{
		{name: "voice-lobby", meta: `{"purpose":"local-voice-dev"}`, max: 16},
		{name: "agent-debug", meta: `{"purpose":"voice-agent-sandbox"}`, max: 8},
	}
	created := make([]RoomInfo, 0, len(demoRooms))
	for _, r := range demoRooms {
		room, err := client.CreateRoom(ctx, r.name, 1800, r.max, r.meta)
		if err != nil {
			s.errorCount.Add(1)
			return nil, err
		}
		created = append(created, *room)
	}
	s.refreshRoomCounts()
	return map[string]any{
		"seeded": len(created),
		"rooms":  created,
	}, nil
}

func optIntVal(m map[string]any, key string, def int) int {
	v, _ := optIntExplicit(m, key, def)
	return v
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
