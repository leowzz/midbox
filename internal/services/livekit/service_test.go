package livekit

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRenderLiveKitConfig(t *testing.T) {
	yaml, err := renderLiveKitConfig(lkConfigParams{
		Host:       "127.0.0.1",
		Port:       27880,
		APIKey:     "devkey",
		APISecret:  "secret",
		NodeIP:     "127.0.0.1",
		TCPPort:    27881,
		UDPPort:    27882,
		ForceTCP:   true,
		LogLevel:   "debug",
		CustomYAML: "rtc:\n  use_ice_lite: true\nroom:\n  auto_create: true",
	})
	if err != nil {
		t.Fatalf("renderLiveKitConfig: %v", err)
	}

	for _, want := range []string{
		"port: 27880",
		`  - "127.0.0.1"`,
		"development: true",
		`devkey: "secret"`,
		"use_external_ip: false",
		`node_ip: "127.0.0.1"`,
		"enable_loopback_candidate: true",
		"force_tcp: true",
		"tcp_port: 27881",
		"udp_port: 27882",
		"allow_tcp_fallback: true",
		"use_ice_lite: true",
		`level: "debug"`,
		"auto_create: true",
	} {
		if !strings.Contains(yaml, want) {
			t.Fatalf("expected livekit.yaml to contain %q, got:\n%s", want, yaml)
		}
	}
	// Ensure custom_yaml deep-merged rtc: instead of emitting a duplicate top-level rtc: section.
	if strings.Count(yaml, "\nrtc:\n") != 1 {
		t.Fatalf("expected exactly one top-level rtc section, got:\n%s", yaml)
	}

	// Non-loopback node_ip should not force enable_loopback_candidate.
	nonLoopback, err := renderLiveKitConfig(lkConfigParams{
		Host:      "0.0.0.0",
		Port:      7880,
		APIKey:    "devkey",
		APISecret: "secret",
		NodeIP:    "10.0.0.12",
	})
	if err != nil {
		t.Fatalf("renderLiveKitConfig non-loopback: %v", err)
	}
	if strings.Contains(nonLoopback, "enable_loopback_candidate") {
		t.Fatalf("did not expect enable_loopback_candidate for non-loopback node_ip:\n%s", nonLoopback)
	}
}

func TestMintAccessTokenHS256Signature(t *testing.T) {
	canPub := true
	token, err := MintAccessToken("devkey", "my-super-secret", TokenClaims{
		Subject: "alice",
		Name:    "Alice",
		Video: &VideoGrant{
			RoomJoin:   true,
			Room:       "voice-lobby",
			CanPublish: &canPub,
		},
	})
	if err != nil {
		t.Fatalf("MintAccessToken: %v", err)
	}

	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("expected 3 JWT segments, got %d", len(parts))
	}

	// Verify HMAC-SHA256 signature independently.
	mac := hmac.New(sha256.New, []byte("my-super-secret"))
	_, _ = mac.Write([]byte(parts[0] + "." + parts[1]))
	wantSig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	if parts[2] != wantSig {
		t.Fatalf("JWT signature mismatch: got %s want %s", parts[2], wantSig)
	}

	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	var claims TokenClaims
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		t.Fatalf("unmarshal claims: %v", err)
	}
	if claims.Issuer != "devkey" || claims.Subject != "alice" || claims.Video == nil || claims.Video.Room != "voice-lobby" {
		t.Fatalf("unexpected decoded claims: %+v", claims)
	}
}

func TestTwirpClientRoomServiceMock(t *testing.T) {
	var seenMethods []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "Bearer ") || len(strings.Split(strings.TrimPrefix(auth, "Bearer "), ".")) != 3 {
			http.Error(w, "missing jwt", http.StatusUnauthorized)
			return
		}
		method := strings.TrimPrefix(r.URL.Path, "/twirp/livekit.RoomService/")
		seenMethods = append(seenMethods, method)
		w.Header().Set("Content-Type", "application/json")
		switch method {
		case "CreateRoom":
			_, _ = w.Write([]byte(`{"sid":"RM_1","name":"demo","empty_timeout":300,"max_participants":10}`))
		case "ListRooms":
			_, _ = w.Write([]byte(`{"rooms":[{"sid":"RM_1","name":"demo","num_participants":1}]}`))
		case "ListParticipants":
			_, _ = w.Write([]byte(`{"participants":[{"sid":"PA_1","identity":"u1","name":"User 1"}]}`))
		case "RemoveParticipant", "DeleteRoom":
			_, _ = w.Write([]byte(`{}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewTwirpClient(srv.URL, "devkey", "secret")
	ctx := context.Background()

	room, err := client.CreateRoom(ctx, "demo", 300, 10, "")
	if err != nil || room.SID != "RM_1" || room.Name != "demo" {
		t.Fatalf("CreateRoom unexpected: %+v err=%v", room, err)
	}
	rooms, err := client.ListRooms(ctx, nil)
	if err != nil || len(rooms) != 1 || rooms[0].NumParticipants != 1 {
		t.Fatalf("ListRooms unexpected: %+v err=%v", rooms, err)
	}
	parts, err := client.ListParticipants(ctx, "demo")
	if err != nil || len(parts) != 1 || parts[0].Identity != "u1" {
		t.Fatalf("ListParticipants unexpected: %+v err=%v", parts, err)
	}
	if err := client.RemoveParticipant(ctx, "demo", "u1"); err != nil {
		t.Fatalf("RemoveParticipant: %v", err)
	}
	if err := client.DeleteRoom(ctx, "demo"); err != nil {
		t.Fatalf("DeleteRoom: %v", err)
	}
	if len(seenMethods) != 5 {
		t.Fatalf("expected 5 twirp calls, got %v", seenMethods)
	}
}

func TestCleanStaleLiveKitPIDRemovesDeadPID(t *testing.T) {
	dir := t.TempDir()
	pidPath := filepath.Join(dir, lkPIDFileName)
	if err := os.WriteFile(pidPath, []byte("999999\n"), 0o600); err != nil {
		t.Fatalf("write pid file: %v", err)
	}
	if err := cleanStaleLiveKitPID(dir, nil); err != nil {
		t.Fatalf("cleanStaleLiveKitPID: %v", err)
	}
	if _, err := os.Stat(pidPath); !os.IsNotExist(err) {
		t.Fatalf("expected stale livekit.pid to be removed")
	}
}

func TestInspectOfflineOverview(t *testing.T) {
	svc := New().(*Service)
	res, err := svc.InspectOffline(context.Background(), t.TempDir(), map[string]any{
		"api_key":      "k1",
		"api_secret":   "s1",
		"rtc_tcp_port": 27881,
	}, "overview", nil)
	if err != nil {
		t.Fatalf("InspectOffline overview: %v", err)
	}
	m, ok := res.(map[string]any)
	if !ok || m["running"] != false || m["api_key"] != "k1" || m["rtc_tcp_port"] != 27881 {
		t.Fatalf("unexpected offline overview: %+v", res)
	}
}

func TestResolveSecondaryTCPPortAutoShiftsDefaultOnHTTPCollision(t *testing.T) {
	// Simulate HTTP port auto-incrementing to 7881 while default rtc_tcp_port is 7881 (explicit=false).
	p, err := resolveSecondaryTCPPort("127.0.0.1", defaultLKTCPPort, defaultLKTCPPort, false)
	if err != nil {
		t.Fatalf("expected auto-shift when default rtc_tcp_port collides with HTTP port, got err: %v", err)
	}
	if p == defaultLKTCPPort || p <= 0 {
		t.Fatalf("expected shifted tcp port != %d, got %d", defaultLKTCPPort, p)
	}
	// Explicit non-default custom port matching HTTP port must still fail fast.
	if _, err := resolveSecondaryTCPPort("127.0.0.1", 28881, 28881, true); err == nil {
		t.Fatalf("expected error when explicit custom rtc_tcp_port conflicts with HTTP port")
	}
}
