package livekit

import (
	"context"
	"net"
	"testing"

	"github.com/leo/midbox/internal/core"
	lkRuntime "github.com/leo/midbox/internal/runtime"
)

func BenchmarkMintAccessToken(b *testing.B) {
	canPub := true
	canSub := true
	claims := TokenClaims{
		Subject: "bench-user",
		Name:    "Bench User",
		Video: &VideoGrant{
			RoomJoin:     true,
			Room:         "voice-lobby",
			CanPublish:   &canPub,
			CanSubscribe: &canSub,
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := MintAccessToken("devkey", "secret", claims); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRenderLiveKitConfig(b *testing.B) {
	params := lkConfigParams{
		Host:       "127.0.0.1",
		Port:       7880,
		APIKey:     "devkey",
		APISecret:  "secret",
		NodeIP:     "127.0.0.1",
		TCPPort:    7881,
		UDPPort:    7882,
		ForceTCP:   true,
		LogLevel:   "info",
		CustomYAML: "rtc:\n  use_ice_lite: true\nroom:\n  auto_create: true",
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := renderLiveKitConfig(params); err != nil {
			b.Fatal(err)
		}
	}
}

func freeTCPPortBenchLK(b *testing.B) int {
	b.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func BenchmarkTwirpListRooms(b *testing.B) {
	rtMgr := lkRuntime.NewManager(lkRuntime.DefaultCacheDir())
	resolved, err := rtMgr.Status(lkRuntime.EngineLiveKit, defaultLKVersion)
	if err != nil || resolved == nil {
		b.Skipf("no local or cached LiveKit %s runtime available: %v", defaultLKVersion, err)
	}

	svc := New().(*Service)
	port := freeTCPPortBenchLK(b)
	ctx := context.Background()
	if err := svc.Start(ctx, core.StartOptions{
		Project: "bench",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: b.TempDir(),
		Options: map[string]any{
			"version":       defaultLKVersion,
			"api_key":       "devkey",
			"api_secret":    "secret",
			"rtc_tcp_port":  freeTCPPortBenchLK(b),
			"rtc_udp_port":  freeTCPPortBenchLK(b),
			"rtc_force_tcp": true,
			"auto_download": false,
		},
	}); err != nil {
		b.Fatalf("start bench livekit: %v", err)
	}
	b.Cleanup(func() {
		_ = svc.Stop(context.Background())
	})

	client := svc.newTwirpClient()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := client.ListRooms(ctx, nil); err != nil {
			b.Fatalf("ListRooms: %v", err)
		}
	}
}
