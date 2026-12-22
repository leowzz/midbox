package smoke

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestSmokeLiveKit(t *testing.T) {
	env := startEnv(t)
	tcpPort := allocFreePort(t)
	udpPort := allocFreePort(t)

	addr := env.startService(t, "livekit", map[string]any{
		"version":       "1",
		"api_key":       "devkey",
		"api_secret":    "secret",
		"rtc_tcp_port":  tcpPort,
		"rtc_udp_port":  udpPort,
		"rtc_force_tcp": true,
		"node_ip":       "127.0.0.1",
		"auto_download": true,
		"custom_yaml":   "rtc:\n  use_ice_lite: true",
	})

	t.Run("protocol/http_health", func(t *testing.T) {
		resp, err := env.httpClient.Get("http://" + addr + "/")
		if err != nil {
			t.Fatalf("GET http://%s/ failed: %v", addr, err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "OK") {
			t.Fatalf("unexpected LiveKit root response: status=%d body=%q", resp.StatusCode, string(body))
		}
	})

	t.Run("twirp/room_lifecycle_and_token_mint", func(t *testing.T) {
		created := env.inspect(t, "livekit", "room.create", map[string]any{
			"name":             "smoke-voice",
			"empty_timeout":    300,
			"max_participants": 8,
			"metadata":         `{"env":"smoke"}`,
		})
		roomObj, ok := created["room"].(map[string]any)
		if !ok || roomObj["name"] != "smoke-voice" {
			t.Fatalf("unexpected create room response: %+v", created)
		}

		listed := env.inspect(t, "livekit", "rooms", nil)
		rooms, _ := listed["rooms"].([]any)
		found := false
		for _, item := range rooms {
			if m, ok := item.(map[string]any); ok && m["name"] == "smoke-voice" {
				found = true
			}
		}
		if !found {
			t.Fatalf("expected smoke-voice in rooms list, got %+v", listed)
		}

		parts := env.inspect(t, "livekit", "participants", map[string]any{"room": "smoke-voice"})
		if int(parts["count"].(float64)) != 0 {
			t.Fatalf("expected 0 participants, got %+v", parts)
		}

		minted := env.inspect(t, "livekit", "token.mint", map[string]any{
			"room":     "smoke-voice",
			"identity": "smoke-user",
		})
		tok, _ := minted["token"].(string)
		if len(strings.Split(tok, ".")) != 3 {
			t.Fatalf("expected 3-segment JWT, got %+v", minted)
		}

		env.inspect(t, "livekit", "room.delete", map[string]any{"room": "smoke-voice"})

		seeded := env.inspect(t, "livekit", "seed_demo", nil)
		if int(seeded["seeded"].(float64)) < 2 {
			t.Fatalf("expected >= 2 seeded rooms, got %+v", seeded)
		}
	})

	t.Run("lifecycle/restart_and_offline_inspect", func(t *testing.T) {
		env.restartService(t, "livekit")
		ov := env.inspect(t, "livekit", "overview", nil)
		if ov["running"] != true || ov["api_key"] != "devkey" {
			t.Fatalf("unexpected overview after restart: %+v", ov)
		}

		env.stopService(t, "livekit")
		rt := env.inspect(t, "livekit", "runtime.status", nil)
		if rt["engine"] != "livekit" || rt["resolved"] == nil {
			t.Fatalf("expected offline runtime.status to return resolved livekit runtime, got %+v", rt)
		}
	})
}
