package livekit

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// VideoGrant represents LiveKit JWT video permissions.
type VideoGrant struct {
	RoomCreate     bool   `json:"roomCreate,omitempty"`
	RoomList       bool   `json:"roomList,omitempty"`
	RoomRecord     bool   `json:"roomRecord,omitempty"`
	RoomAdmin      bool   `json:"roomAdmin,omitempty"`
	RoomJoin       bool   `json:"roomJoin,omitempty"`
	Room           string `json:"room,omitempty"`
	CanPublish     *bool  `json:"canPublish,omitempty"`
	CanSubscribe   *bool  `json:"canSubscribe,omitempty"`
	CanPublishData *bool  `json:"canPublishData,omitempty"`
}

// TokenClaims describes a standard LiveKit HS256 access token payload.
type TokenClaims struct {
	Issuer    string      `json:"iss"`
	Subject   string      `json:"sub,omitempty"`
	Name      string      `json:"name,omitempty"`
	Metadata  string      `json:"metadata,omitempty"`
	NotBefore int64       `json:"nbf"`
	ExpiresAt int64       `json:"exp"`
	Video     *VideoGrant `json:"video,omitempty"`
}

// MintAccessToken signs a standard LiveKit HS256 JWT without external dependencies.
func MintAccessToken(apiKey, apiSecret string, claims TokenClaims) (string, error) {
	if strings.TrimSpace(apiKey) == "" || strings.TrimSpace(apiSecret) == "" {
		return "", fmt.Errorf("api_key and api_secret are required")
	}
	now := time.Now().Unix()
	if claims.Issuer == "" {
		claims.Issuer = apiKey
	}
	if claims.NotBefore == 0 {
		claims.NotBefore = now - 5
	}
	if claims.ExpiresAt == 0 {
		claims.ExpiresAt = now + 3600
	}

	headerJSON := []byte(`{"alg":"HS256","typ":"JWT"}`)
	payloadJSON, err := json.Marshal(claims)
	if err != nil {
		return "", fmt.Errorf("marshal JWT claims: %w", err)
	}

	enc := base64.RawURLEncoding
	signingInput := enc.EncodeToString(headerJSON) + "." + enc.EncodeToString(payloadJSON)
	mac := hmac.New(sha256.New, []byte(apiSecret))
	_, _ = mac.Write([]byte(signingInput))
	sig := enc.EncodeToString(mac.Sum(nil))
	return signingInput + "." + sig, nil
}

// FlexInt64 decodes both JSON numbers and Proto3 JSON string-encoded int64 values.
type FlexInt64 int64

func (f *FlexInt64) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		*f = 0
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		if strings.TrimSpace(s) == "" {
			*f = 0
			return nil
		}
		n, err := json.Number(strings.TrimSpace(s)).Int64()
		if err != nil {
			return err
		}
		*f = FlexInt64(n)
		return nil
	}
	var n int64
	if err := json.Unmarshal(trimmed, &n); err != nil {
		return err
	}
	*f = FlexInt64(n)
	return nil
}

// RoomInfo mirrors LiveKit's RoomService Room JSON payload.
type RoomInfo struct {
	SID             string    `json:"sid"`
	Name            string    `json:"name"`
	EmptyTimeout    uint32    `json:"empty_timeout"`
	MaxParticipants uint32    `json:"max_participants"`
	CreationTime    FlexInt64 `json:"creation_time"`
	Metadata        string    `json:"metadata"`
	NumParticipants uint32    `json:"num_participants"`
	NumPublishers   uint32    `json:"num_publishers"`
	ActiveRecording bool      `json:"active_recording"`
}

// ParticipantInfo mirrors LiveKit's RoomService ParticipantInfo JSON payload.
type ParticipantInfo struct {
	SID      string    `json:"sid"`
	Identity string    `json:"identity"`
	State    any       `json:"state"`
	Name     string    `json:"name"`
	Metadata string    `json:"metadata"`
	JoinedAt FlexInt64 `json:"joined_at"`
	Version  uint32    `json:"version"`
	IsPub    bool      `json:"is_publisher"`
}

// TwirpClient calls LiveKit's JSON Twirp RoomService endpoints over HTTP.
type TwirpClient struct {
	baseURL    string
	apiKey     string
	apiSecret  string
	httpClient *http.Client
}

// NewTwirpClient builds a Twirp client for a local LiveKit HTTP endpoint.
func NewTwirpClient(baseURL, apiKey, apiSecret string) *TwirpClient {
	return &TwirpClient{
		baseURL:    strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		apiKey:     apiKey,
		apiSecret:  apiSecret,
		httpClient: &http.Client{Timeout: 10 * time.Second},
	}
}

func (c *TwirpClient) call(ctx context.Context, method string, grant VideoGrant, reqBody any, respOut any) error {
	token, err := MintAccessToken(c.apiKey, c.apiSecret, TokenClaims{
		Issuer:    c.apiKey,
		NotBefore: time.Now().Unix() - 5,
		ExpiresAt: time.Now().Unix() + 60,
		Video:     &grant,
	})
	if err != nil {
		return err
	}
	if reqBody == nil {
		reqBody = map[string]any{}
	}
	raw, err := json.Marshal(reqBody)
	if err != nil {
		return fmt.Errorf("marshal twirp request: %w", err)
	}

	endpoint := c.baseURL + "/twirp/livekit.RoomService/" + method
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("livekit twirp %s: %w", method, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return fmt.Errorf("read livekit twirp %s response: %w", method, err)
	}
	if resp.StatusCode >= 300 {
		var twirpErr struct {
			Code string `json:"code"`
			Msg  string `json:"msg"`
		}
		if json.Unmarshal(body, &twirpErr) == nil && twirpErr.Msg != "" {
			return fmt.Errorf("livekit %s (%s): %s", method, twirpErr.Code, twirpErr.Msg)
		}
		return fmt.Errorf("livekit %s failed (HTTP %d): %s", method, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if respOut != nil && len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, respOut); err != nil {
			return fmt.Errorf("decode livekit %s response: %w", method, err)
		}
	}
	return nil
}

func (c *TwirpClient) ListRooms(ctx context.Context, names []string) ([]RoomInfo, error) {
	req := map[string]any{}
	if len(names) > 0 {
		req["names"] = names
	}
	var resp struct {
		Rooms []RoomInfo `json:"rooms"`
	}
	if err := c.call(ctx, "ListRooms", VideoGrant{RoomList: true}, req, &resp); err != nil {
		return nil, err
	}
	if resp.Rooms == nil {
		return []RoomInfo{}, nil
	}
	return resp.Rooms, nil
}

func (c *TwirpClient) CreateRoom(ctx context.Context, name string, emptyTimeout, maxParticipants uint32, metadata string) (*RoomInfo, error) {
	req := map[string]any{"name": name}
	if emptyTimeout > 0 {
		req["empty_timeout"] = emptyTimeout
	}
	if maxParticipants > 0 {
		req["max_participants"] = maxParticipants
	}
	if metadata != "" {
		req["metadata"] = metadata
	}
	var room RoomInfo
	if err := c.call(ctx, "CreateRoom", VideoGrant{RoomCreate: true}, req, &room); err != nil {
		return nil, err
	}
	return &room, nil
}

func (c *TwirpClient) DeleteRoom(ctx context.Context, room string) error {
	return c.call(ctx, "DeleteRoom", VideoGrant{RoomCreate: true}, map[string]any{"room": room}, nil)
}

func (c *TwirpClient) ListParticipants(ctx context.Context, room string) ([]ParticipantInfo, error) {
	var resp struct {
		Participants []ParticipantInfo `json:"participants"`
	}
	if err := c.call(ctx, "ListParticipants", VideoGrant{RoomAdmin: true, Room: room}, map[string]any{"room": room}, &resp); err != nil {
		return nil, err
	}
	if resp.Participants == nil {
		return []ParticipantInfo{}, nil
	}
	return resp.Participants, nil
}

func (c *TwirpClient) RemoveParticipant(ctx context.Context, room, identity string) error {
	return c.call(ctx, "RemoveParticipant", VideoGrant{RoomAdmin: true, Room: room}, map[string]any{
		"room":     room,
		"identity": identity,
	}, nil)
}
