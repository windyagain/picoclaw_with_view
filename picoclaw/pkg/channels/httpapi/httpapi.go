package httpapi

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/sipeed/picoclaw/pkg/bus"
	"github.com/sipeed/picoclaw/pkg/channels"
	"github.com/sipeed/picoclaw/pkg/config"
)

var globalHub = newHub()

// BindConnToChatID associates a WS connection with a chat_id.
// This enables bus outbound messages (channel=httpapi, chat_id=<...>) to be pushed to that WS.
func BindConnToChatID(conn *websocket.Conn, chatID string) {
	globalHub.bind(conn, chatID)
}

// UnbindConn removes a WS connection from all chat bindings.
func UnbindConn(conn *websocket.Conn) {
	globalHub.unbindAll(conn)
}

type HTTPAPIChannel struct {
	*channels.BaseChannel
	running atomic.Bool
}

func NewHTTPAPIChannel(cfg *config.Config, b *bus.MessageBus) (*HTTPAPIChannel, error) {
	base := channels.NewBaseChannel(
		"httpapi",
		nil,
		b,
		nil,
	)
	return &HTTPAPIChannel{BaseChannel: base}, nil
}

func (c *HTTPAPIChannel) Start(_ context.Context) error {
	c.running.Store(true)
	c.SetRunning(true)
	return nil
}

func (c *HTTPAPIChannel) Stop(_ context.Context) error {
	c.running.Store(false)
	c.SetRunning(false)
	return nil
}

func (c *HTTPAPIChannel) IsRunning() bool {
	return c.running.Load()
}

type wsPush struct {
	Answer    string `json:"answer,omitempty"`
	Error     string `json:"error,omitempty"`
	SessionID string `json:"session_id,omitempty"`
}

func (c *HTTPAPIChannel) Send(_ context.Context, msg bus.OutboundMessage) error {
	// Deliver outbound content to all WS conns bound to this chat_id.
	conns := globalHub.conns(msg.ChatID)
	if len(conns) == 0 {
		return nil
	}

	payload, _ := json.Marshal(wsPush{
		Answer:    msg.Content,
		SessionID: msg.ChatID, // convention: chat_id == session_id for web UI
	})

	deadline := time.Now().Add(5 * time.Second)
	for _, conn := range conns {
		_ = conn.SetWriteDeadline(deadline)
		_ = conn.WriteMessage(websocket.TextMessage, payload)
		_ = conn.SetWriteDeadline(time.Time{})
	}
	return nil
}

