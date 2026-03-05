package httpapi

import (
	"sync"

	"github.com/gorilla/websocket"
)

type hub struct {
	mu sync.RWMutex
	// chatID -> conns
	chatConns map[string]map[*websocket.Conn]struct{}
	// conn -> chatIDs
	connChats map[*websocket.Conn]map[string]struct{}
}

func newHub() *hub {
	return &hub{
		chatConns: make(map[string]map[*websocket.Conn]struct{}),
		connChats: make(map[*websocket.Conn]map[string]struct{}),
	}
}

func (h *hub) bind(conn *websocket.Conn, chatID string) {
	if conn == nil || chatID == "" {
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	if _, ok := h.chatConns[chatID]; !ok {
		h.chatConns[chatID] = make(map[*websocket.Conn]struct{})
	}
	h.chatConns[chatID][conn] = struct{}{}

	if _, ok := h.connChats[conn]; !ok {
		h.connChats[conn] = make(map[string]struct{})
	}
	h.connChats[conn][chatID] = struct{}{}
}

func (h *hub) unbindAll(conn *websocket.Conn) {
	if conn == nil {
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	chats := h.connChats[conn]
	for chatID := range chats {
		if conns, ok := h.chatConns[chatID]; ok {
			delete(conns, conn)
			if len(conns) == 0 {
				delete(h.chatConns, chatID)
			}
		}
	}
	delete(h.connChats, conn)
}

func (h *hub) conns(chatID string) []*websocket.Conn {
	h.mu.RLock()
	defer h.mu.RUnlock()

	set := h.chatConns[chatID]
	if len(set) == 0 {
		return nil
	}
	out := make([]*websocket.Conn, 0, len(set))
	for c := range set {
		out = append(out, c)
	}
	return out
}

