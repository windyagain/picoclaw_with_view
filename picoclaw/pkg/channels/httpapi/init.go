package httpapi

import (
	"github.com/sipeed/picoclaw/pkg/bus"
	"github.com/sipeed/picoclaw/pkg/channels"
	"github.com/sipeed/picoclaw/pkg/config"
)

func init() {
	channels.RegisterFactory("httpapi", func(cfg *config.Config, b *bus.MessageBus) (channels.Channel, error) {
		// No extra config needed. It exists to deliver outbound bus messages to WS clients.
		return NewHTTPAPIChannel(cfg, b)
	})
}

