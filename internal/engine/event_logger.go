package engine

import (
	"sync"

	"github.com/maxzhang666/ops-tunnel/internal/tunnellog"
)

type eventLogger struct {
	EventBus
	mu   sync.Mutex
	logs *tunnellog.Recorder
}

// NewEventLogger queues tunnel logs before broadcasting the same identity.
func NewEventLogger(bus EventBus, logs *tunnellog.Recorder) EventBus {
	return &eventLogger{EventBus: bus, logs: logs}
}

func (b *eventLogger) Publish(e Event) {
	b.mu.Lock()
	defer b.mu.Unlock()
	r := b.logs.Accept(tunnellog.Record{
		Type: string(e.Type), TunnelID: e.TunnelID, Level: e.Level,
		TS: e.TS, Message: e.Message, Fields: e.Fields,
	})
	b.EventBus.Publish(Event{
		LogID: r.LogID, Type: EventType(r.Type), TunnelID: r.TunnelID,
		Level: r.Level, TS: r.TS, Message: r.Message, Fields: r.Fields,
	})
}
