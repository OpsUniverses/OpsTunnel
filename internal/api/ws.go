package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/coder/websocket"
	"github.com/maxzhang666/ops-tunnel/internal/engine"
	"github.com/maxzhang666/ops-tunnel/internal/tunnellog"
)

func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeWebSocket(w, r) {
		return
	}
	if r.Context().Err() != nil {
		writeJSON(w, http.StatusServiceUnavailable, ErrorResponse{Error: "server_shutting_down"})
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		InsecureSkipVerify: true,
		Subprotocols:       []string{"ops-tunnel"},
	})
	if err != nil {
		slog.Debug("websocket accept failed")
		return
	}
	defer conn.CloseNow()

	bus := s.bus
	if bus == nil {
		bus = s.eng.Events()
	}
	ch, cancel := bus.Subscribe(256)
	defer cancel()

	ctx := conn.CloseRead(r.Context())
	writeEvent := func(evt engine.Event) bool {
		data, err := json.Marshal(evt)
		if err != nil {
			slog.Error("marshal event failed")
			return true
		}
		if err := conn.Write(ctx, websocket.MessageText, data); err != nil {
			slog.Debug("websocket write failed")
			return false
		}
		return true
	}
	writeHealth := func(status tunnellog.Status) bool {
		return writeEvent(engine.Event{
			Type: engine.EventCoreHealth,
			TS:   time.Now().UTC(),
			Fields: map[string]any{
				"logPersistence": status,
			},
		})
	}
	lastStatus := s.logPersistenceStatus()
	if !writeHealth(lastStatus) {
		return
	}
	healthTicker := time.NewTicker(time.Second)
	defer healthTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-healthTicker.C:
			status := s.logPersistenceStatus()
			if status != lastStatus {
				if !writeHealth(status) {
					return
				}
				lastStatus = status
			}
		case evt, ok := <-ch:
			if !ok {
				conn.Close(websocket.StatusNormalClosure, "")
				return
			}
			if !writeEvent(evt) {
				return
			}
		}
	}
}

func (s *Server) logPersistenceStatus() tunnellog.Status {
	if s.cfg.Logs == nil {
		return tunnellog.Status{Error: "logs_unavailable"}
	}
	return s.cfg.Logs.Status()
}
