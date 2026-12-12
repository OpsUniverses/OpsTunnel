package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/maxzhang666/ops-tunnel/internal/engine"
	"github.com/maxzhang666/ops-tunnel/internal/tunnellog"
)

type changingLogHealth struct {
	mu       sync.Mutex
	status   tunnellog.Status
	observed chan tunnellog.Status
}

func (l *changingLogHealth) Query(context.Context, string, tunnellog.Query) (tunnellog.Page, error) {
	return tunnellog.Page{}, errors.New("history query not expected")
}

func (l *changingLogHealth) Status() tunnellog.Status {
	l.mu.Lock()
	status := l.status
	l.mu.Unlock()
	select {
	case l.observed <- status:
	default:
	}
	return status
}

func readLogPersistenceHealth(t *testing.T, ctx context.Context, conn *websocket.Conn) tunnellog.Status {
	t.Helper()
	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var event struct {
		Type     engine.EventType `json:"type"`
		LogID    string           `json:"logId"`
		TunnelID string           `json:"tunnelId"`
		Fields   struct {
			LogPersistence *tunnellog.Status `json:"logPersistence"`
		} `json:"fields"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		t.Fatal(err)
	}
	if event.Type != engine.EventCoreHealth || event.LogID != "" || event.TunnelID != "" || event.Fields.LogPersistence == nil {
		t.Fatalf("expected nonpersisted persistence health event, got %s", data)
	}
	return *event.Fields.LogPersistence
}

func TestWebSocketEmitsPersistenceHealthOnlyWhenChanged(t *testing.T) {
	logs := &changingLogHealth{
		status:   tunnellog.Status{Available: true},
		observed: make(chan tunnellog.Status, 8),
	}
	s, bus := newLogTestServer(ServerConfig{Logs: logs})
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	conn := dialTestWebSocket(t, ts.URL+"/ws", nil, nil, http.StatusSwitchingProtocols)
	defer conn.CloseNow()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if initial := readLogPersistenceHealth(t, ctx, conn); !initial.Available || initial.Dropped != 0 {
		t.Fatalf("initial health = %+v", initial)
	}
	// Wait for an unchanged periodic observation without sleeping. It must not
	// enqueue a duplicate health event ahead of the changed status below.
	for range 2 {
		select {
		case <-logs.observed:
		case <-ctx.Done():
			t.Fatal("periodic persistence health observation did not run")
		}
	}
	want := tunnellog.Status{Available: false, Dropped: 7, Error: "writer_failed"}
	logs.mu.Lock()
	logs.status = want
	logs.mu.Unlock()
	if changed := readLogPersistenceHealth(t, ctx, conn); changed != want {
		t.Fatalf("changed health = %+v, want %+v", changed, want)
	}
	// Health is sent directly to this session, not through the replayable bus.
	events, unsubscribe := bus.Subscribe(1)
	defer unsubscribe()
	select {
	case event := <-events:
		t.Fatalf("persistence health leaked into event history: %+v", event)
	default:
	}
}

func TestWebSocketReportsUnavailablePersistenceWhenNotConfigured(t *testing.T) {
	s, _ := newLogTestServer(ServerConfig{})
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	conn := dialTestWebSocket(t, ts.URL+"/ws", nil, nil, http.StatusSwitchingProtocols)
	defer conn.CloseNow()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	status := readLogPersistenceHealth(t, ctx, conn)
	if status.Available || status.Error != "logs_unavailable" {
		t.Fatalf("unconfigured persistence status = %+v", status)
	}
}
