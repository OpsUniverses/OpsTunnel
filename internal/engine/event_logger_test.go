package engine

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/maxzhang666/ops-tunnel/internal/tunnellog"
)

func TestEventLogger_HostKeyFailureSurvivesRestart(t *testing.T) {
	addr, fingerprint, _ := startSSHServer(t)
	cfg := hostKeyTestConfig(t, addr)
	path := filepath.Join(t.TempDir(), "logs.db")
	logs, err := tunnellog.NewRecorder(path, new(slog.LevelVar))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { logs.Close(context.Background()) })
	bus := NewEventLogger(NewEventBus(), logs)
	eng := NewEngine(cfg, bus, newHostKeyStore(t))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	t.Cleanup(func() { eng.Shutdown(context.Background()) })
	ch, unsubscribe := bus.Subscribe(16)
	defer unsubscribe()
	if err := eng.StartTunnel(ctx, "tun-1"); err != nil {
		t.Fatal(err)
	}
	var live Event
	for live.Type != EventChainError {
		select {
		case live = <-ch:
		case <-ctx.Done():
			t.Fatal("host key failure was not published")
		}
	}
	if live.LogID == 0 || live.TS.IsZero() {
		t.Fatalf("live failure lacks stable identity: %+v", live)
	}
	if err := eng.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := logs.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := tunnellog.NewRecorder(path, new(slog.LevelVar))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close(context.Background())
	page, err := reopened.Query(ctx, "tun-1", tunnellog.Query{})
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range page.Entries {
		if record.LogID != live.LogID {
			continue
		}
		if record.Type != string(EventChainError) || record.Level != "error" || !record.TS.Equal(live.TS) {
			t.Fatalf("history changed live failure identity: %+v", record)
		}
		if record.Fields["offeredFingerprint"] != fingerprint {
			t.Fatalf("history lost diagnostic fingerprint: %+v", record.Fields)
		}
		return
	}
	t.Fatalf("failure %d missing after recorder restart", live.LogID)
}
