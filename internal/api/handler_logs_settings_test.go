package api

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/maxzhang666/ops-tunnel/internal/config"
	"github.com/maxzhang666/ops-tunnel/internal/engine"
	"github.com/maxzhang666/ops-tunnel/internal/tunnellog"
)

func TestLogHistorySeverityTracksSavedSettings(t *testing.T) {
	level := new(slog.LevelVar)
	dir := t.TempDir()
	logs, err := tunnellog.NewRecorder(filepath.Join(dir, "logs.db"), level)
	if err != nil {
		t.Fatal(err)
	}
	defer logs.Close(context.Background())
	cfg := config.NewConfig()
	config.ApplyConfigDefaults(cfg)
	store := config.NewFileStore(filepath.Join(dir, "config.json"), config.NopEncryptor{})
	bus := engine.NewEventLogger(engine.NewEventBus(), logs)
	eng := engine.NewEngine(cfg, bus, nil)
	s := NewServer(ServerConfig{Logs: logs, LogLevelVar: level}, store, cfg, eng, bus, nil)
	publish := func(message string) {
		bus.Publish(engine.Event{Type: engine.EventTunnelLog, TunnelID: "t1", Level: "debug", Message: message})
	}
	publish("before enabling debug")
	request := httptest.NewRequest(http.MethodPatch, "/api/v1/settings", strings.NewReader(`{"general":{"logLevel":"debug"}}`))
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, request)
	if w.Code != http.StatusOK {
		t.Fatalf("settings update = %d %s", w.Code, w.Body)
	}
	publish("after enabling debug")
	page, err := logs.Query(context.Background(), "t1", tunnellog.Query{})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Entries) != 1 || page.Entries[0].Message != "after enabling debug" {
		t.Fatalf("persisted debug records = %+v", page.Entries)
	}
	saved, err := store.Load(context.Background())
	if err != nil || saved.General.LogLevel != "debug" {
		t.Fatalf("log threshold was not saved: %v", err)
	}
}
