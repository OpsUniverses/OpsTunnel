package engine

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/maxzhang666/ops-tunnel/internal/tunnellog"
)

func TestEngine_ShutdownJoinsCanceledStopAndPersistsFinalState(t *testing.T) {
	logs, err := tunnellog.NewRecorder(filepath.Join(t.TempDir(), "logs.db"), new(slog.LevelVar))
	if err != nil {
		t.Fatal(err)
	}
	defer logs.Close(context.Background())
	cfg := testConfig()
	bus := NewEventLogger(NewEventBus(), logs)
	eng := NewEngine(cfg, bus, nil).(*eng)
	sup := newSupervisor(cfg.Tunnels[0], nil, bus, nil)
	sup.state = StateRunning
	sup.loopCtx, sup.loopCancel = context.WithCancel(context.Background())
	sup.loopDone = make(chan struct{})
	eng.sups["tun-1"] = sup
	allowDrain := make(chan struct{})
	loopExited := make(chan struct{})
	// Model an established connection finishing its graceful drain after the
	// HTTP stop caller has already gone away.
	go func() {
		<-sup.loopCtx.Done()
		<-allowDrain
		sup.mu.Lock()
		sup.setState(StateStopped)
		sup.mu.Unlock()
		close(sup.loopDone)
		close(loopExited)
	}()
	t.Cleanup(func() {
		select {
		case <-allowDrain:
		default:
			close(allowDrain)
		}
		<-loopExited
	})
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := eng.StopTunnel(canceled, "tun-1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled stop = %v", err)
	}
	if status, _ := eng.GetStatus("tun-1"); status.State != StateStopping {
		t.Fatalf("canceled stop lost the draining supervisor: %s", status.State)
	}
	if err := eng.StartTunnel(context.Background(), "tun-1"); err == nil {
		t.Fatal("a new loop started while the old one was draining")
	}
	if err := eng.RestartTunnel(canceled, "tun-1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("restart replaced a draining supervisor: %v", err)
	}
	deadline, end := context.WithTimeout(context.Background(), 20*time.Millisecond)
	if err := eng.Shutdown(deadline); !errors.Is(err, context.DeadlineExceeded) {
		end()
		t.Fatalf("shutdown did not join an already-stopping loop: %v", err)
	}
	end()
	close(allowDrain)
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	if err := eng.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	page, err := logs.Query(ctx, "tun-1", tunnellog.Query{})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Entries) != 2 || page.Entries[0].Fields["state"] != "stopping" || page.Entries[1].Fields["state"] != "stopped" {
		t.Fatalf("shutdown lost the final lifecycle log: %+v", page.Entries)
	}
}
