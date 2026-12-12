package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/maxzhang666/ops-tunnel/internal/tunnellog"
)

func TestShutdownCancelsAndDrainsHistoryBeforeReturning(t *testing.T) {
	entered, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	s, _ := newLogTestServer(ServerConfig{Logs: logQueryFixture{
		status: tunnellog.Status{Available: true},
		query: func(ctx context.Context, _ string, _ tunnellog.Query) (tunnellog.Page, error) {
			close(entered)
			select {
			case <-ctx.Done():
				close(canceled)
			case <-release:
				return tunnellog.Page{}, errors.New("query was not canceled")
			}
			<-release
			return tunnellog.Page{}, ctx.Err()
		},
	}})
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	done := make(chan error, 1)
	go func() {
		resp, err := http.Get(ts.URL + "/api/v1/tunnels/t1/logs")
		if resp != nil {
			resp.Body.Close()
		}
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("history did not start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := s.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		close(release)
		t.Fatalf("shutdown returned before the query exited: %v", err)
	}
	select {
	case <-canceled:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("active history context was not canceled")
	}
	close(release)
	ctx, finish := context.WithTimeout(context.Background(), time.Second)
	defer finish()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("history did not drain")
	}
	for _, target := range []struct{ method, path string }{
		{http.MethodPost, "/api/v1/tunnels/t1/start"},
		{http.MethodPatch, "/api/v1/settings"},
		{http.MethodGet, "/api/v1/tunnels/t1/logs"},
	} {
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, httptest.NewRequest(target.method, target.path, nil))
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s %s after shutdown = %d", target.method, target.path, w.Code)
		}
	}
	dialTestWebSocket(t, ts.URL+"/ws", nil, nil, http.StatusServiceUnavailable)
}

func TestShutdownClosesActiveWebSockets(t *testing.T) {
	s, _ := newLogTestServer(ServerConfig{})
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	conn := dialTestWebSocket(t, ts.URL+"/ws", nil, nil, http.StatusSwitchingProtocols)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	readLogPersistenceHealth(t, ctx, conn)
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := conn.Read(ctx); err == nil {
		t.Fatal("websocket remained connected after shutdown")
	}
	dialTestWebSocket(t, ts.URL+"/ws", nil, nil, http.StatusServiceUnavailable)
}
