package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/maxzhang666/ops-tunnel/internal/config"
	"github.com/maxzhang666/ops-tunnel/internal/engine"
)

func dialTestWebSocket(t *testing.T, endpoint string, headers http.Header, protocols []string, want int) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	conn, resp, err := websocket.Dial(ctx, endpoint, &websocket.DialOptions{HTTPHeader: headers, Subprotocols: protocols})
	if resp == nil || resp.StatusCode != want {
		if conn != nil {
			conn.CloseNow()
		}
		t.Fatalf("websocket response = %v, error = %v; want %d", resp, err, want)
	}
	if want == http.StatusSwitchingProtocols {
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.CloseNow() })
	} else {
		if err == nil {
			conn.CloseNow()
			t.Fatal("rejected websocket upgraded")
		}
		body, _ := io.ReadAll(resp.Body)
		if strings.Contains(string(body), "api-bearer-secret") || strings.Contains(string(body), "ticket.") {
			t.Fatalf("authentication error leaked credentials: %s", body)
		}
	}
	return conn
}

func TestWebSocketAuthenticationBeforeUpgrade(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cfg     ServerConfig
		headers http.Header
		want    int
	}{
		{name: "unconfigured remains open", want: http.StatusSwitchingProtocols},
		{name: "token required", cfg: ServerConfig{Token: "api-bearer-secret"}, want: http.StatusUnauthorized},
		{name: "session required", cfg: ServerConfig{WebAuth: &config.WebAuth{}}, want: http.StatusUnauthorized},
		{name: "invalid bearer", cfg: ServerConfig{Token: "api-bearer-secret"}, headers: http.Header{"Authorization": {"Bearer wrong"}}, want: http.StatusUnauthorized},
		{name: "header bearer", cfg: ServerConfig{Token: "api-bearer-secret"}, headers: http.Header{"Authorization": {"Bearer api-bearer-secret"}}, want: http.StatusSwitchingProtocols},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, bus := newLogTestServer(tc.cfg)
			bus.Publish(engine.Event{Type: engine.EventTunnelLog, TunnelID: "t1", Level: "info", Message: "hello"})
			ts := httptest.NewServer(s.Handler())
			defer ts.Close()
			conn := dialTestWebSocket(t, ts.URL+"/ws", tc.headers, nil, tc.want)
			if conn != nil {
				defer conn.CloseNow()
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				readLogPersistenceHealth(t, ctx, conn)
				_, data, err := conn.Read(ctx)
				if err != nil || !strings.Contains(string(data), `"message":"hello"`) {
					t.Fatalf("event = %s, error = %v", data, err)
				}
			}
		})
	}
}

func TestWebSocketSessionOrigins(t *testing.T) {
	s, _ := newLogTestServer(ServerConfig{WebAuth: &config.WebAuth{}})
	session := s.sessions.Create(time.Hour)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	for _, tc := range []struct {
		name   string
		origin string
		want   int
	}{
		{name: "same host", origin: ts.URL, want: http.StatusSwitchingProtocols},
		{name: "wails without origin", want: http.StatusSwitchingProtocols},
		{name: "vite", origin: "http://localhost:5173", want: http.StatusSwitchingProtocols},
		{name: "foreign", origin: "https://foreign.example", want: http.StatusForbidden},
		{name: "host suffix", origin: strings.Replace(ts.URL, "127.0.0.1", "127.0.0.1.foreign.example", 1), want: http.StatusForbidden},
		{name: "different port", origin: "http://127.0.0.1:65432", want: http.StatusForbidden},
		{name: "null", origin: "null", want: http.StatusForbidden},
		{name: "userinfo", origin: "http://attacker@" + strings.TrimPrefix(ts.URL, "http://"), want: http.StatusForbidden},
		{name: "path", origin: ts.URL + "/foreign", want: http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			headers := http.Header{"Cookie": {"session=" + session.Token}}
			if tc.origin != "" {
				headers.Set("Origin", tc.origin)
			}
			conn := dialTestWebSocket(t, ts.URL+"/ws", headers, nil, tc.want)
			if conn != nil {
				conn.CloseNow()
			}
		})
	}
	expired := s.sessions.Create(-time.Second)
	dialTestWebSocket(t, ts.URL+"/ws", http.Header{"Cookie": {"session=" + expired.Token}}, nil, http.StatusUnauthorized)
}

func issueTestWSTicket(t *testing.T, endpoint, bearer string, want int) (string, time.Time) {
	t.Helper()
	r, err := http.NewRequest(http.MethodPost, endpoint+"/api/v1/ws-ticket", nil)
	if err != nil {
		t.Fatal(err)
	}
	if bearer != "" {
		r.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != want {
		t.Fatalf("ticket status = %d, want %d", resp.StatusCode, want)
	}
	if want != http.StatusOK {
		return "", time.Time{}
	}
	var body struct {
		Ticket    string    `json:"ticket"`
		ExpiresAt time.Time `json:"expiresAt"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.Ticket == "" || body.Ticket == bearer || !body.ExpiresAt.After(time.Now()) || body.ExpiresAt.After(time.Now().Add(31*time.Second)) {
		t.Fatalf("invalid ticket expiry or token: %s", body.ExpiresAt)
	}
	return body.Ticket, body.ExpiresAt
}

func TestWebSocketTicketsAreAuthenticatedSingleUseAndShortLived(t *testing.T) {
	s, _ := newLogTestServer(ServerConfig{Token: "api-bearer-secret"})
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	issueTestWSTicket(t, ts.URL, "", http.StatusUnauthorized)
	issueTestWSTicket(t, ts.URL, "wrong", http.StatusUnauthorized)
	ticket, _ := issueTestWSTicket(t, ts.URL, "api-bearer-secret", http.StatusOK)
	protocols := []string{"ops-tunnel", "ticket." + ticket}
	conn := dialTestWebSocket(t, ts.URL+"/ws", nil, protocols, http.StatusSwitchingProtocols)
	if conn.Subprotocol() != "ops-tunnel" {
		t.Fatalf("negotiated subprotocol = %q", conn.Subprotocol())
	}
	conn.CloseNow()
	dialTestWebSocket(t, ts.URL+"/ws", nil, protocols, http.StatusUnauthorized)

	expired, _, err := s.tickets.issue(time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	dialTestWebSocket(t, ts.URL+"/ws", nil, []string{"ops-tunnel", "ticket." + expired}, http.StatusUnauthorized)
	ticket, _ = issueTestWSTicket(t, ts.URL, "api-bearer-secret", http.StatusOK)
	dialTestWebSocket(t, ts.URL+"/ws?ticket="+ticket, nil, nil, http.StatusUnauthorized)
	dialTestWebSocket(t, ts.URL+"/ws?token=api-bearer-secret", nil, nil, http.StatusUnauthorized)
	dialTestWebSocket(t, ts.URL+"/ws", nil, []string{"ticket." + ticket}, http.StatusUnauthorized)
	dialTestWebSocket(t, ts.URL+"/ws", nil, []string{"ops-tunnel", "ticket." + ticket, "ticket." + ticket}, http.StatusUnauthorized)
	conn = dialTestWebSocket(t, ts.URL+"/ws", nil, []string{"ops-tunnel", "ticket." + ticket}, http.StatusSwitchingProtocols)
	conn.CloseNow()
}

func TestWebSocketTicketCapacityAndExpiryBoundary(t *testing.T) {
	var tickets wsTicketStore
	now := time.Now().UTC()
	first, expiry, err := tickets.issue(now)
	if err != nil {
		t.Fatal(err)
	}
	if tickets.consume(first, expiry) || tickets.consume(first, now) {
		t.Fatal("expired ticket was accepted or reused")
	}
	for range maxWSTickets {
		if _, _, err := tickets.issue(now); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := tickets.issue(now); err == nil {
		t.Fatal("unbounded outstanding tickets")
	}
	ticket, _, err := tickets.issue(expiry)
	if err != nil || !tickets.consume(ticket, expiry) || tickets.consume(ticket, expiry) {
		t.Fatalf("expired capacity was not reclaimed or ticket reused: %v", err)
	}
}

type synchronizedLogBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *synchronizedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(p)
}

func (b *synchronizedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

func TestWebSocketCredentialsNeverAppearInRequestLogs(t *testing.T) {
	var output synchronizedLogBuffer
	previousLogger, previousOutput := slog.Default(), log.Writer()
	slog.SetDefault(slog.New(slog.NewTextHandler(&output, nil)))
	log.SetOutput(&output)
	defer func() { slog.SetDefault(previousLogger); log.SetOutput(previousOutput) }()
	s, _ := newLogTestServer(ServerConfig{Token: "api-bearer-secret"})
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	ticket, _ := issueTestWSTicket(t, ts.URL, "api-bearer-secret", http.StatusOK)
	conn := dialTestWebSocket(t, ts.URL+"/ws", nil, []string{"ops-tunnel", "ticket." + ticket}, http.StatusSwitchingProtocols)
	conn.CloseNow()
	dialTestWebSocket(t, ts.URL+"/ws?token=api-bearer-secret&ticket="+ticket, nil, nil, http.StatusUnauthorized)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	logged := output.String()
	if !strings.Contains(logged, "/ws") || strings.Contains(logged, "api-bearer-secret") || strings.Contains(logged, ticket) || strings.Contains(logged, "ticket.") {
		t.Fatalf("request logs missing or contained credentials: %s", logged)
	}
}
