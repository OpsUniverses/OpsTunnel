package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/maxzhang666/ops-tunnel/internal/config"
	"github.com/maxzhang666/ops-tunnel/internal/engine"
	"github.com/maxzhang666/ops-tunnel/internal/tunnellog"
)

type logQueryFixture struct {
	query  func(context.Context, string, tunnellog.Query) (tunnellog.Page, error)
	status tunnellog.Status
}

func (f logQueryFixture) Query(ctx context.Context, id string, q tunnellog.Query) (tunnellog.Page, error) {
	return f.query(ctx, id, q)
}

func (f logQueryFixture) Status() tunnellog.Status { return f.status }

func newLogTestServer(cfg ServerConfig) (*Server, engine.EventBus) {
	data := config.NewConfig()
	data.Tunnels = []config.Tunnel{{ID: "t1"}, {ID: "t2"}}
	bus := engine.NewEventBus()
	return NewServer(cfg, nil, data, engine.NewEngine(data, bus, nil), bus, nil), bus
}

func requestLogHistory(s *Server, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	return w
}

func TestLogHistoryRejectsInvalidFilters(t *testing.T) {
	s, _ := newLogTestServer(ServerConfig{Logs: logQueryFixture{
		status: tunnellog.Status{Available: true},
		query: func(context.Context, string, tunnellog.Query) (tunnellog.Page, error) {
			t.Fatal("invalid query reached persistence")
			return tunnellog.Page{}, nil
		},
	}})
	for _, query := range []string{
		"limit=", "limit=0", "limit=501", "limit=-1", "limit=1.5", "limit=%2B2", "limit=1e2", "limit=2&limit=3",
		"before=", "before=-1", "before=1.5", "before=%2B1", "before=18446744073709551616", "before=0&after=0",
		"after=", "after=nope", "after=1&after=2", "level=", "level=trace", "level=INFO", "level=info&level=warn",
		"from=", "to=yesterday", "from=2026-12-10", "from=2026-12-10T00:00:00Z&to=2026-12-10T00:00:00Z",
		"from=2026-12-10T01:00:00Z&to=2026-12-10T00:00:00Z", "limit=%ZZ",
	} {
		t.Run(query, func(t *testing.T) {
			w := requestLogHistory(s, "/api/v1/tunnels/t1/logs?"+query)
			if w.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, body = %s", w.Code, w.Body)
			}
		})
	}
}

func TestLogHistoryNormalizesFiltersAndPreservesLargeCursors(t *testing.T) {
	before := uint64(18446744073709551615)
	first := uint64(9007199254740993)
	s, _ := newLogTestServer(ServerConfig{Logs: logQueryFixture{
		status: tunnellog.Status{Available: true, Dropped: 3},
		query: func(_ context.Context, id string, q tunnellog.Query) (tunnellog.Page, error) {
			if id != "t1" || q.Limit != 500 || q.Before == nil || *q.Before != before || q.After != nil || q.Level != "debug" {
				t.Fatalf("query = %s %+v", id, q)
			}
			if q.From.Format(time.RFC3339) != "2026-12-09T23:00:00Z" || q.To.Format(time.RFC3339) != "2026-12-10T00:00:00Z" {
				t.Fatalf("time range = %s .. %s", q.From, q.To)
			}
			return tunnellog.Page{
				Entries: []tunnellog.Record{{LogID: first, TunnelID: id, Type: "tunnel.log", Level: "debug", Message: "connected"}},
				HasMore: true, NextBefore: &first, NextAfter: &first, Cursor: "18446744073709551615",
			}, nil
		},
	}})
	w := requestLogHistory(s, "/api/v1/tunnels/t1/logs?limit=500&before=18446744073709551615&level=debug&from=2026-12-10T01%3A00%3A00%2B02%3A00&to=2026-12-10T02%3A00%3A00%2B02%3A00")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	var body struct {
		Data struct {
			Entries []struct {
				LogID string `json:"logId"`
			} `json:"entries"`
			HasMore    bool             `json:"hasMore"`
			NextBefore string           `json:"nextBefore"`
			NextAfter  string           `json:"nextAfter"`
			Cursor     string           `json:"cursor"`
			Status     tunnellog.Status `json:"status"`
		} `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Data.Entries) != 1 || body.Data.Entries[0].LogID != "9007199254740993" || body.Data.NextBefore != "9007199254740993" || body.Data.NextAfter != "9007199254740993" || body.Data.Cursor != "18446744073709551615" || !body.Data.HasMore || body.Data.Status.Dropped != 3 {
		t.Fatalf("response = %s", w.Body)
	}
}

func TestLogHistoryFiltersTimeBoundariesAndPages(t *testing.T) {
	level := new(slog.LevelVar)
	level.Set(slog.LevelDebug)
	recorder, err := tunnellog.NewRecorder(filepath.Join(t.TempDir(), "logs.db"), level)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := recorder.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	from := time.Now().UTC().Truncate(time.Second).Add(-time.Minute)
	to := from.Add(2 * time.Second)
	var ids []uint64
	for _, event := range []tunnellog.Record{
		{TunnelID: "t1", Level: "info", TS: from.Add(-time.Second), Message: "older"},
		{TunnelID: "t1", Level: "info", TS: from, Message: "inclusive"},
		{TunnelID: "t1", Level: "warn", TS: from.Add(time.Second), Message: "other severity"},
		{TunnelID: "t1", Level: "info", TS: to, Message: "exclusive"},
		{TunnelID: "t2", Level: "info", TS: from, Message: "other tunnel"},
	} {
		event.Type = "tunnel.log"
		accepted := recorder.Accept(event)
		ids = append(ids, accepted.LogID)
	}
	s, _ := newLogTestServer(ServerConfig{Logs: recorder})
	type historyPage struct {
		Entries    []tunnellog.Record `json:"entries"`
		HasMore    bool               `json:"hasMore"`
		NextBefore *string            `json:"nextBefore"`
		NextAfter  *string            `json:"nextAfter"`
		Cursor     string             `json:"cursor"`
	}
	read := func(query string) historyPage {
		t.Helper()
		w := requestLogHistory(s, "/api/v1/tunnels/t1/logs?"+query)
		if w.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", w.Code, w.Body)
		}
		var body struct {
			Data historyPage `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return body.Data
	}
	filtered := read("level=info&from=" + url.QueryEscape(from.Format(time.RFC3339)) + "&to=" + url.QueryEscape(to.Format(time.RFC3339)))
	if len(filtered.Entries) != 1 || filtered.Entries[0].Message != "inclusive" {
		t.Fatalf("filtered entries = %+v", filtered.Entries)
	}
	latest := read("limit=2")
	if len(latest.Entries) != 2 || latest.Entries[0].LogID != ids[2] || latest.Entries[1].LogID != ids[3] || !latest.HasMore || latest.NextBefore == nil {
		t.Fatalf("latest = %+v", latest)
	}
	older := read("limit=2&before=" + *latest.NextBefore)
	if len(older.Entries) != 2 || older.Entries[0].LogID != ids[0] || older.Entries[1].LogID != ids[1] || older.HasMore {
		t.Fatalf("older = %+v", older)
	}
	forward := read("limit=1&after=0")
	if len(forward.Entries) != 1 || forward.Entries[0].LogID != ids[0] || !forward.HasMore || forward.NextAfter == nil || *forward.NextAfter != strconv.FormatUint(ids[0], 10) {
		t.Fatalf("forward = %+v", forward)
	}
}

func TestLogHistoryDefaultsAndEmptyPageHaveBoundedQueryContext(t *testing.T) {
	s, _ := newLogTestServer(ServerConfig{Logs: logQueryFixture{
		status: tunnellog.Status{Available: true},
		query: func(ctx context.Context, _ string, q tunnellog.Query) (tunnellog.Page, error) {
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) > 5*time.Second {
				t.Fatal("history query has no short server deadline")
			}
			if q.Limit != 200 || q.After == nil || *q.After != 0 || q.Before != nil {
				t.Fatalf("query = %+v", q)
			}
			return tunnellog.Page{Cursor: "0"}, nil
		},
	}})
	w := requestLogHistory(s, "/api/v1/tunnels/t1/logs?after=0")
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	var body struct {
		Data struct {
			Entries    []tunnellog.Record `json:"entries"`
			NextBefore *string            `json:"nextBefore"`
			NextAfter  *string            `json:"nextAfter"`
			Cursor     string             `json:"cursor"`
		} `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Data.Entries == nil || len(body.Data.Entries) != 0 || body.Data.NextBefore != nil || body.Data.NextAfter != nil || body.Data.Cursor != "0" {
		t.Fatalf("empty page = %s", w.Body)
	}
}

func TestLogHistoryRequiresAuthenticationAndExistingTunnel(t *testing.T) {
	s, _ := newLogTestServer(ServerConfig{Token: "history-token"})
	w := requestLogHistory(s, "/api/v1/tunnels/t1/logs")
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d", w.Code)
	}
	r := httptest.NewRequest(http.MethodGet, "/api/v1/tunnels/missing/logs", nil)
	r.Header.Set("Authorization", "Bearer history-token")
	w = httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), `"not_found"`) {
		t.Fatalf("missing tunnel = %d %s", w.Code, w.Body)
	}
}

func TestLogHistoryReportsFailuresWithoutLeakingDetails(t *testing.T) {
	for _, tc := range []struct {
		name    string
		logs    TunnelLogAPI
		code    int
		dropped uint64
	}{
		{name: "not configured", code: http.StatusServiceUnavailable},
		{name: "unavailable", logs: logQueryFixture{
			status: tunnellog.Status{Available: false, Dropped: 7, Error: "writer_failed"},
			query: func(context.Context, string, tunnellog.Query) (tunnellog.Page, error) {
				return tunnellog.Page{}, errors.New("store unavailable")
			},
		}, code: http.StatusServiceUnavailable, dropped: 7},
		{name: "query failed", logs: logQueryFixture{
			status: tunnellog.Status{Available: true, Dropped: 2},
			query: func(context.Context, string, tunnellog.Query) (tunnellog.Page, error) {
				return tunnellog.Page{}, errors.New("/private/data/logs.db: secret-record-value")
			},
		}, code: http.StatusInternalServerError, dropped: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := newLogTestServer(ServerConfig{Logs: tc.logs})
			w := requestLogHistory(s, "/api/v1/tunnels/t1/logs")
			if w.Code != tc.code {
				t.Fatalf("status = %d, body = %s", w.Code, w.Body)
			}
			var body struct {
				Error  string            `json:"error"`
				Status *tunnellog.Status `json:"status"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body.Error != "logs_unavailable" || body.Status == nil || body.Status.Dropped != tc.dropped || strings.Contains(w.Body.String(), "/private/") || strings.Contains(w.Body.String(), "secret-record-value") {
				t.Fatalf("response = %s", w.Body)
			}
		})
	}
}

func TestLogHistoryRecoversAfterReadFailure(t *testing.T) {
	logs := &logQueryFixture{status: tunnellog.Status{Available: false, Dropped: 3, Error: "read_failed"}}
	logs.query = func(context.Context, string, tunnellog.Query) (tunnellog.Page, error) {
		logs.status = tunnellog.Status{Available: true, Dropped: 3}
		return tunnellog.Page{
			Entries: []tunnellog.Record{{LogID: 7, TunnelID: "t1", Type: "tunnel.log", Message: "recovered"}},
			Cursor:  "7",
		}, nil
	}
	s, _ := newLogTestServer(ServerConfig{Logs: logs})
	w := requestLogHistory(s, "/api/v1/tunnels/t1/logs")
	if w.Code != http.StatusOK {
		t.Fatalf("recovering query status = %d, body = %s", w.Code, w.Body)
	}
	var body struct {
		Data struct {
			Entries []tunnellog.Record `json:"entries"`
			Status  tunnellog.Status   `json:"status"`
		} `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Data.Entries) != 1 || body.Data.Entries[0].Message != "recovered" || !body.Data.Status.Available || body.Data.Status.Dropped != 3 || body.Data.Status.Error != "" {
		t.Fatalf("recovered history = %s", w.Body)
	}
}
