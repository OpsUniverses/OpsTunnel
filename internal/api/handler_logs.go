package api

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/maxzhang666/ops-tunnel/internal/tunnellog"
)

const logQueryTimeout = 5 * time.Second

type logHistoryResponse struct {
	Entries    []tunnellog.Record `json:"entries"`
	HasMore    bool               `json:"hasMore"`
	NextBefore *uint64            `json:"nextBefore,string"`
	NextAfter  *uint64            `json:"nextAfter,string"`
	Cursor     string             `json:"cursor"`
	Status     tunnellog.Status   `json:"status"`
}

type logHistoryError struct {
	Error  string           `json:"error"`
	Status tunnellog.Status `json:"status"`
}

func (s *Server) getTunnelLogs(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	s.mu.RLock()
	found := false
	for i := range s.data.Tunnels {
		if s.data.Tunnels[i].ID == id {
			found = true
			break
		}
	}
	s.mu.RUnlock()
	if !found {
		writeNotFound(w, "tunnel", id)
		return
	}

	query, valid := parseLogQuery(r.URL.RawQuery)
	if !valid {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: "invalid_log_query"})
		return
	}
	if s.cfg.Logs == nil {
		writeJSON(w, http.StatusServiceUnavailable, logHistoryError{
			Error: "logs_unavailable", Status: tunnellog.Status{Error: "logs_unavailable"},
		})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), logQueryTimeout)
	defer cancel()
	page, err := s.cfg.Logs.Query(ctx, id, query)
	status := s.cfg.Logs.Status()
	if err != nil {
		code := http.StatusInternalServerError
		if !status.Available {
			code = http.StatusServiceUnavailable
		}
		writeJSON(w, code, logHistoryError{Error: "logs_unavailable", Status: status})
		return
	}
	if page.Entries == nil {
		page.Entries = []tunnellog.Record{}
	}
	writeJSON(w, http.StatusOK, DataResponse{Data: logHistoryResponse{
		Entries: page.Entries, HasMore: page.HasMore, NextBefore: page.NextBefore,
		NextAfter: page.NextAfter, Cursor: page.Cursor, Status: status,
	}})
}

func parseLogQuery(raw string) (tunnellog.Query, bool) {
	query := tunnellog.Query{Limit: 200}
	values, err := url.ParseQuery(raw)
	if err != nil {
		return query, false
	}
	for name, value := range values {
		switch name {
		case "limit", "before", "after", "level", "from", "to":
		default:
			return query, false
		}
		if len(value) != 1 || value[0] == "" {
			return query, false
		}
	}
	if values.Has("before") && values.Has("after") {
		return query, false
	}
	if values.Has("limit") {
		limit, valid := parseLogCursor(values.Get("limit"))
		if !valid || limit < 1 || limit > 500 {
			return query, false
		}
		query.Limit = int(limit)
	}
	if values.Has("before") {
		cursor, valid := parseLogCursor(values.Get("before"))
		if !valid {
			return query, false
		}
		query.Before = &cursor
	}
	if values.Has("after") {
		cursor, valid := parseLogCursor(values.Get("after"))
		if !valid {
			return query, false
		}
		query.After = &cursor
	}
	if values.Has("level") {
		query.Level = values.Get("level")
		switch query.Level {
		case "debug", "info", "warn", "error":
		default:
			return query, false
		}
	}
	if values.Has("from") {
		query.From, err = time.Parse(time.RFC3339, values.Get("from"))
		if err != nil {
			return query, false
		}
		query.From = query.From.UTC()
	}
	if values.Has("to") {
		query.To, err = time.Parse(time.RFC3339, values.Get("to"))
		if err != nil {
			return query, false
		}
		query.To = query.To.UTC()
	}
	if values.Has("from") && values.Has("to") && !query.From.Before(query.To) {
		return query, false
	}
	return query, true
}

func parseLogCursor(value string) (uint64, bool) {
	if value == "" {
		return 0, false
	}
	for _, digit := range value {
		if digit < '0' || digit > '9' {
			return 0, false
		}
	}
	cursor, err := strconv.ParseUint(value, 10, 64)
	return cursor, err == nil
}
