package tunnellog

import (
	"errors"
	"time"
)

var (
	ErrUnavailable  = errors.New("tunnel log persistence unavailable")
	ErrClosed       = errors.New("tunnel log recorder closed")
	ErrInvalidQuery = errors.New("invalid tunnel log query")

	errCorrupt = errors.New("invalid tunnel log database")
	errRecord  = errors.New("invalid tunnel log record")
	errIDs     = errors.New("tunnel log ID reservation exhausted")
)

type Record struct {
	LogID    uint64         `json:"logId,omitempty,string"`
	Type     string         `json:"type"`
	TunnelID string         `json:"tunnelId,omitempty"`
	Level    string         `json:"level,omitempty"`
	TS       time.Time      `json:"ts"`
	Message  string         `json:"message"`
	Fields   map[string]any `json:"fields,omitempty"`
}

type Query struct {
	Limit         int
	Before, After *uint64
	Level         string
	From, To      time.Time
}

type Page struct {
	Entries    []Record `json:"entries"`
	HasMore    bool     `json:"hasMore"`
	NextBefore *uint64  `json:"nextBefore,string"`
	NextAfter  *uint64  `json:"nextAfter,string"`
	Cursor     string   `json:"cursor"`
}

type Status struct {
	Available bool   `json:"available"`
	Dropped   uint64 `json:"dropped"`
	Error     string `json:"error,omitempty"`
}

func (q Query) normalized() (Query, error) {
	if q.Limit == 0 {
		q.Limit = 200
	}
	if q.Limit < 1 || q.Limit > 500 || (q.Before != nil && q.After != nil) {
		return q, ErrInvalidQuery
	}
	switch q.Level {
	case "", "debug", "info", "warn", "error":
	default:
		return q, ErrInvalidQuery
	}
	if !q.From.IsZero() && !q.To.IsZero() && !q.From.Before(q.To) {
		return q, ErrInvalidQuery
	}
	return q, nil
}
