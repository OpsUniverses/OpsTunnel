package tunnellog

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func openStore(t *testing.T) *Store {
	t.Helper()
	s, err := NewStore(filepath.Join(t.TempDir(), "logs.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func record(id uint64, tunnelID, level string, ts time.Time) Record {
	return Record{LogID: id, Type: "tunnel.log", TunnelID: tunnelID, Level: level, TS: ts, Message: "listening"}
}

func requireIDs(t *testing.T, p Page, want ...uint64) {
	t.Helper()
	got := make([]uint64, len(p.Entries))
	for i, e := range p.Entries {
		got[i] = e.LogID
	}
	if len(got) != len(want) || (len(got) != 0 && !reflect.DeepEqual(got, want)) {
		t.Fatalf("entry IDs = %v, want %v", got, want)
	}
}

func queryStore(t *testing.T, s *Store, tunnelID string, q Query) Page {
	t.Helper()
	p, err := s.Query(context.Background(), tunnelID, q)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestStoreRestartSameTimestampAndTunnelIsolation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "logs.db")
	s, err := NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Now().UTC().Truncate(time.Second)
	if err := s.appendBatch([]Record{
		record(1, "a", "info", ts),
		record(2, "ab", "error", ts),
		record(3, "a", "info", ts),
		record(4, "a:other", "info", ts),
		record(5, "a", "info", ts),
	}); err != nil {
		t.Fatal(err)
	}
	latest := queryStore(t, s, "a", Query{Limit: 2})
	requireIDs(t, latest, 3, 5)
	if !latest.HasMore || latest.NextBefore == nil || *latest.NextBefore != 3 || latest.NextAfter != nil || latest.Cursor != "5" {
		t.Fatalf("unexpected latest pagination: %+v", latest)
	}
	before := uint64(3)
	requireIDs(t, queryStore(t, s, "a", Query{Limit: 2, Before: &before}), 1)
	after := uint64(1)
	forward := queryStore(t, s, "a", Query{Limit: 2, After: &after})
	requireIDs(t, forward, 3, 5)
	if forward.HasMore || forward.NextAfter == nil || *forward.NextAfter != 5 || forward.NextBefore != nil {
		t.Fatalf("unexpected forward pagination: %+v", forward)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	requireIDs(t, queryStore(t, s, "a", Query{}), 1, 3, 5)
	requireIDs(t, queryStore(t, s, "ab", Query{}), 2)
	first, _, _, err := s.reserveIDs(0, 10)
	if err != nil || first <= 5 {
		t.Fatalf("reserved first ID = %d, error = %v; must exceed persisted IDs", first, err)
	}
}

func TestStoreFiltersHalfOpenTimeRangeAndEmptyCursor(t *testing.T) {
	s := openStore(t)
	ts := time.Now().UTC().Truncate(time.Second)
	if err := s.appendBatch([]Record{
		record(1, "a", "info", ts.Add(-time.Second)),
		record(2, "a", "warn", ts),
		record(3, "a", "error", ts),
		record(4, "a", "warn", ts.Add(time.Second)),
		record(5, "a", "warn", ts.Add(2*time.Second)),
		record(6, "b", "warn", ts),
	}); err != nil {
		t.Fatal(err)
	}
	zero := uint64(0)
	p := queryStore(t, s, "a", Query{Limit: 1, After: &zero, Level: "warn", From: ts, To: ts.Add(2 * time.Second)})
	requireIDs(t, p, 2)
	if !p.HasMore || p.NextAfter == nil || *p.NextAfter != 2 || p.Cursor != "6" {
		t.Fatalf("unexpected filtered pagination: %+v", p)
	}
	after := uint64(2)
	p = queryStore(t, s, "a", Query{Limit: 1, After: &after, Level: "warn", From: ts, To: ts.Add(2 * time.Second)})
	requireIDs(t, p, 4)
	if p.HasMore {
		t.Fatal("exclusive upper time boundary leaked into the page")
	}
	empty := queryStore(t, s, "missing", Query{After: &zero})
	requireIDs(t, empty)
	if empty.Entries == nil || empty.Cursor != "6" || empty.NextBefore != nil || empty.NextAfter != nil || empty.HasMore {
		t.Fatalf("empty page lost global catch-up boundary: %+v", empty)
	}
}

func TestStoreBeforePageUnaffectedByLaterCommits(t *testing.T) {
	s := openStore(t)
	ts := time.Now().UTC()
	if err := s.appendBatch([]Record{record(1, "a", "info", ts), record(2, "a", "info", ts), record(3, "a", "info", ts)}); err != nil {
		t.Fatal(err)
	}
	latest := queryStore(t, s, "a", Query{Limit: 2})
	requireIDs(t, latest, 2, 3)
	if err := s.appendBatch([]Record{record(4, "a", "info", ts)}); err != nil {
		t.Fatal(err)
	}
	older := queryStore(t, s, "a", Query{Limit: 2, Before: latest.NextBefore})
	requireIDs(t, older, 1)
	if older.HasMore {
		t.Fatal("later commits changed older-page exhaustion")
	}
}

func TestStoreStartupAndPeriodicAgePruningKeepWatermark(t *testing.T) {
	path := filepath.Join(t.TempDir(), "logs.db")
	s, err := NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := s.appendBatch([]Record{
		record(1, "a", "info", now.Add(-8*24*time.Hour)),
		record(2, "b", "info", now),
		record(3, "a", "info", now.Add(-9*24*time.Hour)),
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if s != nil {
			_ = s.Close()
		}
	}()
	requireIDs(t, queryStore(t, s, "a", Query{}))
	requireIDs(t, queryStore(t, s, "b", Query{}), 2)
	_, reservedUntil, _, err := s.reserveIDs(0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.prune(now.Add(8 * 24 * time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	p := queryStore(t, s, "b", Query{})
	requireIDs(t, p)
	if p.Cursor != "3" {
		t.Fatalf("pruning reset settled watermark: %q", p.Cursor)
	}
	first, _, _, err := s.reserveIDs(0, 10)
	if err != nil || first <= reservedUntil {
		t.Fatalf("pruning/reopen reset allocated watermark: first=%d, old reservation=%d, err=%v", first, reservedUntil, err)
	}
}

func TestStoreCountCapIsEnforcedByCommit(t *testing.T) {
	s := openStore(t)
	ts := time.Now().UTC()
	entries := make([]Record, 100001)
	for i := range entries {
		entries[i] = record(uint64(i+1), "a", "info", ts)
	}
	if err := s.appendBatch(entries); err != nil {
		t.Fatal(err)
	}
	zero := uint64(0)
	earliest := queryStore(t, s, "a", Query{Limit: 1, After: &zero})
	requireIDs(t, earliest, 2)
	before := uint64(2)
	requireIDs(t, queryStore(t, s, "a", Query{Before: &before}))
	requireIDs(t, queryStore(t, s, "a", Query{Limit: 1}), 100001)
}

func TestStoreQueryCancellationAndInvalidBounds(t *testing.T) {
	s := openStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.Query(ctx, "a", Query{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled query error = %v", err)
	}
	zero := uint64(0)
	for _, q := range []Query{{Limit: -1}, {Limit: 501}, {Before: &zero, After: &zero}} {
		if _, err := s.Query(context.Background(), "a", q); err == nil {
			t.Fatalf("invalid query succeeded: %+v", q)
		}
	}
}

func TestPageJSONUsesLosslessDecimalStrings(t *testing.T) {
	id := uint64(9007199254740993)
	p := Page{Entries: []Record{{LogID: id}}, NextBefore: &id, Cursor: "9007199254740993"}
	encoded, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	text := string(encoded)
	for _, want := range []string{`"logId":"9007199254740993"`, `"nextBefore":"9007199254740993"`, `"nextAfter":null`, `"cursor":"9007199254740993"`} {
		if !strings.Contains(text, want) {
			t.Fatalf("page JSON %s does not contain %s", text, want)
		}
	}
}
