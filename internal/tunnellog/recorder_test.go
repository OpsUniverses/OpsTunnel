package tunnellog

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

type writeGate struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

type controlledDB struct {
	boltDatabase
	fail   atomic.Bool
	gate   atomic.Pointer[writeGate]
	closed atomic.Bool
}

func (d *controlledDB) Update(fn func(*bolt.Tx) error) error {
	if g := d.gate.Load(); g != nil {
		g.once.Do(func() { close(g.entered) })
		<-g.release
	}
	if d.fail.Load() {
		return errors.New("disk failure at /secret/path password=do-not-report")
	}
	return d.boltDatabase.Update(fn)
}

func (d *controlledDB) Close() error {
	d.closed.Store(true)
	return d.boltDatabase.Close()
}

func openRecorder(t *testing.T) (*Recorder, *controlledDB, string, *slog.LevelVar) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "logs.db")
	s, err := NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	db := &controlledDB{boltDatabase: s.db}
	s.db = db
	level := new(slog.LevelVar)
	r, err := newRecorder(s, level, 1000)
	if err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = r.Close(ctx)
	})
	return r, db, path, level
}

func blockWrites(t *testing.T, db *controlledDB) *writeGate {
	t.Helper()
	g := &writeGate{entered: make(chan struct{}), release: make(chan struct{})}
	db.gate.Store(g)
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(g.release) }) })
	return g
}

func await(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for writer")
	}
}

func awaitError(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for writer result")
		return nil
	}
}

func flush(t *testing.T, r *Recorder) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := r.Flush(ctx); err != nil {
		t.Fatal(err)
	}
}

func queryRecorder(t *testing.T, r *Recorder, tunnelID string, q Query) Page {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	p, err := r.Query(ctx, tunnelID, q)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func live(tunnelID, level, message string) Record {
	return Record{Type: "tunnel.log", TunnelID: tunnelID, Level: level, Message: message}
}

func TestRecorderDynamicLevelAndEventSelection(t *testing.T) {
	r, _, _, level := openRecorder(t)
	for _, e := range []Record{
		{Type: "core.health", TunnelID: "a", Message: "healthy"},
		{Type: "settings.changed", Message: "saved"},
		{Type: "tunnel.log", Level: "info", Message: "missing tunnel"},
		{Type: "tunnel.log", TunnelID: "a", Level: "debug", Message: "debug"},
		{Type: "tunnel.stateChanged", TunnelID: "a", Level: "debug", Message: "starting"},
	} {
		got := r.Accept(e)
		if got.LogID != 0 || got.Type != e.Type || got.TS.IsZero() {
			t.Fatalf("non-recorded event was changed or assigned an ID: %+v", got)
		}
	}
	errorEvent := r.Accept(Record{Type: "tunnel.chainError", TunnelID: "a", Message: "chain failed"})
	if errorEvent.LogID == 0 || errorEvent.Level != "error" {
		t.Fatalf("chain error was not recorded at error level: %+v", errorEvent)
	}
	level.Set(slog.LevelDebug)
	debug := r.Accept(live("a", "debug", "debug enabled"))
	if debug.LogID <= errorEvent.LogID {
		t.Fatalf("runtime level change did not enable debug logging: %+v", debug)
	}
	requireIDs(t, queryRecorder(t, r, "a", Query{}), errorEvent.LogID, debug.LogID)
}

func TestRecorderSanitizesBeforeBroadcastAndSnapshotsMutableFields(t *testing.T) {
	r, _, _, _ := openRecorder(t)
	fields := map[string]any{
		"state":        "before",
		"nested":       map[string]any{"target": "db:5432", "password": "nested-password"},
		"list":         []any{map[string]string{"username": "private-user", "result": "before"}},
		"access_token": "private-token",
	}
	e := live("a", "warn", "failed password=message-password Bearer bearer-secret ssh://private-user:url-password@host")
	e.Fields = fields
	accepted := r.Accept(e)
	if accepted.LogID == 0 || accepted.TS.IsZero() {
		t.Fatal("accepted event did not receive ID and timestamp")
	}
	encoded, err := json.Marshal(accepted)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"nested-password", "private-user", "private-token", "message-password", "bearer-secret", "url-password"} {
		if strings.Contains(string(encoded), secret) {
			t.Fatalf("broadcast still contains credential %q: %s", secret, encoded)
		}
	}
	if fields["access_token"] != "private-token" || fields["nested"].(map[string]any)["password"] != "nested-password" {
		t.Fatal("sanitization mutated the publisher's fields")
	}
	fields["state"] = "mutated"
	fields["nested"].(map[string]any)["target"] = "mutated"
	accepted.Fields["state"] = "mutated returned event"
	accepted.Fields["list"].([]any)[0].(map[string]string)["result"] = "mutated returned nested field"

	safeNested := map[string]any{"state": "safe before"}
	safe := live("a", "info", "safe")
	safe.Fields = map[string]any{"nested": safeNested, "state": "safe before"}
	safeAccepted := r.Accept(safe)
	safeAccepted.Fields["state"] = "shared broadcast fields"
	if safe.Fields["state"] != "shared broadcast fields" {
		t.Fatal("unchanged safe broadcast fields were needlessly copied")
	}
	safeNested["state"] = "mutated safe nested map"
	p := queryRecorder(t, r, "a", Query{})
	requireIDs(t, p, accepted.LogID, safeAccepted.LogID)
	if p.Entries[0].TS != accepted.TS || p.Entries[0].Fields["state"] != "before" || p.Entries[0].Fields["nested"].(map[string]any)["target"] != "db:5432" {
		t.Fatalf("queued record retained mutable publisher fields: %+v", p.Entries[0])
	}
	if p.Entries[0].Fields["list"].([]any)[0].(map[string]any)["result"] != "before" || p.Entries[1].Fields["state"] != "safe before" || p.Entries[1].Fields["nested"].(map[string]any)["state"] != "safe before" {
		t.Fatalf("queued nested snapshot changed: %+v", p.Entries)
	}
}

func TestRecorderQueueSaturationDoesNotBlockAndDropsSettle(t *testing.T) {
	r, db, _, _ := openRecorder(t)
	g := blockWrites(t, db)
	first := r.Accept(live("a", "info", "in flight"))
	flushed := make(chan error, 1)
	go func() { flushed <- r.Flush(context.Background()) }()
	await(t, g.entered)

	accepted := make(chan uint64, 1)
	go func() {
		var last uint64
		for range 1032 {
			last = r.Accept(live("a", "info", "queued")).LogID
		}
		accepted <- last
	}()
	var last uint64
	select {
	case last = <-accepted:
	case <-time.After(3 * time.Second):
		t.Fatal("Accept blocked behind disk I/O or a full queue")
	}
	if last <= first.LogID || r.Status().Dropped != 8 {
		t.Fatalf("overflow was not explicitly accounted: last=%d status=%+v", last, r.Status())
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.Flush(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled flush error = %v", err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
	if err := r.Flush(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked flush did not respect its deadline: %v", err)
	}
	cancel()
	db.gate.Store(nil)
	g.release <- struct{}{}
	if err := awaitError(t, flushed); err != nil {
		t.Fatal(err)
	}
	flush(t, r)
	zero := uint64(0)
	q := Query{After: &zero, Limit: 500}
	count := 0
	var p Page
	for {
		p = queryRecorder(t, r, "a", q)
		count += len(p.Entries)
		if !p.HasMore {
			break
		}
		q.After = p.NextAfter
	}
	if count != 1025 || p.Cursor != strconv.FormatUint(last, 10) || r.Status().Dropped != 8 {
		t.Fatalf("settled overflow boundary or persisted count incorrect: count=%d page=%+v status=%+v", count, p, r.Status())
	}
}

func TestRecorderQueryCursorCannotCrossConcurrentPendingWrites(t *testing.T) {
	r, db, _, _ := openRecorder(t)
	g := blockWrites(t, db)
	first := r.Accept(live("a", "info", "first"))
	flushed := make(chan error, 1)
	go func() { flushed <- r.Flush(context.Background()) }()
	await(t, g.entered)
	zero := uint64(0)
	type result struct {
		p   Page
		err error
	}
	queried := make(chan result, 1)
	go func() {
		p, err := r.Query(context.Background(), "a", Query{After: &zero, Limit: 1})
		queried <- result{p, err}
	}()
	// The writer is blocked, so observing this wake proves Query captured its
	// barrier before the two later publications, without scheduler timing.
	await(t, r.flushWake)
	r.flushWake <- struct{}{}
	second := r.Accept(live("a", "info", "second"))
	other := r.Accept(live("b", "info", "other tunnel"))
	db.gate.Store(nil)
	g.release <- struct{}{}
	select {
	case got := <-queried:
		if got.err != nil {
			t.Fatal(got.err)
		}
		requireIDs(t, got.p, first.LogID)
		if got.p.HasMore || got.p.Cursor != strconv.FormatUint(first.LogID, 10) {
			t.Fatalf("query crossed its settled snapshot: %+v", got.p)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("query did not pass its flush barrier")
	}
	if err := awaitError(t, flushed); err != nil {
		t.Fatal(err)
	}
	p := queryRecorder(t, r, "a", Query{After: &first.LogID})
	requireIDs(t, p, second.LogID)
	if p.HasMore || p.Cursor != strconv.FormatUint(other.LogID, 10) {
		t.Fatalf("catch-up did not include the global settled boundary: %+v", p)
	}
}

func TestRecorderWriteFailureIsExplicitAndCanRecover(t *testing.T) {
	r, db, _, _ := openRecorder(t)
	db.fail.Store(true)
	lost := r.Accept(live("a", "error", "not committed"))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := r.Flush(ctx); err == nil {
		t.Fatal("failed batch was reported as flushed")
	}
	status := r.Status()
	if status.Available || status.Dropped != 1 || status.Error == "" || strings.Contains(status.Error, "secret") || strings.Contains(status.Error, "password") {
		t.Fatalf("failure status is missing or leaked details: %+v", status)
	}
	if _, err := r.Query(ctx, "a", Query{}); err == nil {
		t.Fatal("write failure was hidden as an empty query")
	}
	db.fail.Store(false)
	kept := r.Accept(live("a", "info", "recovered"))
	flush(t, r)
	p := queryRecorder(t, r, "a", Query{})
	requireIDs(t, p, kept.LogID)
	if kept.LogID <= lost.LogID || !r.Status().Available || r.Status().Dropped != 1 {
		t.Fatalf("recovery did not preserve explicit loss accounting: %+v", r.Status())
	}
}

func TestRecorderCloseDrainsBeforeDatabaseClose(t *testing.T) {
	r, db, path, _ := openRecorder(t)
	first := r.Accept(live("a", "info", "one"))
	second := r.Accept(live("a", "info", "two"))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if !db.closed.Load() {
		t.Fatal("Close returned before closing the owned database")
	}
	s, err := NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	requireIDs(t, queryStore(t, s, "a", Query{}), first.LogID, second.LogID)
	if err := r.Close(ctx); err != nil {
		t.Fatalf("repeated Close error = %v", err)
	}
}

func TestRecorderCloseTimeoutLeavesDatabaseWithWriter(t *testing.T) {
	r, db, path, _ := openRecorder(t)
	g := blockWrites(t, db)
	accepted := r.Accept(live("a", "info", "pending"))
	flushed := make(chan error, 1)
	go func() { flushed <- r.Flush(context.Background()) }()
	await(t, g.entered)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	err := r.Close(ctx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "1") || db.closed.Load() {
		t.Fatalf("close timeout lost pending count or closed an in-use database: %v, closed=%v", err, db.closed.Load())
	}
	if r.Status().Available {
		t.Fatal("closing recorder still reports available")
	}
	db.gate.Store(nil)
	g.release <- struct{}{}
	ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	_ = awaitError(t, flushed)
	s, err := NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	requireIDs(t, queryStore(t, s, "a", Query{}), accepted.LogID)
}

func TestRecorderRestartDoesNotReusePublishedUncommittedIDs(t *testing.T) {
	r, db, path, level := openRecorder(t)
	db.fail.Store(true)
	published := r.Accept(live("a", "info", "published but lost"))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := r.Close(ctx); err == nil {
		t.Fatal("Close hid a failed final batch")
	}
	s, err := NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := newRecorder(s, level, 1000)
	if err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
	defer restarted.Close(ctx)
	next := restarted.Accept(live("a", "info", "new process"))
	if next.LogID <= published.LogID {
		t.Fatalf("restart reused a published ID: old=%d new=%d", published.LogID, next.LogID)
	}
	requireIDs(t, queryRecorder(t, restarted, "a", Query{}), next.LogID)
}

func TestRecorderOpenFailureStillProvidesLiveIDs(t *testing.T) {
	path := t.TempDir()
	floor := uint64(time.Now().UnixNano())
	r, err := NewRecorder(path, nil)
	if err == nil || r == nil {
		t.Fatalf("open failure must return usable degraded recorder and error: %v, %v", r, err)
	}
	defer r.Close(context.Background())
	e := r.Accept(live("a", "info", "still broadcast"))
	if e.LogID < floor || e.TS.IsZero() {
		t.Fatalf("degraded recorder did not provide a live ID/timestamp: %+v", e)
	}
	if status := r.Status(); status.Available || status.Error == "" || strings.Contains(status.Error, path) || status.Dropped != 1 {
		t.Fatalf("invalid degraded status: %+v", status)
	}
	if err := r.Flush(context.Background()); err == nil {
		t.Fatal("degraded Flush succeeded")
	}
	if _, err := r.Query(context.Background(), "a", Query{}); err == nil {
		t.Fatal("degraded Query hid the database failure")
	}
}

func TestRecorderIDReservationExhaustionIsNonblockingAndRecovers(t *testing.T) {
	r, db, _, _ := openRecorder(t)
	g := blockWrites(t, db)
	r.mu.Lock()
	oldEnd := r.reservedUntil
	r.nextID = oldEnd - 1
	r.mu.Unlock()
	lastReserved := r.Accept(live("a", "info", "last reserved ID"))
	await(t, g.entered)
	rejected := make(chan Record, 1)
	go func() { rejected <- r.Accept(live("a", "info", "reservation unavailable")) }()
	select {
	case e := <-rejected:
		if e.LogID != 0 || r.Status().Dropped != 1 || r.Status().Available {
			t.Fatalf("exhausted reservation published an unprotected ID: %+v, %+v", e, r.Status())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Accept performed synchronous reservation I/O")
	}
	db.gate.Store(nil)
	g.release <- struct{}{}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for {
		r.mu.Lock()
		renewed, changed := r.reservedUntil > oldEnd, r.changed
		r.mu.Unlock()
		if renewed {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal("asynchronous reservation did not recover")
		}
	}
	next := r.Accept(live("a", "info", "new reservation"))
	if next.LogID <= lastReserved.LogID || next.LogID == 0 {
		t.Fatalf("renewed reservation reused an ID: old=%d new=%d", lastReserved.LogID, next.LogID)
	}
	requireIDs(t, queryRecorder(t, r, "a", Query{}), lastReserved.LogID, next.LogID)
}
