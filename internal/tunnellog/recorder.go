package tunnellog

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"
)

const (
	queueSize         = 1024
	batchSize         = 128
	batchInterval     = 250 * time.Millisecond
	pruneInterval     = time.Minute
	idReservationSize = uint64(1 << 32)
	idRenewThreshold  = idReservationSize / 2
)

const (
	failureInit = uint32(1 << iota)
	failureWrite
	failureReserve
	failurePrune
	failureRead
	failureClose
)

type Recorder struct {
	store *Store
	level *slog.LevelVar

	mu            sync.Mutex
	queue         chan Record
	flushWake     chan struct{}
	reserveWake   chan struct{}
	reportWake    chan struct{}
	stop          chan struct{}
	done          chan struct{}
	changed       chan struct{}
	closing       bool
	closeErr      error
	nextID        uint64
	reservedUntil uint64
	latestID      uint64
	settledID     uint64
	pending       uint64
	dropped       uint64
	failures      uint32
	failureEpoch  uint64
	overflow      bool
}

// A non-nil recorder is also returned on initialization failure: live events
// retain IDs, but persistence, Flush and Query explicitly remain unavailable.
func NewRecorder(path string, level *slog.LevelVar) (*Recorder, error) {
	s, err := NewStore(path)
	if err == nil {
		var r *Recorder
		r, err = newRecorder(s, level, uint64(time.Now().UnixNano()))
		if err == nil {
			return r, nil
		}
		_ = s.Close()
	}
	r := recorderState(nil, level)
	r.nextID = uint64(time.Now().UnixNano())
	r.reservedUntil = math.MaxUint64
	r.failures = failureInit
	go r.run()
	return r, ErrUnavailable
}

func recorderState(s *Store, level *slog.LevelVar) *Recorder {
	if level == nil {
		level = new(slog.LevelVar)
	}
	return &Recorder{
		store: s, level: level,
		queue: make(chan Record, queueSize), flushWake: make(chan struct{}, 1),
		reserveWake: make(chan struct{}, 1), reportWake: make(chan struct{}, 1),
		stop: make(chan struct{}), done: make(chan struct{}), changed: make(chan struct{}),
	}
}

func newRecorder(s *Store, level *slog.LevelVar, floor uint64) (*Recorder, error) {
	first, last, settled, err := s.reserveIDs(floor, idReservationSize)
	if err != nil {
		return nil, ErrUnavailable
	}
	r := recorderState(s, level)
	r.nextID, r.reservedUntil = first-1, last
	r.latestID, r.settledID = settled, settled
	go r.run()
	return r, nil
}

func (r *Recorder) Accept(e Record) Record {
	e.LogID = 0
	if e.TS.IsZero() {
		e.TS = time.Now().UTC()
	} else {
		e.TS = e.TS.UTC()
	}
	e.Message = sanitizeText(e.Message)
	e.Fields = sanitizeFields(e.Fields)
	if e.TunnelID == "" || !persistedType(e.Type) {
		return e
	}
	level := eventLevel(e)
	switch level {
	case slog.LevelDebug:
		e.Level = "debug"
	case slog.LevelWarn:
		e.Level = "warn"
	case slog.LevelError:
		e.Level = "error"
	default:
		e.Level = "info"
	}
	if level < r.level.Level() {
		return e
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closing {
		return e
	}
	if r.nextID == r.reservedUntil {
		r.dropped++
		if r.failures&failureReserve == 0 {
			r.failures |= failureReserve
			r.failureEpoch++
			r.signalChanged()
		}
		signal(r.reserveWake)
		signal(r.reportWake)
		return e
	}
	r.nextID++
	e.LogID = r.nextID
	r.latestID = e.LogID
	if r.store == nil {
		r.dropped++
		r.settledID = e.LogID
		return e
	}
	if r.reservedUntil-r.nextID <= idRenewThreshold {
		signal(r.reserveWake)
	}
	if len(r.queue) == cap(r.queue) {
		r.dropped++
		r.overflow = true
		signal(r.reportWake)
		return e
	}
	queued := e
	queued.Fields = snapshotFields(e.Fields)
	r.pending++
	// Accept is the only sender and holds mu; the writer can only free space.
	r.queue <- queued
	return e
}

func persistedType(eventType string) bool {
	switch eventType {
	case "tunnel.log", "tunnel.stateChanged", "tunnel.forwardListening", "tunnel.forwardError", "tunnel.chainConnected", "tunnel.chainError":
		return true
	default:
		return false
	}
}

func eventLevel(e Record) slog.Level {
	switch e.Level {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	case "info":
		return slog.LevelInfo
	default:
		if e.Type == "tunnel.forwardError" || e.Type == "tunnel.chainError" {
			return slog.LevelError
		}
		return slog.LevelInfo
	}
}

func (r *Recorder) Status() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	status := Status{Available: r.failures == 0 && !r.closing, Dropped: r.dropped}
	if r.failures != 0 {
		status.Error = ErrUnavailable.Error()
	} else if r.closing {
		status.Error = ErrClosed.Error()
	}
	return status
}

func (r *Recorder) Flush(ctx context.Context) error {
	_, err := r.barrier(ctx)
	return err
}

// Capture the publication boundary before waking the writer. A query must use
// this same bound for its read, never a newer ID sampled after Flush returns.
func (r *Recorder) barrier(ctx context.Context) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	r.mu.Lock()
	if r.closing {
		r.mu.Unlock()
		return 0, ErrClosed
	}
	if r.store == nil {
		r.mu.Unlock()
		return 0, ErrUnavailable
	}
	target, epoch := r.latestID, r.failureEpoch
	signal(r.flushWake)
	r.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		r.mu.Lock()
		if r.settledID >= target {
			failed := r.failures & ^failureRead != 0 || r.failureEpoch != epoch
			r.mu.Unlock()
			if failed {
				return 0, ErrUnavailable
			}
			return target, nil
		}
		changed := r.changed
		r.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

func (r *Recorder) Query(ctx context.Context, tunnelID string, q Query) (Page, error) {
	q, err := q.normalized()
	if err != nil {
		return Page{}, err
	}
	bound, err := r.barrier(ctx)
	if err != nil {
		return Page{}, err
	}
	page, err := r.store.query(ctx, tunnelID, q, &bound)
	if err != nil {
		if ctx.Err() != nil {
			return Page{}, ctx.Err()
		}
		r.changeFailure(failureRead, true)
		return Page{}, ErrUnavailable
	}
	r.changeFailure(failureRead, false)
	return page, nil
}

func (r *Recorder) Close(ctx context.Context) error {
	r.mu.Lock()
	if !r.closing {
		r.closing = true
		close(r.stop)
	}
	r.mu.Unlock()
	select {
	case <-r.done:
		r.mu.Lock()
		err := r.closeErr
		r.mu.Unlock()
		return err
	default:
	}
	select {
	case <-r.done:
		r.mu.Lock()
		err := r.closeErr
		r.mu.Unlock()
		return err
	case <-ctx.Done():
		r.mu.Lock()
		pending := r.pending
		r.mu.Unlock()
		return fmt.Errorf("tunnel log shutdown: %w (%d records pending)", ctx.Err(), pending)
	}
}

func (r *Recorder) run() {
	defer close(r.done)
	batchTick := time.NewTicker(batchInterval)
	pruneTick := time.NewTicker(pruneInterval)
	defer batchTick.Stop()
	defer pruneTick.Stop()
	batch := make([]Record, 0, batchSize)
	unavailableReported, overflowReported := false, false
	report := func() {
		r.mu.Lock()
		unavailable, overflow, dropped := r.failures != 0, r.overflow, r.dropped
		if r.pending == 0 {
			r.overflow = false
		}
		r.mu.Unlock()
		if unavailable && !unavailableReported {
			slog.Error("Tunnel log persistence unavailable", "dropped", dropped)
		} else if !unavailable && unavailableReported {
			slog.Info("Tunnel log persistence recovered", "dropped", dropped)
		}
		if overflow && !overflowReported {
			slog.Warn("Tunnel log queue overflow; records dropped", "dropped", dropped)
		}
		unavailableReported, overflowReported = unavailable, overflow
	}
	commit := func() {
		if len(batch) == 0 {
			return
		}
		err := r.store.appendBatch(batch)
		r.mu.Lock()
		r.pending -= uint64(len(batch))
		r.settledID = batch[len(batch)-1].LogID
		if r.pending == 0 {
			r.settledID = r.latestID
		}
		if err != nil {
			r.dropped += uint64(len(batch))
			r.failures |= failureWrite
			r.failureEpoch++
		} else {
			r.failures &^= failureWrite
		}
		r.signalChanged()
		r.mu.Unlock()
		clear(batch)
		batch = batch[:0]
		report()
	}
	drain := func() {
		// A finite snapshot avoids starving shutdown and reservation renewal if
		// producers keep the queue continuously busy.
		for range len(r.queue) {
			batch = append(batch, <-r.queue)
			if len(batch) == batchSize {
				commit()
			}
		}
		commit()
	}
	for {
		report()
		select {
		case e := <-r.queue:
			batch = append(batch, e)
			if len(batch) == batchSize {
				commit()
			}
		case <-r.flushWake:
			drain()
		case <-batchTick.C:
			drain()
			r.renewIDs()
		case <-r.reserveWake:
			r.renewIDs()
		case <-r.reportWake:
		case <-pruneTick.C:
			if r.store != nil {
				r.changeFailure(failurePrune, r.store.prune(time.Now().UTC()) != nil)
			}
		case <-r.stop:
			drain()
			var closeErr error
			if r.store != nil {
				closeErr = r.store.Close()
			}
			r.mu.Lock()
			if closeErr != nil {
				r.failures |= failureClose
			}
			if r.store != nil && r.failures != 0 {
				r.closeErr = ErrUnavailable
			}
			r.signalChanged()
			r.mu.Unlock()
			report()
			return
		}
	}
}

func (r *Recorder) renewIDs() {
	r.mu.Lock()
	needed := r.store != nil && r.reservedUntil-r.nextID <= idRenewThreshold
	r.mu.Unlock()
	if !needed {
		return
	}
	_, last, _, err := r.store.reserveIDs(0, idReservationSize)
	if err != nil {
		r.changeFailure(failureReserve, true)
		return
	}
	r.mu.Lock()
	r.reservedUntil = last
	r.failures &^= failureReserve
	r.signalChanged()
	r.mu.Unlock()
}

func (r *Recorder) changeFailure(kind uint32, failed bool) {
	r.mu.Lock()
	before := r.failures
	if failed {
		r.failures |= kind
		r.failureEpoch++
	} else {
		r.failures &^= kind
	}
	if before != r.failures || failed {
		r.signalChanged()
		signal(r.reportWake)
	}
	r.mu.Unlock()
}

// Caller holds mu. All waiters are notified without a goroutine per barrier.
func (r *Recorder) signalChanged() {
	close(r.changed)
	r.changed = make(chan struct{})
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
