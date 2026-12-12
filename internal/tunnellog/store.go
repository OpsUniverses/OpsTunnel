package tunnellog

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
	"strconv"
	"time"

	bolt "go.etcd.io/bbolt"
)

const (
	retentionAge   = 7 * 24 * time.Hour
	retentionCount = uint64(100000)
	formatVersion  = uint64(1)
)

var (
	logsBucket     = []byte("logs")
	byTunnelBucket = []byte("byTunnel")
	metaBucket     = []byte("meta")
	versionKey     = []byte("version")
	countKey       = []byte("count")
	settledKey     = []byte("settled")
	highwaterKey   = []byte("highwater")
)

type boltDatabase interface {
	Update(func(*bolt.Tx) error) error
	View(func(*bolt.Tx) error) error
	Close() error
}

type Store struct {
	db boltDatabase
}

func NewStore(path string) (*Store, error) {
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		return nil, ErrUnavailable
	}
	s := &Store{db: db}
	if err := db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{logsBucket, byTunnelBucket, metaBucket} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		meta := tx.Bucket(metaBucket)
		version := meta.Get(versionKey)
		if version != nil && (len(version) != 8 || binary.BigEndian.Uint64(version) != formatVersion) {
			return errCorrupt
		}
		if version == nil {
			if err := putUint(meta, versionKey, formatVersion); err != nil {
				return err
			}
		}
		return pruneTx(tx, time.Now().UTC())
	}); err != nil {
		_ = db.Close()
		return nil, ErrUnavailable
	}
	return s, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

// A reservation is durable before any ID in it is returned to a publisher.
// Settled and reserved watermarks deliberately survive deletion of all logs.
func (s *Store) reserveIDs(floor, size uint64) (first, last, settled uint64, err error) {
	err = s.db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		highwater, err := getUint(meta, highwaterKey)
		if err != nil {
			return err
		}
		settled, err = getUint(meta, settledKey)
		if err != nil {
			return err
		}
		highwater = max(highwater, floor)
		if size == 0 || size > math.MaxUint64-highwater {
			return errIDs
		}
		first, last = highwater+1, highwater+size
		return putUint(meta, highwaterKey, last)
	})
	return
}

func (s *Store) appendBatch(entries []Record) error {
	if len(entries) == 0 {
		return nil
	}
	encoded := make([][]byte, len(entries))
	for i, e := range entries {
		if e.LogID == 0 || e.TunnelID == "" {
			return errRecord
		}
		var err error
		encoded[i], err = json.Marshal(e)
		if err != nil {
			return errRecord
		}
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		logs, index, meta := tx.Bucket(logsBucket), tx.Bucket(byTunnelBucket), tx.Bucket(metaBucket)
		count, err := getUint(meta, countKey)
		if err != nil {
			return err
		}
		settled, err := getUint(meta, settledKey)
		if err != nil {
			return err
		}
		for i, e := range entries {
			var key [8]byte
			binary.BigEndian.PutUint64(key[:], e.LogID)
			if logs.Get(key[:]) != nil {
				return errRecord
			}
			if err := logs.Put(key[:], encoded[i]); err != nil {
				return err
			}
			if err := index.Put(tunnelKey(e.TunnelID, e.LogID), nil); err != nil {
				return err
			}
			count++
			settled = max(settled, e.LogID)
		}
		if err := pruneCountTx(tx, &count); err != nil {
			return err
		}
		if err := putUint(meta, countKey, count); err != nil {
			return err
		}
		if err := putUint(meta, settledKey, settled); err != nil {
			return err
		}
		highwater, err := getUint(meta, highwaterKey)
		if err != nil {
			return err
		}
		if settled > highwater {
			return putUint(meta, highwaterKey, settled)
		}
		return nil
	})
}

func (s *Store) prune(now time.Time) error {
	return s.db.Update(func(tx *bolt.Tx) error { return pruneTx(tx, now) })
}

func pruneTx(tx *bolt.Tx, now time.Time) error {
	logs, meta := tx.Bucket(logsBucket), tx.Bucket(metaBucket)
	count, err := getUint(meta, countKey)
	if err != nil {
		return err
	}
	cutoff := now.Add(-retentionAge)
	c := logs.Cursor()
	for k, raw := c.First(); k != nil; {
		var header struct {
			TunnelID string    `json:"tunnelId"`
			TS       time.Time `json:"ts"`
		}
		if len(k) != 8 || json.Unmarshal(raw, &header) != nil {
			return errCorrupt
		}
		if !header.TS.Before(cutoff) {
			k, raw = c.Next()
			continue
		}
		var resume [8]byte
		copy(resume[:], k)
		if err := tx.Bucket(byTunnelBucket).Delete(tunnelKey(header.TunnelID, binary.BigEndian.Uint64(k))); err != nil {
			return err
		}
		if err := c.Delete(); err != nil {
			return err
		}
		if count == 0 {
			return errCorrupt
		}
		count--
		k, raw = c.Seek(resume[:])
	}
	if err := pruneCountTx(tx, &count); err != nil {
		return err
	}
	return putUint(meta, countKey, count)
}

func pruneCountTx(tx *bolt.Tx, count *uint64) error {
	logs, index := tx.Bucket(logsBucket), tx.Bucket(byTunnelBucket)
	c := logs.Cursor()
	for *count > retentionCount {
		k, raw := c.First()
		var header struct {
			TunnelID string `json:"tunnelId"`
		}
		if len(k) != 8 || json.Unmarshal(raw, &header) != nil {
			return errCorrupt
		}
		if err := index.Delete(tunnelKey(header.TunnelID, binary.BigEndian.Uint64(k))); err != nil {
			return err
		}
		if err := c.Delete(); err != nil {
			return err
		}
		*count--
	}
	return nil
}

func (s *Store) Query(ctx context.Context, tunnelID string, q Query) (Page, error) {
	q, err := q.normalized()
	if err != nil {
		return Page{}, err
	}
	return s.query(ctx, tunnelID, q, nil)
}

// bound is the recorder's captured barrier, not a post-read publication ID.
// Capping the indexed scan also excludes later commits that race the read.
func (s *Store) query(ctx context.Context, tunnelID string, q Query, bound *uint64) (Page, error) {
	if err := ctx.Err(); err != nil {
		return Page{}, err
	}
	page := Page{Entries: []Record{}}
	seek := tunnelKey(tunnelID, 0)
	prefix := seek[:len(seek)-8]
	filtered := q.Level != "" || !q.From.IsZero() || !q.To.IsZero()
	err := s.db.View(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		maxID, err := getUint(tx.Bucket(metaBucket), settledKey)
		if err != nil {
			return err
		}
		if bound != nil {
			maxID = *bound
		}
		page.Cursor = strconv.FormatUint(maxID, 10)
		if maxID == 0 || (q.Before != nil && *q.Before == 0) || (q.After != nil && *q.After >= maxID) {
			return nil
		}
		index, logs := tx.Bucket(byTunnelBucket), tx.Bucket(logsBucket)
		c := index.Cursor()
		ascending := q.After != nil
		start := maxID
		if ascending {
			start = *q.After + 1
		} else if q.Before != nil {
			start = min(start, *q.Before-1)
		}
		binary.BigEndian.PutUint64(seek[len(prefix):], start)
		k, _ := c.Seek(seek)
		if !ascending {
			if k == nil {
				k, _ = c.Last()
			} else if bytes.Compare(k, seek) > 0 {
				k, _ = c.Prev()
			}
		}
		for len(k) == len(seek) && bytes.HasPrefix(k, prefix) {
			if err := ctx.Err(); err != nil {
				return err
			}
			id := binary.BigEndian.Uint64(k[len(prefix):])
			if id > maxID {
				break
			}
			raw := logs.Get(k[len(prefix):])
			if raw == nil {
				return errCorrupt
			}
			matches := true
			if filtered {
				var header struct {
					Level string    `json:"level"`
					TS    time.Time `json:"ts"`
				}
				if json.Unmarshal(raw, &header) != nil {
					return errCorrupt
				}
				matches = (q.Level == "" || header.Level == q.Level) &&
					(q.From.IsZero() || !header.TS.Before(q.From)) &&
					(q.To.IsZero() || header.TS.Before(q.To))
			}
			if matches {
				if len(page.Entries) == q.Limit {
					page.HasMore = true
					break
				}
				var e Record
				if json.Unmarshal(raw, &e) != nil || e.LogID != id || e.TunnelID != tunnelID {
					return errCorrupt
				}
				if len(page.Entries) == 0 {
					page.Entries = make([]Record, 0, q.Limit)
				}
				page.Entries = append(page.Entries, e)
			}
			if ascending {
				k, _ = c.Next()
			} else {
				k, _ = c.Prev()
			}
		}
		return ctx.Err()
	})
	if err != nil {
		return Page{}, err
	}
	if q.After == nil {
		for i, j := 0, len(page.Entries)-1; i < j; i, j = i+1, j-1 {
			page.Entries[i], page.Entries[j] = page.Entries[j], page.Entries[i]
		}
	}
	if len(page.Entries) != 0 {
		if q.After != nil {
			id := page.Entries[len(page.Entries)-1].LogID
			page.NextAfter = &id
		} else {
			id := page.Entries[0].LogID
			page.NextBefore = &id
		}
	}
	return page, nil
}

func tunnelKey(tunnelID string, id uint64) []byte {
	key := make([]byte, 4+len(tunnelID)+8)
	binary.BigEndian.PutUint32(key, uint32(len(tunnelID)))
	copy(key[4:], tunnelID)
	binary.BigEndian.PutUint64(key[len(key)-8:], id)
	return key
}

func getUint(b *bolt.Bucket, key []byte) (uint64, error) {
	value := b.Get(key)
	if value == nil {
		return 0, nil
	}
	if len(value) != 8 {
		return 0, errCorrupt
	}
	return binary.BigEndian.Uint64(value), nil
}

func putUint(b *bolt.Bucket, key []byte, value uint64) error {
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], value)
	return b.Put(key, encoded[:])
}
