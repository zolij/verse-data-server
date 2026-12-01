package server

import (
	"context"
	"crypto/sha256"
	"errors"
	"log"
	"sync"
	"time"
)

const (
	remoteRecheck = time.Hour
	remoteGrace   = 30 * time.Minute
	remoteRetry   = time.Minute
	remoteIdle    = 30 * time.Minute
)

var errRemoteBusy = errors.New("introspection capacity exhausted")

// Each record serializes checks for a token, preventing an older positive
// response from overwriting a later revocation.
type remoteRecord struct {
	checking    chan struct{}
	refs        int
	active      int
	id          string
	generation  uint64
	valid       bool
	expires     time.Time
	lastSuccess time.Time
	lastAttempt time.Time
	failedAt    time.Time
	releasedAt  time.Time
}

type remoteCredentials struct {
	mu       sync.Mutex
	records  map[[32]byte]*remoteRecord
	checker  *introspector
	limit    int
	requests chan struct{}
	now      func() time.Time
}

type remoteLease struct {
	hash       [32]byte
	record     *remoteRecord
	id         string
	generation uint64
}

func newRemoteCredentials(checker *introspector, limit, maxRequests int) *remoteCredentials {
	return &remoteCredentials{
		records: make(map[[32]byte]*remoteRecord), checker: checker,
		limit: limit, requests: make(chan struct{}, maxRequests), now: time.Now,
	}
}

func (c *remoteCredentials) acquireRecord(hash [32]byte) (*remoteRecord, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	for key, record := range c.records {
		if record.refs == 0 && (!record.valid || record.releasedAt.IsZero() ||
			!now.Before(record.releasedAt.Add(remoteIdle))) {
			delete(c.records, key)
		}
	}
	record := c.records[hash]
	if record == nil {
		if len(c.records) >= c.limit {
			return nil, errRemoteBusy
		}
		record = &remoteRecord{checking: make(chan struct{}, 1)}
		c.records[hash] = record
	}
	record.refs++
	return record, nil
}

func (c *remoteCredentials) release(lease remoteLease) {
	c.mu.Lock()
	defer c.mu.Unlock()
	record := lease.record
	record.refs--
	if record.refs == 0 {
		if !record.valid || record.releasedAt.IsZero() || !c.now().Before(record.releasedAt.Add(remoteIdle)) {
			delete(c.records, lease.hash)
		}
	}
}

// start only updates local state; holding the lock fences revocation from takeover.
func (c *remoteCredentials) connect(lease remoteLease, start func() error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	record := lease.record
	if !c.validLocked(record, c.now()) || record.id != lease.id || record.generation != lease.generation {
		return errIntrospectionInvalid
	}
	if err := start(); err != nil {
		return err
	}
	record.active++
	return nil
}

func (c *remoteCredentials) disconnect(lease remoteLease) {
	c.mu.Lock()
	defer c.mu.Unlock()
	record := lease.record
	record.active--
	if record.active == 0 {
		record.releasedAt = c.now()
	}
}

func (c *remoteCredentials) cacheEligible(record *remoteRecord, now time.Time) bool {
	return record.active > 0 || (!record.releasedAt.IsZero() && now.Before(record.releasedAt.Add(remoteIdle)))
}

func (c *remoteCredentials) invalidate(record *remoteRecord) {
	if record.valid {
		record.generation++
	}
	record.valid = false
	record.id = ""
	record.expires = time.Time{}
	record.failedAt = time.Time{}
}

func (c *remoteCredentials) validLocked(record *remoteRecord, now time.Time) bool {
	if record.valid && ((!record.expires.IsZero() && !now.Before(record.expires)) ||
		(!record.failedAt.IsZero() && !now.Before(record.failedAt.Add(remoteGrace)))) {
		c.invalidate(record)
	}
	return record.valid
}

func (c *remoteCredentials) valid(lease remoteLease) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.validLocked(lease.record, c.now()) &&
		lease.record.id == lease.id && lease.record.generation == lease.generation
}

func (c *remoteCredentials) authorize(ctx context.Context, token string) (remoteLease, error) {
	hash := sha256.Sum256([]byte(token))
	record, err := c.acquireRecord(hash)
	if err != nil {
		return remoteLease{}, err
	}
	lease := remoteLease{hash: hash, record: record}
	if err := c.check(ctx, token, record, false); err != nil {
		c.release(lease)
		return remoteLease{}, err
	}
	c.mu.Lock()
	if !c.validLocked(record, c.now()) {
		c.mu.Unlock()
		c.release(lease)
		return remoteLease{}, errIntrospectionInvalid
	}
	lease.id, lease.generation = record.id, record.generation
	c.mu.Unlock()
	return lease, nil
}

// check is serialized per token; the shared semaphore bounds concurrent HTTP
// requests without making unrelated identities wait on a network call.
func (c *remoteCredentials) check(ctx context.Context, token string, record *remoteRecord, onlyIfDue bool) error {
	select {
	case record.checking <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-record.checking }()
	c.mu.Lock()
	now := c.now()
	valid := c.validLocked(record, now)
	if onlyIfDue && (!valid || (record.failedAt.IsZero() && now.Before(record.lastSuccess.Add(remoteRecheck))) ||
		(!record.failedAt.IsZero() && now.Before(record.lastAttempt.Add(remoteRetry)))) {
		c.mu.Unlock()
		if !valid {
			return errIntrospectionInvalid
		}
		return nil
	}
	c.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}
	if !acquire(c.requests) {
		c.mu.Lock()
		defer c.mu.Unlock()
		now = c.now()
		if c.validLocked(record, now) && c.cacheEligible(record, now) {
			record.lastAttempt = now
			if record.failedAt.IsZero() {
				record.failedAt = now
				log.Print("introspection capacity exhausted; using grace period")
			}
			return nil
		}
		return errRemoteBusy
	}
	defer func() { <-c.requests }()
	result, err := c.checker.check(ctx, token)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now = c.now()
	c.validLocked(record, now)
	record.lastAttempt = now
	if err != nil {
		if errors.Is(err, errIntrospectionUnavailable) {
			if record.valid && c.cacheEligible(record, now) {
				if record.failedAt.IsZero() {
					record.failedAt = now
					log.Printf("introspection unavailable; using grace period: %v", err)
				}
				return nil
			}
			return err
		}
		c.invalidate(record)
		return err
	}
	id := "remote:" + result.subject
	if record.valid && record.id != id {
		c.invalidate(record)
		return errIntrospectionInvalid
	}
	if !record.valid {
		record.generation++
	}
	if !record.failedAt.IsZero() {
		log.Print("introspection recovered")
	}
	record.valid = true
	record.id = id
	record.expires = result.expires
	record.lastSuccess = now
	record.failedAt = time.Time{}
	return nil
}
