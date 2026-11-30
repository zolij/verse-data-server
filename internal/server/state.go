package server

import (
	"container/list"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"sync"
	"time"
)

var (
	errCapacity   = errors.New("state capacity exceeded")
	errConflict   = errors.New("batch ID reused with different content")
	errSuperseded = errors.New("connection superseded")
)

type ClientState struct {
	ID         string          `json:"id"`
	Connected  bool            `json:"connected"`
	ReceivedAt *time.Time      `json:"received_at,omitempty"`
	Batch      json.RawMessage `json:"batch,omitempty"`
	Revision   uint64          `json:"revision"`
}

type change struct {
	Revision uint64      `json:"revision"`
	Client   ClientState `json:"client"`
}

type dedupKey struct{ principal, batch string }
type dedupEntry struct {
	key     dedupKey
	digest  [32]byte
	expires time.Time
}

type subscription struct {
	events chan change
	done   chan struct{}
}

type rateBucket struct {
	tokens float64
	at     time.Time
}

type state struct {
	mu         sync.Mutex
	clients    map[string]ClientState
	owners     map[string]uint64
	nextOwner  uint64
	revision   uint64
	epoch      string
	seen       map[dedupKey]*list.Element
	expiries   *list.List
	subs       map[*subscription]struct{}
	rates      map[string]rateBucket
	maxClients int
	maxBytes   int
	bytes      int
	maxSeen    int
	retention  time.Duration
	clock      func() time.Time
}

func newState(epoch string, maxClients, maxBytes, maxSeen int, retention time.Duration) *state {
	return &state{
		clients: make(map[string]ClientState), owners: make(map[string]uint64),
		epoch: epoch, seen: make(map[dedupKey]*list.Element), expiries: list.New(),
		subs: make(map[*subscription]struct{}), rates: make(map[string]rateBucket), maxClients: maxClients,
		maxBytes: maxBytes, maxSeen: maxSeen, retention: retention, clock: time.Now,
	}
}

func (s *state) allow(id string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	bucket, ok := s.rates[id]
	if !ok {
		bucket = rateBucket{tokens: 10, at: now}
	}
	bucket.tokens += now.Sub(bucket.at).Seconds() * 5
	if bucket.tokens > 10 {
		bucket.tokens = 10
	}
	bucket.at = now
	allowed := bucket.tokens >= 1
	if allowed {
		bucket.tokens--
	}
	s.rates[id] = bucket
	return allowed
}

func (s *state) publishLocked(client ClientState) {
	s.revision++
	client.Revision = s.revision
	s.clients[client.ID] = client
	event := change{Revision: s.revision, Client: client}
	for sub := range s.subs {
		select {
		case sub.events <- event:
		default:
			delete(s.subs, sub)
			close(sub.done)
		}
	}
}

func (s *state) connect(id string) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	client, ok := s.clients[id]
	if !ok && len(s.clients) >= s.maxClients {
		return 0, errCapacity
	}
	s.nextOwner++
	s.owners[id] = s.nextOwner
	client.ID = id
	client.Connected = true
	s.publishLocked(client)
	return s.nextOwner, nil
}

func (s *state) disconnect(id string, owner uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.owners[id] != owner {
		return
	}
	delete(s.owners, id)
	client := s.clients[id]
	client.Connected = false
	s.publishLocked(client)
}

func (s *state) connected(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.owners[id]
	return ok
}

func (s *state) accept(id string, owner uint64, batchID string, raw []byte, now time.Time) (bool, error) {
	digest := sha256.Sum256(raw)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.owners[id] != owner {
		return false, errSuperseded
	}
	committedAt := s.clock()
	for s.expiries.Len() > 0 {
		entry := s.expiries.Front().Value.(dedupEntry)
		if committedAt.Before(entry.expires) {
			break
		}
		delete(s.seen, entry.key)
		s.expiries.Remove(s.expiries.Front())
	}
	key := dedupKey{id, batchID}
	if previous, ok := s.seen[key]; ok {
		if previous.Value.(dedupEntry).digest != digest {
			return false, errConflict
		}
		return true, nil
	}
	client := s.clients[id]
	nextBytes := s.bytes - len(client.Batch) + len(raw)
	if len(s.seen) >= s.maxSeen || nextBytes > s.maxBytes {
		return false, errCapacity
	}
	payload := append(json.RawMessage(nil), raw...)
	expires := committedAt.Add(s.retention)
	now = now.UTC()
	client.Batch = payload
	client.ReceivedAt = &now
	s.bytes = nextBytes
	s.seen[key] = s.expiries.PushBack(dedupEntry{key: key, digest: digest, expires: expires})
	s.publishLocked(client)
	return false, nil
}

func (s *state) snapshot() ([]ClientState, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snapshotLocked(), s.revision
}

func (s *state) snapshotLocked() []ClientState {
	clients := make([]ClientState, 0, len(s.clients))
	for _, client := range s.clients {
		clients = append(clients, client)
	}
	return clients
}

func (s *state) subscribe(buffer int) (*subscription, []ClientState, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub := &subscription{events: make(chan change, buffer), done: make(chan struct{})}
	s.subs[sub] = struct{}{}
	return sub, s.snapshotLocked(), s.revision
}

func (s *state) unsubscribe(sub *subscription) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.subs[sub]; ok {
		delete(s.subs, sub)
		close(sub.done)
	}
}
