package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

type Config struct {
	CredentialsPath string
	MaxClients      int
	MaxStateBytes   int
	MaxDedupEntries int
	DedupRetention  time.Duration
	MaxWriters      int
	MaxReaders      int
	ReaderBuffer    int
	MaxInFlight     int
}

func DefaultConfig(path string) Config {
	return Config{CredentialsPath: path, MaxClients: 256, MaxStateBytes: 256 << 20,
		MaxDedupEntries: 800000, DedupRetention: time.Hour,
		MaxWriters: 256, MaxReaders: 10, ReaderBuffer: 64, MaxInFlight: 8}
}

type Server struct {
	config      Config
	creds       credentials
	state       *state
	schema      *jsonschema.Schema
	ctx         context.Context
	cancel      context.CancelFunc
	writers     chan struct{}
	readers     chan struct{}
	queries     chan struct{}
	inflight    chan struct{}
	mu          sync.Mutex
	connections map[string]context.CancelFunc
}

func New(config Config) (*Server, error) {
	if config.CredentialsPath == "" || config.MaxClients < 1 || config.MaxStateBytes < 1 ||
		config.MaxDedupEntries < 1 || config.DedupRetention < time.Hour ||
		config.MaxWriters < 1 || config.MaxReaders < 1 || config.ReaderBuffer < 1 || config.MaxInFlight < 1 {
		return nil, errors.New("invalid server configuration")
	}
	schema, err := compileSchema()
	if err != nil {
		return nil, fmt.Errorf("compile telemetry schema: %w", err)
	}
	var epoch [16]byte
	if _, err := rand.Read(epoch[:]); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{config: config, schema: schema, ctx: ctx, cancel: cancel,
		state:   newState(hex.EncodeToString(epoch[:]), config.MaxClients, config.MaxStateBytes, config.MaxDedupEntries, config.DedupRetention),
		writers: make(chan struct{}, config.MaxWriters+1), readers: make(chan struct{}, config.MaxReaders),
		queries:     make(chan struct{}, config.MaxReaders),
		inflight:    make(chan struct{}, config.MaxInFlight),
		connections: make(map[string]context.CancelFunc)}
	if err := s.creds.load(config.CredentialsPath); err != nil {
		cancel()
		return nil, err
	}
	go s.reloadCredentials()
	return s, nil
}

func (s *Server) Close() { s.cancel() }

func (s *Server) reloadCredentials() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var failed bool
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			if err := s.creds.load(s.config.CredentialsPath); err != nil {
				if !failed {
					log.Printf("credential reload failed: %v", err)
				}
				failed = true
			} else if failed {
				log.Print("credential reload recovered")
				failed = false
			}
		}
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /health/ready", s.ready)
	mux.HandleFunc("GET /v1/telemetry/stream", s.ingest)
	mux.HandleFunc("GET /v1/clients", s.listClients)
	mux.HandleFunc("GET /v1/events", s.events)
	return mux
}

func (s *Server) ready(w http.ResponseWriter, _ *http.Request) {
	select {
	case <-s.ctx.Done():
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	default:
	}
	s.creds.mu.RLock()
	ok := len(s.creds.entries) > 0
	s.creds.mu.RUnlock()
	if !ok {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func acquire(ch chan struct{}) bool {
	select {
	case ch <- struct{}{}:
		return true
	default:
		return false
	}
}

func (s *Server) ingest(w http.ResponseWriter, r *http.Request) {
	identity, ok := s.creds.authorize(r.Header.Get("Authorization"), "writer")
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if !acquire(s.writers) {
		w.Header().Set("Retry-After", "5")
		http.Error(w, "busy", http.StatusServiceUnavailable)
		return
	}
	defer func() { <-s.writers }()
	if len(s.writers) > s.config.MaxWriters && !s.state.connected(identity.id) {
		w.Header().Set("Retry-After", "5")
		http.Error(w, "busy", http.StatusServiceUnavailable)
		return
	}
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer conn.CloseNow()
	conn.SetReadLimit(1 << 20)
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	s.mu.Lock()
	if !s.creds.valid(identity) {
		s.mu.Unlock()
		conn.Close(websocket.StatusPolicyViolation, "revoked")
		return
	}
	owner, err := s.state.connect(identity.id)
	if err != nil {
		s.mu.Unlock()
		conn.Close(websocket.StatusTryAgainLater, "capacity")
		return
	}
	if previous := s.connections[identity.id]; previous != nil {
		previous()
	}
	s.connections[identity.id] = cancel
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		if s.stateOwner(identity.id, owner) {
			delete(s.connections, identity.id)
		}
		s.state.disconnect(identity.id, owner)
		s.mu.Unlock()
	}()
	go s.watchCredential(ctx, cancel, identity)
	for {
		kind, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		if kind != websocket.MessageText {
			conn.Close(websocket.StatusUnsupportedData, "text required")
			return
		}
		now := time.Now()
		if !s.state.allow(identity.id, now) {
			s.sendError(ctx, conn, "rate_limited", 5)
			return
		}
		if !acquire(s.inflight) {
			s.sendError(ctx, conn, "rate_limited", 5)
			return
		}
		id, err := validateBatch(s.schema, data)
		if err != nil {
			<-s.inflight
			conn.Close(websocket.StatusInvalidFramePayloadData, "invalid batch")
			return
		}
		if !s.creds.valid(identity) {
			<-s.inflight
			conn.Close(websocket.StatusPolicyViolation, "revoked")
			return
		}
		_, err = s.state.accept(identity.id, owner, strings.ToLower(id), data, now)
		<-s.inflight
		if errors.Is(err, errCapacity) {
			s.sendError(ctx, conn, "rate_limited", 5)
			return
		}
		if err != nil {
			conn.Close(websocket.StatusPolicyViolation, "batch rejected")
			return
		}
		reply, err := json.Marshal(map[string]any{"type": "telemetry.ack", "schema_version": 1, "batch_id": id})
		if err != nil {
			log.Printf("encode ACK: %v", err)
			return
		}
		writeCtx, done := context.WithTimeout(ctx, 10*time.Second)
		err = conn.Write(writeCtx, websocket.MessageText, reply)
		done()
		if err != nil {
			return
		}
	}
}

func (s *Server) stateOwner(id string, owner uint64) bool {
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	return s.state.owners[id] == owner
}

func (s *Server) sendError(ctx context.Context, conn *websocket.Conn, code string, retry int) {
	data, err := json.Marshal(map[string]any{"type": "telemetry.error", "schema_version": 1, "code": code, "retry_after_seconds": retry})
	if err != nil {
		log.Printf("encode error response: %v", err)
		return
	}
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := conn.Write(writeCtx, websocket.MessageText, data); err != nil {
		log.Printf("send error response: %v", err)
	}
}

func (s *Server) watchCredential(ctx context.Context, cancel context.CancelFunc, identity credentialEntry) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if !s.creds.valid(identity) {
				cancel()
				return
			}
		}
	}
}

func (s *Server) listClients(w http.ResponseWriter, r *http.Request) {
	identity, ok := s.creds.authorize(r.Header.Get("Authorization"), "reader")
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if !acquire(s.queries) {
		http.Error(w, "busy", http.StatusServiceUnavailable)
		return
	}
	defer func() { <-s.queries }()
	clients, revision := s.state.snapshot()
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(30 * time.Second)); err != nil {
		http.Error(w, "write deadlines unavailable", http.StatusInternalServerError)
		return
	}
	if _, err := fmt.Fprintf(w, `{"epoch":%q,"revision":%d,"clients":[`, s.state.epoch, revision); err != nil {
		return
	}
	for i, client := range clients {
		if !s.creds.valid(identity) {
			return
		}
		data, err := json.Marshal(client)
		if err != nil {
			log.Printf("encode client snapshot: %v", err)
			return
		}
		if i > 0 {
			if _, err := w.Write([]byte(",")); err != nil {
				return
			}
		}
		if _, err := w.Write(data); err != nil {
			return
		}
	}
	if _, err := w.Write([]byte("]}")); err != nil {
		return
	}
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	identity, ok := s.creds.authorize(r.Header.Get("Authorization"), "reader")
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if !acquire(s.readers) {
		http.Error(w, "busy", http.StatusServiceUnavailable)
		return
	}
	defer func() { <-s.readers }()
	_, ok = w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unavailable", http.StatusInternalServerError)
		return
	}
	sub, clients, revision := s.state.subscribe(s.config.ReaderBuffer)
	defer s.state.unsubscribe(sub)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	write := func(name string, value any) error {
		data, err := json.Marshal(value)
		if err != nil {
			return err
		}
		controller := http.NewResponseController(w)
		if err := controller.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", name, data); err != nil {
			return err
		}
		return controller.Flush()
	}
	if err := write("snapshot_begin", map[string]any{"epoch": s.state.epoch, "revision": revision}); err != nil {
		return
	}
	for _, client := range clients {
		if !s.creds.valid(identity) {
			return
		}
		select {
		case <-sub.done:
			return
		default:
		}
		if err := write("snapshot_client", client); err != nil {
			return
		}
	}
	if err := write("snapshot_end", map[string]any{"epoch": s.state.epoch, "revision": revision}); err != nil {
		return
	}
	t := time.NewTicker(time.Second)
	defer t.Stop()
	lastHeartbeat := time.Now()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-s.ctx.Done():
			return
		case <-sub.done:
			return
		case event := <-sub.events:
			if !s.creds.valid(identity) {
				return
			}
			if err := write("change", map[string]any{"epoch": s.state.epoch, "revision": event.Revision, "client": event.Client}); err != nil {
				return
			}
		case <-t.C:
			if !s.creds.valid(identity) {
				return
			}
			if time.Since(lastHeartbeat) >= 10*time.Second {
				if err := write("heartbeat", map[string]any{"epoch": s.state.epoch}); err != nil {
					return
				}
				lastHeartbeat = time.Now()
			}
		}
	}
}
