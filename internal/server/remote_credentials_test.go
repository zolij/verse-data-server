package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

const remoteKey = "remote-test-key-01234567890123456789"

func testIntrospector(t *testing.T, status *atomic.Int32) *introspector {
	t.Helper()
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch status.Load() {
		case 1:
			w.WriteHeader(http.StatusServiceUnavailable)
		case 2:
			fmt.Fprint(w, `{"active":false}`)
		case 3:
			fmt.Fprint(w, `{"active":true,"sub":"other","scope":"telemetry:write","aud":"telemetry"}`)
		case 4:
			w.WriteHeader(http.StatusUnauthorized)
		default:
			fmt.Fprint(w, `{"active":true,"sub":"123","scope":"telemetry:write","aud":"telemetry"}`)
		}
	}))
	t.Cleanup(upstream.Close)
	checker, err := newIntrospector(introspectionConfig{
		URL: upstream.URL, ClientID: "client", ClientSecret: "secret", Audience: "telemetry",
	}, upstream.Client())
	if err != nil {
		t.Fatal(err)
	}
	return checker
}

func TestRemoteCredentialChangedSubjectAndConcurrentChecks(t *testing.T) {
	var status atomic.Int32
	cache := newRemoteCredentials(testIntrospector(t, &status), 2, 4)
	first, err := cache.authorize(context.Background(), remoteKey)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.release(first)

	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			lease, err := cache.authorize(context.Background(), remoteKey)
			if err != nil {
				t.Errorf("concurrent authorization: %v", err)
				return
			}
			if !cache.valid(lease) || lease.id != first.id {
				t.Error("concurrent authorization returned a different identity")
			}
			cache.release(lease)
		}()
	}
	wg.Wait()
	status.Store(3)
	if err := cache.check(context.Background(), remoteKey, first.record, false); !errors.Is(err, errIntrospectionInvalid) {
		t.Fatalf("changed subject was not rejected: %v", err)
	}
	if cache.valid(first) {
		t.Fatal("old identity remained valid after subject change")
	}
}

func TestRemoteCredentialOutageAndRevocation(t *testing.T) {
	var status atomic.Int32
	cache := newRemoteCredentials(testIntrospector(t, &status), 4, 2)
	now := time.Now()
	cache.now = func() time.Time { return now }
	ctx := context.Background()

	first, err := cache.authorize(ctx, remoteKey)
	if err != nil || first.id != "remote:123" {
		t.Fatalf("initial authorization: %v, %v", first.id, err)
	}
	defer cache.release(first)
	if err := cache.connect(first, func() error { return nil }); err != nil {
		t.Fatalf("could not attach initial connection: %v", err)
	}
	defer cache.disconnect(first)
	status.Store(1)
	now = now.Add(remoteRecheck)
	if err := cache.check(ctx, remoteKey, first.record, true); err != nil || !cache.valid(first) {
		t.Fatalf("grace did not start: %v", err)
	}
	now = now.Add(20 * time.Minute)
	second, err := cache.authorize(ctx, remoteKey)
	if err != nil || !cache.valid(second) {
		t.Fatalf("cached reconnect: %v", err)
	}
	cache.release(second)
	now = now.Add(10 * time.Minute)
	if cache.valid(first) {
		t.Fatal("grace restarted on reconnect or exceeded its deadline")
	}
	if _, err := cache.authorize(ctx, remoteKey); !errors.Is(err, errIntrospectionUnavailable) {
		t.Fatalf("expired grace accepted: %v", err)
	}
	status.Store(0)
	fresh, err := cache.authorize(ctx, remoteKey)
	if err != nil || !cache.valid(fresh) || cache.valid(first) {
		t.Fatalf("recovery did not fence the old lease: %v", err)
	}
	defer cache.release(fresh)
	status.Store(2)
	now = now.Add(remoteRecheck)
	if err := cache.check(ctx, remoteKey, fresh.record, true); !errors.Is(err, errIntrospectionInvalid) {
		t.Fatalf("revocation not rejected: %v", err)
	}
	if cache.valid(fresh) {
		t.Fatal("revoked credential remains valid")
	}
	status.Store(1)
	if _, err := cache.authorize(ctx, remoteKey); !errors.Is(err, errIntrospectionUnavailable) {
		t.Fatalf("revoked credential used outage cache: %v", err)
	}
}

func TestRemoteCredentialIdleExpiryAndCapacity(t *testing.T) {
	var status atomic.Int32
	cache := newRemoteCredentials(testIntrospector(t, &status), 1, 1)
	now := time.Now()
	cache.now = func() time.Time { return now }
	lease, err := cache.authorize(context.Background(), remoteKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.connect(lease, func() error { return nil }); err != nil {
		t.Fatalf("could not attach connection: %v", err)
	}
	if _, err := cache.authorize(context.Background(), remoteKey+"different"); !errors.Is(err, errRemoteBusy) {
		t.Fatalf("capacity not enforced: %v", err)
	}
	cache.disconnect(lease)
	cache.release(lease)
	now = now.Add(remoteIdle)
	status.Store(1)
	if _, err := cache.authorize(context.Background(), remoteKey); !errors.Is(err, errIntrospectionUnavailable) {
		t.Fatalf("expired idle cache accepted: %v", err)
	}
}

func TestRemoteCredentialFailedHandshakeDoesNotExtendCache(t *testing.T) {
	var status atomic.Int32
	cache := newRemoteCredentials(testIntrospector(t, &status), 2, 1)
	now := time.Now()
	cache.now = func() time.Time { return now }
	ctx := context.Background()

	first, err := cache.authorize(ctx, remoteKey)
	if err != nil {
		t.Fatalf("initial connection: %v", err)
	}
	if err := cache.connect(first, func() error { return nil }); err != nil {
		t.Fatalf("attach initial connection: %v", err)
	}
	cache.disconnect(first)
	cache.release(first)
	now = now.Add(20 * time.Minute)
	handshake, err := cache.authorize(ctx, remoteKey)
	if err != nil {
		t.Fatal(err)
	}
	cache.release(handshake)
	now = now.Add(10 * time.Minute)
	status.Store(1)
	if _, err := cache.authorize(ctx, remoteKey); !errors.Is(err, errIntrospectionUnavailable) {
		t.Fatalf("failed handshake extended disconnected cache: %v", err)
	}
}

func TestRemoteCredentialUnconnectedAuthorizationCannotUseGrace(t *testing.T) {
	var status atomic.Int32
	cache := newRemoteCredentials(testIntrospector(t, &status), 2, 1)
	lease, err := cache.authorize(context.Background(), remoteKey)
	if err != nil {
		t.Fatal(err)
	}
	status.Store(1)
	if _, err := cache.authorize(context.Background(), remoteKey); !errors.Is(err, errIntrospectionUnavailable) {
		t.Fatalf("unconnected token was allowed during outage: %v", err)
	}
	if !cache.valid(lease) {
		t.Fatal("canceled handshake invalidated the verified pending connection")
	}
	cache.release(lease)
	if _, err := cache.authorize(context.Background(), remoteKey); !errors.Is(err, errIntrospectionUnavailable) {
		t.Fatalf("unconnected token remained cached: %v", err)
	}
}

func TestRemoteCredentialRevalidationInterval(t *testing.T) {
	var status atomic.Int32
	cache := newRemoteCredentials(testIntrospector(t, &status), 2, 1)
	now := time.Now()
	cache.now = func() time.Time { return now }
	lease, err := cache.authorize(context.Background(), remoteKey)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.release(lease)
	status.Store(2)
	now = now.Add(remoteRecheck - time.Second)
	if err := cache.check(context.Background(), remoteKey, lease.record, true); err != nil || !cache.valid(lease) {
		t.Fatalf("revalidated too early: %v", err)
	}
	now = now.Add(time.Second)
	if err := cache.check(context.Background(), remoteKey, lease.record, true); !errors.Is(err, errIntrospectionInvalid) {
		t.Fatalf("did not revalidate at the deadline: %v", err)
	}
	if cache.valid(lease) {
		t.Fatal("revocation was not applied at the deadline")
	}
}

func TestRemoteCredentialExpiryAndCanceledCheck(t *testing.T) {
	var status atomic.Int32
	cache := newRemoteCredentials(testIntrospector(t, &status), 2, 1)
	now := time.Now()
	cache.now = func() time.Time { return now }
	lease, err := cache.authorize(context.Background(), remoteKey)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.release(lease)
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := cache.check(canceled, remoteKey, lease.record, false); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled request: %v", err)
	}
	if !cache.valid(lease) || !lease.record.failedAt.IsZero() {
		t.Fatal("canceled request altered the credential")
	}
	cache.mu.Lock()
	lease.record.expires = now.Add(time.Second)
	cache.mu.Unlock()
	now = now.Add(time.Second)
	if cache.valid(lease) {
		t.Fatal("expired credential is still valid")
	}
}

func TestRemoteClientAuthenticationErrorDoesNotUseGrace(t *testing.T) {
	var status atomic.Int32
	cache := newRemoteCredentials(testIntrospector(t, &status), 2, 1)
	lease, err := cache.authorize(context.Background(), remoteKey)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.release(lease)
	status.Store(4)
	if err := cache.check(context.Background(), remoteKey, lease.record, false); !errors.Is(err, errIntrospectionProtocol) {
		t.Fatalf("client authentication error: %v", err)
	}
	if cache.valid(lease) {
		t.Fatal("client authentication error incorrectly used grace")
	}
}

func TestRemoteConfigurationAndReservedIDs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "credentials.json")
	content := fmt.Sprintf(`{"credentials":[{"id":"remote:123","role":"writer","key":%q}]}`, writerKey)
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	config := DefaultConfig(path)
	withoutRemote, err := New(config)
	if err != nil {
		t.Fatalf("legacy ID rejected without introspection: %v", err)
	}
	withoutRemote.Close()
	config.IntrospectionURL = "https://issuer.example/introspect"
	if _, err := New(config); err == nil {
		t.Fatal("partial introspection configuration accepted")
	}
	config.IntrospectionClientID = "client"
	config.IntrospectionClientSecret = "secret"
	config.IntrospectionAudience = "telemetry"
	if _, err := New(config); err == nil {
		t.Fatal("reserved file ID accepted with introspection enabled")
	}
}

func TestFailedConnectionsDoNotCreateOfflineCache(t *testing.T) {
	var status atomic.Int32
	checker := testIntrospector(t, &status)
	path := filepath.Join(t.TempDir(), "credentials.json")
	content := fmt.Sprintf(`{"credentials":[{"id":"reader","role":"reader","key":%q},{"id":"local","role":"writer","key":%q}]}`, readerKey, writerKey)
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	config := DefaultConfig(path)
	config.MaxClients = 1
	config.IntrospectionURL = checker.config.URL
	config.IntrospectionClientID = checker.config.ClientID
	config.IntrospectionClientSecret = checker.config.ClientSecret
	config.IntrospectionAudience = checker.config.Audience
	config.introspectionHTTPClient = checker.client
	s, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	app := httptest.NewServer(s.Handler())
	t.Cleanup(func() { s.Close(); app.Close() })
	local := dial(t, app.URL, writerKey)
	exchange(t, local, batch)

	req, _ := http.NewRequest(http.MethodGet, app.URL+"/v1/telemetry/stream", nil)
	req.Header.Set("Authorization", "Bearer "+remoteKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode == http.StatusSwitchingProtocols {
		t.Fatal("invalid handshake unexpectedly succeeded")
	}
	rejected := dial(t, app.URL, remoteKey)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, _, err := rejected.Read(ctx); websocket.CloseStatus(err) != websocket.StatusTryAgainLater {
		t.Fatalf("capacity rejection: %v", err)
	}
	status.Store(1)
	header := http.Header{"Authorization": {"Bearer " + remoteKey}}
	conn, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(app.URL, "http")+"/v1/telemetry/stream",
		&websocket.DialOptions{HTTPHeader: header})
	if conn != nil {
		conn.CloseNow()
	}
	if err == nil || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("failed handshake enabled offline authentication: %v", err)
	}
}

func TestMixedWriterAuthentication(t *testing.T) {
	var status atomic.Int32
	checker := testIntrospector(t, &status)
	path := filepath.Join(t.TempDir(), "credentials.json")
	content := fmt.Sprintf(`{"credentials":[{"id":"local","role":"writer","key":%q},{"id":"reader","role":"reader","key":%q}]}`, writerKey, readerKey)
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	config := DefaultConfig(path)
	config.IntrospectionURL = checker.config.URL
	config.IntrospectionClientID = checker.config.ClientID
	config.IntrospectionClientSecret = checker.config.ClientSecret
	config.IntrospectionAudience = checker.config.Audience
	config.introspectionHTTPClient = checker.client
	s, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	app := httptest.NewServer(s.Handler())
	t.Cleanup(func() { s.Close(); app.Close() })

	local := dial(t, app.URL, writerKey)
	exchange(t, local, batch)
	remote := dial(t, app.URL, remoteKey)
	exchange(t, remote, batch)
	clients, _ := s.state.snapshot()
	found := false
	for _, client := range clients {
		found = found || client.ID == "remote:123"
	}
	if !found {
		t.Fatal("remote writer was not namespaced")
	}
	req, _ := http.NewRequest(http.MethodGet, app.URL+"/v1/telemetry/stream", nil)
	req.Header.Set("Authorization", "Bearer "+readerKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("reader got writer access: %d", resp.StatusCode)
	}
	status.Store(4)
	req, _ = http.NewRequest(http.MethodGet, app.URL+"/v1/telemetry/stream", nil)
	req.Header.Set("Authorization", "Bearer "+remoteKey+"-other")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("provider client-authentication error: %d", resp.StatusCode)
	}
	status.Store(2)
	s.remote.mu.Lock()
	for _, record := range s.remote.records {
		record.lastSuccess = time.Now().Add(-remoteRecheck)
	}
	s.remote.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _, err = remote.Read(ctx)
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("revoked remote writer stayed connected: %v", err)
	}
	if ack := exchange(t, local, batch); ack["type"] != "telemetry.ack" {
		t.Fatalf("local writer stopped working: %v", ack)
	}
}
