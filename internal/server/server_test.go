package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

const writerKey = "writer-test-key-01234567890123456789"
const readerKey = "reader-test-key-01234567890123456789"
const batch = `{"type":"telemetry.batch","schema_version":1,"app_version":"test","session_id":"00000000-0000-4000-8000-000000000001","stream_id":"00000000-0000-4000-8000-000000000002","batch_id":"00000000-0000-4000-8000-000000000003","sequence":1,"window_started_at":"2026-01-01T00:00:00Z","window_ended_at":"2026-01-01T00:00:05Z","frames_received":2,"snapshot":{"actor.vitals.heart_rate":{"value":75,"updated_at":"2026-01-01T00:00:04Z","last_known":false}},"statistics":{},"events":[],"loss":{"batches_dropped":0,"events_dropped":0}}`

func testServer(t *testing.T) (*Server, *httptest.Server, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "credentials.json")
	content := fmt.Sprintf(`{"credentials":[{"id":"a","key":%q,"role":"writer"},{"id":"ui","key":%q,"role":"reader"}]}`, writerKey, readerKey)
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	s, err := New(DefaultConfig(path))
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(s.Handler())
	t.Cleanup(func() { s.Close(); httpServer.Close() })
	return s, httpServer, path
}

func dial(t *testing.T, address, key string) *websocket.Conn {
	t.Helper()
	header := http.Header{}
	header.Set("Authorization", "Bearer "+key)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(address, "http")+"/v1/telemetry/stream", &websocket.DialOptions{HTTPHeader: header})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.CloseNow() })
	return conn
}

func exchange(t *testing.T, conn *websocket.Conn, data string) map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := conn.Write(ctx, websocket.MessageText, []byte(data)); err != nil {
		t.Fatal(err)
	}
	_, reply, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var result map[string]any
	if err := json.Unmarshal(reply, &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestGatewayProtocolAndReplay(t *testing.T) {
	s, httpServer, _ := testServer(t)
	conn := dial(t, httpServer.URL, writerKey)
	ack := exchange(t, conn, batch)
	if ack["type"] != "telemetry.ack" || ack["batch_id"] != "00000000-0000-4000-8000-000000000003" {
		t.Fatalf("invalid ack: %v", ack)
	}
	_, rev := s.state.snapshot()
	exchange(t, conn, batch)
	_, next := s.state.snapshot()
	if next != rev {
		t.Fatalf("duplicate changed state: %d != %d", next, rev)
	}

	req, _ := http.NewRequest(http.MethodGet, httpServer.URL+"/v1/clients", nil)
	req.Header.Set("Authorization", "Bearer "+readerKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("reader status: %d", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), `"actor.vitals.heart_rate"`) {
		t.Fatalf("snapshot absent: %s", body)
	}
}

func TestInvalidBatchAndAuthentication(t *testing.T) {
	_, httpServer, _ := testServer(t)
	req, _ := http.NewRequest(http.MethodGet, httpServer.URL+"/v1/clients", nil)
	req.Header.Set("Authorization", "Bearer "+writerKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("writer can read: %d", resp.StatusCode)
	}
	conn := dial(t, httpServer.URL, writerKey)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := conn.Write(ctx, websocket.MessageText, []byte(strings.Replace(batch, `"sequence":1`, `"sequence":0`, 1))); err != nil {
		t.Fatal(err)
	}
	_, _, err = conn.Read(ctx)
	if websocket.CloseStatus(err) != websocket.StatusInvalidFramePayloadData {
		t.Fatalf("invalid batch: %v", err)
	}
}

func TestCredentialRevocationClosesConnection(t *testing.T) {
	_, httpServer, path := testServer(t)
	conn := dial(t, httpServer.URL, writerKey)
	exchange(t, conn, batch)
	if err := os.WriteFile(path, []byte(fmt.Sprintf(`{"credentials":[{"id":"ui","key":%q,"role":"reader"}]}`, readerKey)), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _, err := conn.Read(ctx)
	if err == nil || errorsIsTimeout(err) {
		t.Fatalf("revoked socket remained open: %v", err)
	}
}

func errorsIsTimeout(err error) bool {
	return errors.Is(err, context.DeadlineExceeded)
}

func TestSSESnapshotThenChange(t *testing.T) {
	_, httpServer, _ := testServer(t)
	writer := dial(t, httpServer.URL, writerKey)
	exchange(t, writer, batch)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, httpServer.URL+"/v1/events", nil)
	req.Header.Set("Authorization", "Bearer "+readerKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 4096), 2<<20)
	readEvent := func(expected string) {
		t.Helper()
		if !scanner.Scan() || scanner.Text() != "event: "+expected {
			t.Fatalf("expected %s: %q, %v", expected, scanner.Text(), scanner.Err())
		}
		if !scanner.Scan() || !strings.HasPrefix(scanner.Text(), "data: ") {
			t.Fatalf("missing data: %v", scanner.Err())
		}
		if !scanner.Scan() || scanner.Text() != "" {
			t.Fatal("missing event delimiter")
		}
	}
	readEvent("snapshot_begin")
	readEvent("snapshot_client")
	readEvent("snapshot_end")
	other := strings.Replace(batch, "000000000003", "000000000004", 1)
	exchange(t, writer, other)
	readEvent("change")
}

func TestMessageSizeBoundary(t *testing.T) {
	_, httpServer, _ := testServer(t)
	conn := dial(t, httpServer.URL, writerKey)
	padding := strings.Repeat("a", (1<<20)-len(batch))
	large := strings.Replace(batch, `"app_version":"test"`, `"app_version":"test`+padding+`"`, 1)
	if len(large) != 1<<20 {
		t.Fatalf("wrong test size %d", len(large))
	}

	if ack := exchange(t, conn, large); ack["type"] != "telemetry.ack" {
		t.Fatalf("boundary ACK: %v", ack)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	large = strings.Replace(large, `"app_version":"test`, `"app_version":"testx`, 1)
	if err := conn.Write(ctx, websocket.MessageText, []byte(large)); err != nil {
		t.Fatal(err)
	}
	_, _, err := conn.Read(ctx)
	if websocket.CloseStatus(err) != websocket.StatusMessageTooBig {
		t.Fatalf("oversized message: %v", err)
	}
}

func TestFragmentedBatchAndLostACKReplay(t *testing.T) {
	s, httpServer, _ := testServer(t)
	first := dial(t, httpServer.URL, writerKey)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := first.Writer(ctx, websocket.MessageText)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := out.Write([]byte(batch[:100])); err != nil {
		t.Fatal(err)
	}
	if _, err := out.Write([]byte(batch[100:])); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	first.CloseNow()
	var received time.Time
	for received.IsZero() {
		clients, _ := s.state.snapshot()
		if len(clients) == 1 && clients[0].ReceivedAt != nil {
			received = *clients[0].ReceivedAt
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("fragmented batch not committed")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	next := dial(t, httpServer.URL, writerKey)
	for {
		s.state.mu.Lock()
		owner := s.state.owners["a"]
		s.state.mu.Unlock()
		if owner >= 2 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("replacement connection not active")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	clients, revision := s.state.snapshot()
	if len(clients) != 1 || clients[0].ReceivedAt == nil {
		t.Fatal("missing saved state")
	}
	ack := exchange(t, next, batch)
	if ack["type"] != "telemetry.ack" {
		t.Fatalf("replay reply: %v", ack)
	}
	clients, after := s.state.snapshot()
	if after != revision || !clients[0].ReceivedAt.Equal(received) {
		t.Fatal("replay was applied twice")
	}
}

func TestDuplicateJSONKeysRejected(t *testing.T) {
	schema, err := compileSchema()
	if err != nil {
		t.Fatal(err)
	}

	payload := strings.Replace(batch, `"sequence":1`, `"sequence":1,"sequence":2`, 1)
	if _, err := validateBatch(schema, []byte(payload)); err == nil {
		t.Fatal("duplicate key accepted")
	}
}

func TestTakeoverAtWriterCapacity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "credentials.json")
	content := fmt.Sprintf(`{"credentials":[{"id":"a","key":%q,"role":"writer"}]}`, writerKey)
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	config := DefaultConfig(path)
	config.MaxWriters = 1
	s, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(s.Handler())
	defer server.Close()
	defer s.Close()
	first := dial(t, server.URL, writerKey)
	exchange(t, first, batch)
	second := dial(t, server.URL, writerKey)
	if ack := exchange(t, second, batch); ack["type"] != "telemetry.ack" {
		t.Fatalf("replay reply: %v", ack)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, _, err := first.Read(ctx); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("previous connection not closed: %v", err)
	}
}
