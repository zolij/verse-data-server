package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestLoad200(t *testing.T) {
	if os.Getenv("RUN_LOAD_TEST") != "1" {
		t.Skip("set RUN_LOAD_TEST=1 to run the load test")
	}
	const writers, readers, batches = 200, 10, 3
	file := credentialFile{Credentials: []credential{{ID: "reader", Role: "reader", Key: readerKey}}}
	for i := 0; i < writers; i++ {
		file.Credentials = append(file.Credentials, credential{ID: fmt.Sprintf("gateway-%03d", i), Role: "writer", Key: fmt.Sprintf("writer-%03d-012345678901234567890123456789", i)})
	}
	content, err := json.Marshal(file)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "credentials.json")
	if err := os.WriteFile(path, content, 0600); err != nil {
		t.Fatal(err)
	}
	s, err := New(DefaultConfig(path))
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(s.Handler())
	defer httpServer.Close()
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	conns := make([]*websocket.Conn, 0, writers)
	for i := 0; i < writers; i++ {
		header := http.Header{}
		header.Set("Authorization", "Bearer "+file.Credentials[i+1].Key)
		conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(httpServer.URL, "http")+"/v1/telemetry/stream", &websocket.DialOptions{HTTPHeader: header})
		if err != nil {
			t.Fatalf("connect writer %d: %v", i, err)
		}
		conns = append(conns, conn)
		defer conn.CloseNow()
	}
	readerErrors := make(chan error, readers)
	for i := 0; i < readers; i++ {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, httpServer.URL+"/v1/events", nil)
		req.Header.Set("Authorization", "Bearer "+readerKey)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			t.Fatalf("reader status %d", resp.StatusCode)
		}
		go func() {
			_, err := io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			readerErrors <- err
		}()
	}
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	var mu sync.Mutex
	var maxACK time.Duration
	start := time.Now()
	for i, conn := range conns {
		wg.Add(1)
		go func(i int, conn *websocket.Conn) {
			defer wg.Done()
			timer := time.NewTimer(time.Duration(i) * 5 * time.Second / writers)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				errs <- ctx.Err()
				return
			case <-timer.C:
			}
			for j := 0; j < batches; j++ {
				if j > 0 {
					timer.Reset(5 * time.Second)
					select {
					case <-ctx.Done():
						errs <- ctx.Err()
						return
					case <-timer.C:
					}
				}
				payload := strings.Replace(batch, "000000000003", fmt.Sprintf("%012d", j+10), 1)
				sent := time.Now()
				if err := conn.Write(ctx, websocket.MessageText, []byte(payload)); err != nil {
					errs <- err
					return
				}
				_, reply, err := conn.Read(ctx)
				if err != nil {
					errs <- err
					return
				}
				elapsed := time.Since(sent)
				var ack struct {
					Type    string `json:"type"`
					BatchID string `json:"batch_id"`
				}
				if err := json.Unmarshal(reply, &ack); err != nil || ack.Type != "telemetry.ack" || !strings.HasSuffix(ack.BatchID, fmt.Sprintf("%012d", j+10)) {
					errs <- fmt.Errorf("invalid ACK")
					return
				}
				if elapsed >= 30*time.Second {
					errs <- fmt.Errorf("ACK exceeded 30 seconds: %s", elapsed)
					return
				}
				mu.Lock()
				if elapsed > maxACK {
					maxACK = elapsed
				}
				mu.Unlock()
			}
		}(i, conn)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	select {
	case err := <-readerErrors:
		t.Errorf("reader disconnected during test: %v", err)
	default:
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	t.Logf("writers=%d readers=%d batches=%d payload_bytes=%d duration=%s max_ack=%s heap_alloc=%d sys=%d cpus=%d go=%s",
		writers, readers, writers*batches, len(batch), time.Since(start), maxACK, mem.HeapAlloc, mem.Sys, runtime.NumCPU(), runtime.Version())
}
