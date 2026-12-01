package simulator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/zolij/verse-data-server/internal/server"
)

func TestGenerateCredentials(t *testing.T) {
	path := filepath.Join(t.TempDir(), "credentials.json")
	if err := GenerateCredentials(path, 10); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("credential permissions: %o", info.Mode().Perm())
	}
	writers, err := LoadCredentials(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(writers) != 10 {
		t.Fatalf("writers: %d", len(writers))
	}
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := GenerateCredentials(path, 10); err == nil {
		t.Fatal("existing file overwritten")
	}
	after, err := os.ReadFile(path)
	if err != nil || string(after) != string(original) {
		t.Fatal("existing credentials changed")
	}
}

func TestTenSimulatedClientsAgainstServer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "credentials.json")
	if err := GenerateCredentials(path, 10); err != nil {
		t.Fatal(err)
	}
	writers, err := LoadCredentials(path)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var creds credentialsFile
	if err := json.Unmarshal(data, &creds); err != nil {
		t.Fatal(err)
	}
	readerKey := creds.Credentials[len(creds.Credentials)-1].Key
	app, err := server.New(server.DefaultConfig(path))
	if err != nil {
		t.Fatal(err)
	}
	endpoint := httptest.NewServer(app.Handler())
	defer endpoint.Close()
	defer app.Close()
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan struct{})
	var runErr error
	go func() {
		runErr = Run(ctx, "ws"+strings.TrimPrefix(endpoint.URL, "http")+"/v1/telemetry/stream", writers, time.Second, 0, true)
		close(finished)
	}()
	defer func() {
		cancel()
		<-finished
		if runErr != nil {
			t.Errorf("simulator: %v", runErr)
		}
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		req, _ := http.NewRequest(http.MethodGet, endpoint.URL+"/v1/clients", nil)
		req.Header.Set("Authorization", "Bearer "+readerKey)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var result struct {
			Clients []struct {
				ID        string `json:"id"`
				Connected bool   `json:"connected"`
				Batch     struct {
					Sequence   int                      `json:"sequence"`
					Frames     int                      `json:"frames_received"`
					Snapshot   map[string]snapshotValue `json:"snapshot"`
					Statistics map[string]statistic     `json:"statistics"`
				} `json:"batch"`
			} `json:"clients"`
		}
		err = json.NewDecoder(resp.Body).Decode(&result)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 {
			t.Fatalf("snapshot: %d %v", resp.StatusCode, err)
		}
		ready := len(result.Clients) == 10
		names := make(map[string]bool)
		for _, client := range result.Clients {
			if !client.Connected || client.Batch.Sequence < 2 {
				ready = false
				continue
			}
			if client.Batch.Frames != 5 {
				t.Fatalf("unexpected frame count: %d", client.Batch.Frames)
			}
			name, ok := client.Batch.Snapshot["actor.state.player_name"].Value.(string)
			if !ok || !strings.HasPrefix(name, "Synthetic pilot ") {
				t.Fatalf("invalid pilot name: %v", name)
			}
			names[name] = true
			stats := client.Batch.Statistics["actor.vitals.heart_rate"]
			if stats.Count != 5 || stats.Min > stats.Mean || stats.Mean > stats.Max {
				t.Fatalf("invalid statistics: %+v", stats)
			}
		}
		if ready {
			if len(names) != 10 {
				t.Fatalf("non-unique pilots: %v", names)
			}
			break
		}
		select {
		case <-finished:
			t.Fatalf("simulator exited: %v", runErr)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for 10 clients: %+v", result)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestReplayAfterLostAcknowledgement(t *testing.T) {
	first := make(chan []byte, 1)
	replay := make(chan []byte, 1)
	var connections atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		number := connections.Add(1)
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		if number == 1 {
			first <- data
			return
		}
		replay <- data
		var sent struct {
			BatchID string `json:"batch_id"`
		}
		if err := json.Unmarshal(data, &sent); err != nil {
			return
		}
		ack := fmt.Sprintf(`{"type":"telemetry.ack","schema_version":1,"batch_id":%q}`, sent.BatchID)
		if err := conn.Write(ctx, websocket.MessageText, []byte(ack)); err != nil {
			return
		}
		_, _, _ = conn.Read(ctx)
	})
	endpoint := httptest.NewServer(mux)
	defer endpoint.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, "ws"+strings.TrimPrefix(endpoint.URL, "http")+"/", []Credential{{ID: "demo", Role: "writer", Key: strings.Repeat("x", 32)}}, time.Second, 0, true)
	}()
	select {
	case a := <-first:
		select {
		case b := <-replay:
			if string(a) != string(b) {
				t.Fatal("replayed payload changed")
			}
		case <-ctx.Done():
			t.Fatal("missing replay")
		}

	case <-ctx.Done():
		t.Fatal("missing initial batch")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestTelemetryChangesWithTime(t *testing.T) {
	now := time.Now()
	p, err := newPilot(1, now)
	if err != nil {
		t.Fatal(err)
	}

	a, err := p.next(now.Add(5*time.Second), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	b, err := p.next(now.Add(10*time.Second), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	path := "vehicle.state.flight.instruments.speed"
	if a.Snapshot[path].Value == b.Snapshot[path].Value {
		t.Fatal("flight speed did not change")
	}
	if a.SessionID != b.SessionID || a.StreamID != b.StreamID || a.BatchID == b.BatchID || b.Sequence != a.Sequence+1 {
		t.Fatal("invalid batch identity or sequencing")
	}
	if len(a.Events) != 1 || len(b.Events) != 0 {
		t.Fatal("spawn event should occur once")
	}
}

func TestVesselHullTelemetry(t *testing.T) {
	now := time.Now()
	levels := make(map[float64]bool)
	models := make(map[string]bool)
	changed := false
	for index := 0; index < 10; index++ {
		p, err := newPilot(index, now)
		if err != nil {
			t.Fatal(err)
		}
		first, err := p.next(now.Add(5*time.Second), 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		later, err := p.next(now.Add(35*time.Second), 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		path := "vehicle.state.health"
		value, exists := first.Snapshot[path]
		if index%5 == 4 && index != 4 {
			if exists {
				t.Fatal("on-foot pilot received fabricated vessel health")
			}
			if _, exists := first.Snapshot["vehicle.state.class_name"]; exists {
				t.Fatal("on-foot pilot received a vessel model")
			}
			continue
		}
		model, ok := first.Snapshot["vehicle.state.class_name"].Value.(string)
		if !ok || model == "" || strings.HasPrefix(model, "demo_") {
			t.Fatalf("expected a real game vessel class, got %q", model)
		}
		vesselName, ok := first.Snapshot["vehicle.state.name"].Value.(string)
		modelName := strings.ReplaceAll(strings.SplitN(model, "_", 2)[1], "_", " ")
		if !ok || vesselName == "" || vesselName == modelName || strings.HasPrefix(vesselName, "Synthetic") {
			t.Fatalf("expected an individual vessel name, not the model, got %q", vesselName)
		}
		if later.Snapshot["vehicle.state.name"].Value != vesselName || later.Snapshot["vehicle.state.class_name"].Value != model {
			t.Fatal("vessel identity changed between batches")
		}
		models[model] = true
		hull, ok := value.Value.(float64)
		if !exists || !ok || hull < 0 || hull > 1 || value.LastKnown {
			t.Fatalf("invalid hull telemetry for pilot %d: %+v", index, value)
		}
		stats := first.Statistics[path]
		if stats.Count != 5 || stats.Min > stats.Mean || stats.Mean > stats.Max || stats.Last != hull {
			t.Fatalf("invalid hull statistics: %+v", stats)
		}
		levels[hull] = true
		changed = changed || hull != later.Snapshot[path].Value
		if first.Snapshot["game.debug.shard_name"].Value != "Demo shard 1" {
			t.Fatal("fleet operation should share one game server")
		}
	}
	if len(levels) < 4 || !changed {
		t.Fatal("demo hull telemetry must show distinct vessel conditions and change over time")
	}
	if len(models) != 8 {
		t.Fatalf("expected eight distinct vessel models, got %d", len(models))
	}
}

func TestSharedVesselCrew(t *testing.T) {
	now := time.Now()
	pilot, err := newPilot(1, now)
	if err != nil {
		t.Fatal(err)
	}
	gunner, err := newPilot(4, now)
	if err != nil {
		t.Fatal(err)
	}
	a, err := pilot.next(now.Add(5*time.Second), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	b, err := gunner.next(now.Add(5*time.Second), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"vehicle.state.name", "vehicle.state.class_name", "vehicle.state.health", "vehicle.state.shields.level", "vehicle.state.master_mode.mode"} {
		if a.Snapshot[path].Value != b.Snapshot[path].Value {
			t.Errorf("%s differs for shared vessel", path)
		}
	}
	if b.Snapshot["actor.state.crew_role"].Value != "ACTOR_CREW_ROLE_GUNNER" {
		t.Fatal("expected a gunner aboard the shared vessel")
	}
}
