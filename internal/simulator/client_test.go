package simulator

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestEndpointSecurity(t *testing.T) {
	for _, raw := range []string{
		"https://example.org/stream",
		"wss://user:secret@example.org/stream",
		"wss://example.org/stream?key=secret",
		"wss://example.org/stream#fragment",
	} {
		if err := validateEndpoint(raw, true); err == nil {
			t.Fatalf("accepted %q", raw)
		}
	}
	if err := validateEndpoint("ws://localhost/stream", false); err == nil {
		t.Fatal("unapproved plaintext accepted")
	}
	if err := validateEndpoint("wss://example.org/stream", false); err != nil {
		t.Fatal(err)
	}
}

func TestAuthorizationFailureIsNotRetried(t *testing.T) {
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}))
	defer httpServer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := Run(ctx, "ws"+strings.TrimPrefix(httpServer.URL, "http"), []Credential{
		{ID: "demo", Role: "writer", Key: strings.Repeat("x", 32)},
	}, time.Second, 0, true)
	if err == nil || !strings.Contains(err.Error(), "HTTP 401") {
		t.Fatalf("expected 401 error, got %v", err)
	}
}

func TestPresenceWindows(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		index, second, until int
		online               bool
	}{
		{0, 0, 66, true}, {0, 66, 96, false}, {0, 96, 186, true},
		{1, 84, 108, false}, {4, 48, 102, false}, {9, 60, 90, false},
		{0, 186, 216, false}, {2, 85, 0, true},
	} {
		online, until := presenceWindow(tc.index, start, start.Add(time.Duration(tc.second)*time.Second), 120*time.Second)
		if online != tc.online || (tc.until == 0 && !until.IsZero()) ||
			(tc.until != 0 && !until.Equal(start.Add(time.Duration(tc.until)*time.Second))) {
			t.Errorf("index %d at %ds: online=%t until=%v", tc.index, tc.second, online, until)
		}
	}
	if online, until := presenceWindow(0, start, start.Add(time.Hour), 0); !online || !until.IsZero() {
		t.Fatal("disabled presence cycle scheduled a departure")
	}
}

func TestAcknowledgementAndRetryValidation(t *testing.T) {
	expected := "00000000-0000-4000-8000-000000000003"
	if err := validateResponse(response{data: []byte(`{"type":"telemetry.ack","schema_version":1,"batch_id":"` + expected + `"}`)}, expected); err != nil {
		t.Fatal(err)
	}
	for _, data := range []string{
		`{"type":"telemetry.ack","schema_version":1,"batch_id":"wrong"}`,
		`{"type":"telemetry.ack","schema_version":2,"batch_id":"` + expected + `"}`,
		`{"type":"telemetry.ack","schema_version":1,"batch_id":"` + expected + `","unexpected":true}`,
		`{"type":"telemetry.error","schema_version":1,"code":"rate_limited","retry_after_seconds":0}`,
	} {
		if err := validateResponse(response{data: []byte(data)}, expected); err == nil {
			t.Fatalf("accepted invalid response: %s", data)
		}
	}
	err := validateResponse(response{data: []byte(`{"type":"telemetry.error","schema_version":1,"code":"rate_limited","retry_after_seconds":30}`)}, expected)
	var retry retryError
	if !errors.As(err, &retry) || retry.delay != 30*time.Second {
		t.Fatalf("rate limit: %v", err)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if got := retryAfter(now.Add(45*time.Second).Format(http.TimeFormat), now, time.Second); got != 45*time.Second {
		t.Fatalf("HTTP-date Retry-After: %s", got)
	}
}

func TestFlightPhases(t *testing.T) {
	start := time.Now()
	p, err := newPilot(0, start)
	if err != nil {
		t.Fatal(err)
	}
	parked, err := p.next(start.Add(5*time.Second), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	flying, err := p.next(start.Add(60*time.Second), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	landed, err := p.next(start.Add(115*time.Second), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	const state = "vehicle.state.flight.state.is_landed"
	const speed = "vehicle.state.flight.instruments.speed"
	if parked.Snapshot[state].Value != true || flying.Snapshot[state].Value != false || landed.Snapshot[state].Value != true {
		t.Fatal("flight phases did not change landed state")
	}
	if parked.Snapshot[speed].Value != float64(0) || flying.Snapshot[speed].Value == float64(0) || landed.Snapshot[speed].Value != float64(0) {
		t.Fatal("speed does not match flight phases")
	}
}
