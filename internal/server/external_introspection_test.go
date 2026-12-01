package server

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// This opt-in contract test can target any disposable issuer implementing the
// documented profile. The supplied token must not be a production credential.
func TestExternalIntrospection(t *testing.T) {
	if os.Getenv("TEST_EXTERNAL_INTROSPECTION") != "1" {
		t.Skip("external issuer contract test is not enabled")
	}
	path := filepath.Join(t.TempDir(), "credentials.json")
	if err := os.WriteFile(path, []byte(fmt.Sprintf(
		`{"credentials":[{"id":"reader","role":"reader","key":%q}]}`, readerKey,
	)), 0600); err != nil {
		t.Fatal(err)
	}
	config := DefaultConfig(path)
	config.IntrospectionURL = os.Getenv("TEST_INTROSPECTION_URL")
	config.IntrospectionClientID = os.Getenv("TEST_INTROSPECTION_CLIENT_ID")
	config.IntrospectionClientSecret = os.Getenv("TEST_INTROSPECTION_CLIENT_SECRET")
	config.IntrospectionAudience = os.Getenv("TEST_INTROSPECTION_AUDIENCE")
	s, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	app := httptest.NewServer(s.Handler())
	defer app.Close()
	defer s.Close()
	header := http.Header{}
	header.Set("Authorization", "Bearer "+os.Getenv("TEST_INTROSPECTION_TOKEN"))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(app.URL, "http")+"/v1/telemetry/stream",
		&websocket.DialOptions{HTTPHeader: header})
	if conn != nil {
		defer conn.CloseNow()
	}
	if os.Getenv("TEST_INTROSPECTION_EXPECT") == "inactive" {
		if resp == nil || resp.StatusCode != http.StatusUnauthorized || err == nil {
			t.Fatalf("inactive token not rejected: %v", err)
		}
		return
	}
	if err != nil {
		t.Fatalf("active token rejected: %v", err)
	}
	if ack := exchange(t, conn, batch); ack["type"] != "telemetry.ack" {
		t.Fatalf("unexpected acknowledgment: %v", ack)
	}
	clients, _ := s.state.snapshot()
	if len(clients) != 1 || clients[0].ID != "remote:"+os.Getenv("TEST_INTROSPECTION_SUBJECT") {
		t.Fatal("issuer subject was not reflected in the writer identity")
	}
}
