package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func TestIntrospectionContract(t *testing.T) {
	var response string
	var status int
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, secret, ok := r.BasicAuth()
		if !ok || id != url.QueryEscape("client+id") || secret != url.QueryEscape("secret value") ||
			r.Method != "POST" || r.FormValue("token") != "writer-token" ||
			r.FormValue("token_type_hint") != "access_token" {
			t.Error("invalid introspection request")
		}
		w.WriteHeader(status)
		fmt.Fprint(w, response)
	}))
	defer server.Close()
	checker, err := newIntrospector(introspectionConfig{
		URL: server.URL, ClientID: "client+id", ClientSecret: "secret value", Audience: "telemetry",
	}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, body string
		status     int
		wantErr    error
	}{
		{"valid", `{"active":true,"sub":"pilot-1","scope":"telemetry:write","aud":"telemetry"}`, 200, nil},
		{"array audience", `{"active":true,"sub":"pilot-1","scope":"read telemetry:write","aud":["other","telemetry"]}`, 200, nil},
		{"inactive", `{"active":false}`, 200, errIntrospectionInvalid},
		{"wrong audience", `{"active":true,"sub":"pilot","scope":"telemetry:write","aud":"other"}`, 200, errIntrospectionInvalid},
		{"wrong scope", `{"active":true,"sub":"pilot","scope":"read","aud":"telemetry"}`, 200, errIntrospectionInvalid},
		{"invalid subject", `{"active":true,"sub":"remote:pilot","scope":"telemetry:write","aud":"telemetry"}`, 200, errIntrospectionInvalid},
		{"duplicate active", `{"active":false,"active":true,"sub":"pilot","scope":"telemetry:write","aud":"telemetry"}`, 200, errIntrospectionProtocol},
		{"expired", fmt.Sprintf(`{"active":true,"sub":"pilot","scope":"telemetry:write","aud":"telemetry","exp":%d}`, time.Now().Add(-time.Hour).Unix()), 200, errIntrospectionInvalid},
		{"invalid client", `{}`, 401, errIntrospectionProtocol},
		{"malformed response", `{`, 200, errIntrospectionProtocol},
		{"unavailable", `{}`, 503, errIntrospectionUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			response, status = tt.body, tt.status
			got, err := checker.check(context.Background(), "writer-token")
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("got error %v, want %v", err, tt.wantErr)
			}
			if err == nil && got.subject != "pilot-1" {
				t.Fatalf("unexpected subject %q", got.subject)
			}
		})
	}
}
