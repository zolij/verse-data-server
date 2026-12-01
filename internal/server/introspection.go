package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"
)

type introspectionConfig struct {
	URL, ClientID, ClientSecret, Audience string
}

type introspector struct {
	config introspectionConfig
	client *http.Client
}

type introspectionResult struct {
	subject string
	expires time.Time
}

var errIntrospectionUnavailable = errors.New("introspection unavailable")
var errIntrospectionInvalid = errors.New("introspection rejected credential")
var errIntrospectionProtocol = errors.New("introspection protocol or client authentication failed")

func newIntrospector(config introspectionConfig, client *http.Client) (*introspector, error) {
	u, err := url.Parse(config.URL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		u.Fragment != "" || config.ClientID == "" || config.ClientSecret == "" || config.Audience == "" {
		return nil, errors.New("invalid introspection configuration")
	}
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	copy := *client
	copy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &introspector{config: config, client: &copy}, nil
}

func validSubject(subject string) bool {
	if len(subject) == 0 || len(subject) > 96 {
		return false
	}
	for _, c := range subject {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' ||
			c >= '0' && c <= '9' || strings.ContainsRune("._~-", c)) {
			return false
		}
	}
	return true
}

func (i *introspector) check(ctx context.Context, token string) (introspectionResult, error) {
	form := url.Values{"token": {token}, "token_type_hint": {"access_token"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, i.config.URL, strings.NewReader(form.Encode()))
	if err != nil {
		return introspectionResult{}, fmt.Errorf("create introspection request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.SetBasicAuth(url.QueryEscape(i.config.ClientID), url.QueryEscape(i.config.ClientSecret))
	resp, err := i.client.Do(req)
	if err != nil {
		return introspectionResult{}, fmt.Errorf("%w: request failed", errIntrospectionUnavailable)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		return introspectionResult{}, fmt.Errorf("%w: HTTP %d", errIntrospectionUnavailable, resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		return introspectionResult{}, fmt.Errorf("%w: HTTP %d", errIntrospectionProtocol, resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16385))
	if err != nil {
		return introspectionResult{}, fmt.Errorf("%w: response read failed", errIntrospectionUnavailable)
	}
	if len(body) > 16384 {
		return introspectionResult{}, fmt.Errorf("%w: response too large", errIntrospectionProtocol)
	}
	if !utf8.Valid(body) {
		return introspectionResult{}, errIntrospectionProtocol
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	if _, err := readValue(decoder, 0); err != nil {
		return introspectionResult{}, errIntrospectionProtocol
	}
	var response struct {
		Active  *bool           `json:"active"`
		Subject string          `json:"sub"`
		Scope   string          `json:"scope"`
		Aud     json.RawMessage `json:"aud"`
		Exp     *int64          `json:"exp"`
	}
	if err := json.Unmarshal(body, &response); err != nil || response.Active == nil {
		return introspectionResult{}, errIntrospectionProtocol
	}
	if !*response.Active {
		return introspectionResult{}, errIntrospectionInvalid
	}
	var audience string
	var audiences []string
	if err := json.Unmarshal(response.Aud, &audience); err == nil {
		audiences = []string{audience}
	} else if err := json.Unmarshal(response.Aud, &audiences); err != nil {
		return introspectionResult{}, errIntrospectionProtocol
	}
	allowedAudience := false
	for _, audience := range audiences {
		allowedAudience = allowedAudience || audience == i.config.Audience
	}
	allowedScope := false
	for _, scope := range strings.Split(response.Scope, " ") {
		allowedScope = allowedScope || scope == "telemetry:write"
	}
	if !validSubject(response.Subject) || !allowedAudience || !allowedScope {
		return introspectionResult{}, errIntrospectionInvalid
	}
	var expires time.Time
	if response.Exp != nil {
		expires = time.Unix(*response.Exp, 0)
		if !time.Now().Before(expires) {
			return introspectionResult{}, errIntrospectionInvalid
		}
	}
	return introspectionResult{subject: response.Subject, expires: expires}, nil
}
