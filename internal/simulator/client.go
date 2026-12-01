package simulator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"
)

type pendingBatch struct {
	id   string
	data []byte
}

type response struct {
	data []byte
	err  error
}

type retryError struct{ delay time.Duration }

func (e retryError) Error() string { return fmt.Sprintf("receiver requested retry after %s", e.delay) }

type permanentError struct{ reason string }

func (e permanentError) Error() string { return e.reason }

func validateEndpoint(raw string, allowInsecure bool) error {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" ||
		u.Fragment != "" || u.Opaque != "" || (u.Scheme != "wss" && u.Scheme != "ws") {
		return errors.New("endpoint must be a ws or wss URL without credentials, query, or fragment")
	}
	if u.Scheme == "ws" && !allowInsecure {
		return errors.New("ws requires explicit -allow-insecure; use wss outside a trusted demo network")
	}
	return nil
}

// Run connects one simulated gateway per writer credential until cancelled.
func Run(ctx context.Context, endpoint string, writers []Credential, interval, presenceCycle time.Duration, allowInsecure bool) error {
	if err := validateEndpoint(endpoint, allowInsecure); err != nil {
		return err
	}
	if interval < time.Second || interval > 300*time.Second {
		return errors.New("interval must be between 1s and 300s")
	}
	if presenceCycle < 0 || (presenceCycle > 0 && presenceCycle < 12*interval) {
		return errors.New("presence cycle must be zero or at least 12 batch intervals")
	}
	if len(writers) == 0 || len(writers) > 256 {
		return errors.New("expected 1 to 256 writer credentials")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errorsOut := make(chan error, len(writers))
	var wg sync.WaitGroup
	start := time.Now()
	for i, writer := range writers {
		p, err := newPilot(i, start)
		if err != nil {
			cancel()
			wg.Wait()
			return fmt.Errorf("create pilot: %w", err)
		}
		wg.Add(1)
		go func(i int, credential Credential, p *pilot) {
			defer wg.Done()
			if err := wait(ctx, time.Duration(i)*interval/time.Duration(len(writers))); err != nil {
				return
			}
			if err := runPilot(ctx, endpoint, credential, p, interval, presenceCycle); err != nil {
				errorsOut <- fmt.Errorf("%s: %w", credential.ID, err)
			}
		}(i, writer, p)
	}
	select {
	case <-ctx.Done():
		wg.Wait()
		return nil
	case err := <-errorsOut:
		cancel()
		wg.Wait()
		return err
	}
}

func wait(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func presenceWindow(index int, start, now time.Time, cycle time.Duration) (online bool, until time.Time) {
	if cycle == 0 {
		return true, time.Time{}
	}
	var leave, rejoin time.Duration
	switch index % 10 {
	case 0:
		leave, rejoin = cycle/100*55, cycle/100*80
	case 1:
		leave, rejoin = cycle/100*70, cycle/100*90
	case 4:
		leave, rejoin = cycle/100*40, cycle/100*85
	case 9:
		leave, rejoin = cycle/100*50, cycle/100*75
	default:
		return true, time.Time{}
	}
	elapsed := max(time.Duration(0), now.Sub(start))
	base := start.Add(elapsed / cycle * cycle)
	phase := elapsed % cycle
	if phase < leave {
		return true, base.Add(leave)
	}
	if phase < rejoin {
		return false, base.Add(rejoin)
	}
	return true, base.Add(cycle + leave)
}

func runPilot(ctx context.Context, endpoint string, credential Credential, p *pilot, interval, presenceCycle time.Duration) error {
	var pending *pendingBatch
	backoff := time.Second
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for ctx.Err() == nil {
		online, until := presenceWindow(p.index, p.start, time.Now(), presenceCycle)
		if !online {
			if wait(ctx, time.Until(until)) != nil {
				return nil
			}
			continue
		}
		connectionCtx := ctx
		stopPresence := func() {}
		if !until.IsZero() {
			connectionCtx, stopPresence = context.WithDeadline(ctx, until)
		}
		headers := http.Header{}
		headers.Set("Authorization", "Bearer "+credential.Key)
		dialCtx, cancel := context.WithTimeout(connectionCtx, 15*time.Second)
		conn, resp, err := websocket.Dial(dialCtx, endpoint, &websocket.DialOptions{HTTPClient: client, HTTPHeader: headers})
		cancel()
		if err != nil {
			stopPresence()
			delay := backoff
			if resp != nil {
				if resp.Body != nil {
					resp.Body.Close()
				}
				if resp.StatusCode >= 300 && resp.StatusCode < 500 && resp.StatusCode != 408 && resp.StatusCode != 429 {
					return permanentError{fmt.Sprintf("handshake rejected (HTTP %d)", resp.StatusCode)}
				}
				if resp.StatusCode == 429 || resp.StatusCode == 503 {
					delay = retryAfter(resp.Header.Get("Retry-After"), time.Now(), delay)
				}
			}
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("%q: connection unavailable; retrying", credential.ID)
			if wait(ctx, delay+jitter()) != nil {
				return nil
			}
			backoff = min(backoff*2, 60*time.Second)
			continue
		}
		log.Printf("%q: connected", credential.ID)
		err = runConnection(connectionCtx, conn, p, interval, &pending, func() { backoff = time.Second })
		conn.CloseNow()
		stopPresence()
		if ctx.Err() != nil {
			return nil
		}
		var permanent permanentError
		if errors.As(err, &permanent) {
			return permanent
		}
		if !until.IsZero() && !time.Now().Before(until) {
			log.Printf("%q: scheduled departure", credential.ID)
			backoff = time.Second
			continue
		}
		delay := backoff
		var retry retryError
		if errors.As(err, &retry) && retry.delay > delay {
			delay = retry.delay
		}
		log.Printf("%q: disconnected (%v); retrying", credential.ID, err)
		if wait(ctx, delay+jitter()) != nil {
			return nil
		}
		backoff = min(backoff*2, 60*time.Second)
	}
	return nil
}

func jitter() time.Duration { return time.Duration(rand.Int64N(int64(500 * time.Millisecond))) }

func retryAfter(raw string, now time.Time, fallback time.Duration) time.Duration {
	var delay time.Duration
	if seconds, err := strconv.ParseInt(raw, 10, 64); err == nil && seconds >= 0 {
		if seconds > 86400 {
			seconds = 86400
		}
		delay = time.Duration(seconds) * time.Second
	} else if date, err := http.ParseTime(raw); err == nil && date.After(now) {
		delay = min(date.Sub(now), 24*time.Hour)
	}
	return max(fallback, delay)
}

func runConnection(ctx context.Context, conn *websocket.Conn, p *pilot, interval time.Duration, pending **pendingBatch, acknowledged func()) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	conn.SetReadLimit(16 << 10)
	responses := make(chan response, 2)
	go func() {
		for {
			kind, data, err := conn.Read(ctx)
			if err == nil && kind != websocket.MessageText {
				err = permanentError{"non-text receiver response"}
			}
			select {
			case responses <- response{data: data, err: err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	go func() {
		ticker := time.NewTicker(20 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				pingCtx, done := context.WithTimeout(ctx, 10*time.Second)
				err := conn.Ping(pingCtx)
				done()
				if err != nil {
					select {
					case responses <- response{err: err}:
					case <-ctx.Done():
					}
					return
				}
			}
		}
	}()
	for ctx.Err() == nil {
		if *pending == nil {
			next, err := p.next(time.Now(), interval)
			if err != nil {
				return permanentError{fmt.Sprintf("generate batch: %v", err)}
			}
			data, err := json.Marshal(next)
			if err != nil {
				return permanentError{fmt.Sprintf("serialize batch: %v", err)}
			}
			*pending = &pendingBatch{id: next.BatchID, data: data}
		}
		sendCtx, done := context.WithTimeout(ctx, 30*time.Second)
		err := conn.Write(sendCtx, websocket.MessageText, (*pending).data)
		if err == nil {
			select {
			case <-sendCtx.Done():
				err = sendCtx.Err()
			case received := <-responses:
				err = validateResponse(received, (*pending).id)
			}
		}
		done()
		if err != nil {
			return err
		}
		*pending = nil
		acknowledged()
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		case received := <-responses:
			timer.Stop()
			if received.err != nil {
				return classifyClose(received.err)
			}
			return permanentError{"unsolicited receiver response"}
		}
	}
	return ctx.Err()
}

func classifyClose(err error) error {
	switch websocket.CloseStatus(err) {
	case websocket.StatusProtocolError, websocket.StatusUnsupportedData, websocket.StatusInvalidFramePayloadData,
		websocket.StatusPolicyViolation, websocket.StatusMessageTooBig:
		return permanentError{fmt.Sprintf("receiver closed with protocol/policy status %d", websocket.CloseStatus(err))}
	default:
		return err
	}
}

func validateResponse(received response, expected string) error {
	if received.err != nil {
		return classifyClose(received.err)
	}
	decoder := json.NewDecoder(bytes.NewReader(received.data))
	decoder.DisallowUnknownFields()
	var message struct {
		Type              string `json:"type"`
		SchemaVersion     int    `json:"schema_version"`
		BatchID           string `json:"batch_id"`
		Code              string `json:"code"`
		RetryAfterSeconds int    `json:"retry_after_seconds"`
	}
	if err := decoder.Decode(&message); err != nil {
		return permanentError{"invalid receiver response"}
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return permanentError{"invalid receiver response"}
	}
	if message.SchemaVersion != 1 {
		return permanentError{"unsupported receiver version"}
	}
	if message.Type == "telemetry.error" {
		if message.BatchID == "" && message.Code == "rate_limited" && message.RetryAfterSeconds >= 1 && message.RetryAfterSeconds <= 86400 {
			return retryError{time.Duration(message.RetryAfterSeconds) * time.Second}
		}
		return permanentError{"receiver rejected batch"}
	}
	if message.Type != "telemetry.ack" || message.BatchID != expected || message.Code != "" || message.RetryAfterSeconds != 0 {
		return permanentError{"receiver acknowledged an unexpected batch"}
	}
	return nil
}
