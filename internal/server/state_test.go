package server

import (
	"errors"
	"testing"
	"time"
)

func TestReplayAndTakeover(t *testing.T) {
	s := newState("epoch", 2, 1024, 2, time.Hour)
	owner, err := s.connect("a")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	s.clock = func() time.Time { return now }
	if duplicate, err := s.accept("a", owner, "id", []byte("first"), now); err != nil || duplicate {
		t.Fatalf("first: duplicate=%v err=%v", duplicate, err)
	}
	if duplicate, err := s.accept("a", owner, "id", []byte("first"), now); err != nil || !duplicate {
		t.Fatalf("replay: duplicate=%v err=%v", duplicate, err)
	}
	if _, err := s.accept("a", owner, "id", []byte("different"), now); !errors.Is(err, errConflict) {
		t.Fatalf("conflicting replay: %v", err)
	}
	next, err := s.connect("a")
	if err != nil {
		t.Fatal(err)
	}
	s.disconnect("a", owner)
	if _, err := s.accept("a", owner, "other", []byte("old"), now); !errors.Is(err, errSuperseded) {
		t.Fatalf("old owner: %v", err)
	}
	clients, _ := s.snapshot()
	if len(clients) != 1 || !clients[0].Connected {
		t.Fatal("old disconnect changed new owner")
	}
	now = now.Add(time.Hour)
	if _, err := s.accept("a", next, "id", []byte("later"), now); err != nil {
		t.Fatalf("expired replay: %v", err)
	}
}

func TestCapacityAndSubscriberOverflow(t *testing.T) {
	s := newState("epoch", 1, 5, 1, time.Hour)
	owner, _ := s.connect("a")
	sub, snapshot, revision := s.subscribe(1)
	if len(snapshot) != 1 || revision == 0 {
		t.Fatal("missing initial snapshot")
	}

	now := time.Now()
	if _, err := s.accept("a", owner, "one", []byte("first"), now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.accept("a", owner, "two", []byte("next"), now); !errors.Is(err, errCapacity) {
		t.Fatalf("expected capacity rejection: %v", err)
	}
	s.disconnect("a", owner)
	select {
	case <-sub.done:
	default:
		t.Fatal("slow subscriber was not disconnected")
	}
	s.unsubscribe(sub)
}

func TestRateLimitSurvivesReconnect(t *testing.T) {
	s := newState("epoch", 1, 1024, 10, time.Hour)
	owner, err := s.connect("a")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	for i := 0; i < 10; i++ {
		if !s.allow("a", now) {
			t.Fatalf("request %d was unexpectedly limited", i)
		}
	}
	s.disconnect("a", owner)
	if _, err := s.connect("a"); err != nil {
		t.Fatal(err)
	}
	if s.allow("a", now) {
		t.Fatal("reconnect reset the rate limit")
	}
	if !s.allow("a", now.Add(200*time.Millisecond)) {
		t.Fatal("rate limit did not refill")
	}
}
