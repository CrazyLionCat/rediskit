package rediskit

import (
	"errors"
	"testing"
	"time"
)

func TestFixedWindowLimiterAllow(t *testing.T) {
	store := NewMemoryStore()
	limiter := NewFixedWindowLimiter(store, "rate")

	first, err := limiter.Allow(t.Context(), "login:alice", 2, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if !first.Allowed || first.Count != 1 || first.Remaining != 1 {
		t.Fatalf("unexpected first result: %#v", first)
	}

	second, err := limiter.Allow(t.Context(), "login:alice", 2, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if !second.Allowed || second.Count != 2 || second.Remaining != 0 {
		t.Fatalf("unexpected second result: %#v", second)
	}

	third, err := limiter.Allow(t.Context(), "login:alice", 2, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if third.Allowed || third.Count != 3 || third.Remaining != 0 {
		t.Fatalf("unexpected third result: %#v", third)
	}
}

func TestFixedWindowLimiterExpires(t *testing.T) {
	now := time.Date(2026, 5, 8, 10, 0, 0, 0, time.UTC)
	store := NewMemoryStore()
	store.SetNow(func() time.Time { return now })
	limiter := NewFixedWindowLimiter(store, "rate")

	if _, err := limiter.Allow(t.Context(), "login:alice", 1, time.Second); err != nil {
		t.Fatal(err)
	}
	if result, err := limiter.Allow(t.Context(), "login:alice", 1, time.Second); err != nil || result.Allowed {
		t.Fatalf("expected limited before expiration: %#v %v", result, err)
	}

	now = now.Add(time.Second)
	if result, err := limiter.Allow(t.Context(), "login:alice", 1, time.Second); err != nil || !result.Allowed || result.Count != 1 {
		t.Fatalf("expected reset after expiration: %#v %v", result, err)
	}
}

func TestFixedWindowLimiterValidation(t *testing.T) {
	limiter := NewFixedWindowLimiter(nil, "rate")
	if _, err := limiter.Allow(t.Context(), "k", 1, time.Minute); !errors.Is(err, ErrNilStore) {
		t.Fatalf("unexpected err: %v", err)
	}

	limiter = NewFixedWindowLimiter(NewMemoryStore(), "rate")
	if _, err := limiter.Allow(t.Context(), "k", 0, time.Minute); !errors.Is(err, ErrInvalidRateLimit) {
		t.Fatalf("unexpected err: %v", err)
	}
	if _, err := limiter.Allow(t.Context(), "k", 1, 0); !errors.Is(err, ErrInvalidRateLimit) {
		t.Fatalf("unexpected err: %v", err)
	}
}
