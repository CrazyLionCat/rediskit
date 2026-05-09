package lock

import (
	"context"
	"errors"
	"testing"
	"time"

	commonredis "github.com/CrazyLionCat/rediskit"
)

func TestTryLockUnlockAndRenew(t *testing.T) {
	store := commonredis.NewMemoryStore()
	SetStore(store)

	acquired, ok, err := TryLock(t.Context(), "job:1", time.Minute)
	if err != nil || !ok {
		t.Fatalf("try lock: %#v %v", acquired, err)
	}
	if acquired.Key() != "lock:job:1" || acquired.Token() == "" {
		t.Fatalf("unexpected lock: %#v", acquired)
	}
	_, ok, err = TryLock(t.Context(), "job:1", time.Minute)
	if err != nil || ok {
		t.Fatalf("second lock should fail: %v %v", ok, err)
	}
	if err := Renew(t.Context(), acquired, time.Minute); err != nil {
		t.Fatalf("renew: %v", err)
	}
	if err := Unlock(t.Context(), acquired); err != nil {
		t.Fatalf("unlock: %v", err)
	}
}

func TestUnlockNotHeld(t *testing.T) {
	SetStore(commonredis.NewMemoryStore())
	if err := Unlock(t.Context(), Lock{key: "lock:job:1", token: "missing"}); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("expected not held, got %v", err)
	}
}

func TestLockWithTimeoutCancelled(t *testing.T) {
	SetStore(commonredis.NewMemoryStore())
	ctx, cancel := contextWithCancel(t)
	cancel()
	_, ok, err := LockWithTimeout(ctx, "job:2", time.Minute, time.Second)
	if err == nil || ok {
		t.Fatalf("expected cancellation: %v %v", ok, err)
	}
}

func contextWithCancel(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithCancel(t.Context())
}
