package rediskit

import (
	"errors"
	"testing"
	"time"
)

func TestLockManagerTryLockAndRelease(t *testing.T) {
	store := NewMemoryStore()
	manager := NewLockManager(store, "lock")

	lock, ok, err := manager.TryLock(t.Context(), "job:1", time.Minute)
	if err != nil || !ok {
		t.Fatalf("expected lock acquired: %v %v", ok, err)
	}

	_, ok, err = manager.TryLock(t.Context(), "job:1", time.Minute)
	if err != nil || ok {
		t.Fatalf("expected second lock denied: %v %v", ok, err)
	}

	released, err := lock.Release(t.Context())
	if err != nil || !released {
		t.Fatalf("expected release ok: %v %v", released, err)
	}

	_, ok, err = manager.TryLock(t.Context(), "job:1", time.Minute)
	if err != nil || !ok {
		t.Fatalf("expected lock acquired after release: %v %v", ok, err)
	}
}

func TestLockReleaseDoesNotDeleteOtherOwner(t *testing.T) {
	store := NewMemoryStore()
	manager := NewLockManager(store, "lock")

	lock, ok, err := manager.TryLock(t.Context(), "job:1", time.Minute)
	if err != nil || !ok {
		t.Fatalf("expected lock acquired: %v %v", ok, err)
	}
	if err := store.SetString(t.Context(), lock.Key(), "other-token", time.Minute); err != nil {
		t.Fatal(err)
	}

	released, err := lock.Release(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if released {
		t.Fatal("release should not delete a lock owned by another token")
	}
	value, err := store.GetString(t.Context(), lock.Key())
	if err != nil || value != "other-token" {
		t.Fatalf("unexpected lock value: %q %v", value, err)
	}
}

func TestLockManagerValidation(t *testing.T) {
	manager := NewLockManager(nil, "lock")
	if _, _, err := manager.TryLock(t.Context(), "job:1", time.Minute); !errors.Is(err, ErrNilStore) {
		t.Fatalf("unexpected err: %v", err)
	}

	manager = NewLockManager(NewMemoryStore(), "lock")
	if _, _, err := manager.TryLock(t.Context(), "job:1", 0); !errors.Is(err, ErrInvalidLockTTL) {
		t.Fatalf("unexpected err: %v", err)
	}
}
