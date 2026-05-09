package lock

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	commonredis "github.com/CrazyLionCat/rediskit"
)

const keyPrefix = "lock"

var ErrNotHeld = errors.New("redis lock is not held by current owner")

type Lock struct {
	key   string
	token string
}

var (
	managerMu      sync.RWMutex
	defaultStore   commonredis.Store = commonredis.NewMemoryStore()
	defaultManager                   = commonredis.NewLockManager(defaultStore, keyPrefix)
)

func SetStore(store commonredis.Store) {
	if store == nil {
		return
	}
	managerMu.Lock()
	defer managerMu.Unlock()
	defaultStore = store
	defaultManager = commonredis.NewLockManager(store, keyPrefix)
}

func KeyPrefix() string {
	return keyPrefix
}

func (l Lock) Key() string {
	return l.key
}

func (l Lock) Token() string {
	return l.token
}

func TryLock(ctx context.Context, key string, ttl time.Duration) (Lock, bool, error) {
	if err := ctx.Err(); err != nil {
		return Lock{}, false, err
	}
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	key = normalizeKey(key)
	if key == "" {
		return Lock{}, false, errors.New("lock key is empty")
	}
	managerMu.RLock()
	manager := defaultManager
	managerMu.RUnlock()
	acquired, ok, err := manager.TryLock(ctx, key, ttl)
	if err != nil || !ok {
		return Lock{}, ok, err
	}
	return Lock{
		key:   acquired.Key(),
		token: acquired.Token(),
	}, true, nil
}

func LockWithTimeout(ctx context.Context, key string, ttl time.Duration, wait time.Duration) (Lock, bool, error) {
	deadline := time.Now().Add(wait)
	for {
		if err := ctx.Err(); err != nil {
			return Lock{}, false, err
		}
		lock, ok, err := TryLock(ctx, key, ttl)
		if err != nil || ok || wait <= 0 || time.Now().After(deadline) {
			return lock, ok, err
		}
		select {
		case <-ctx.Done():
			return Lock{}, false, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func Unlock(ctx context.Context, lock Lock) error {
	if strings.TrimSpace(lock.key) == "" || strings.TrimSpace(lock.token) == "" {
		return ErrNotHeld
	}
	managerMu.RLock()
	store := defaultStore
	managerMu.RUnlock()
	ok, err := store.CompareAndDelete(ctx, lock.key, lock.token)
	if err != nil {
		return err
	}
	if !ok {
		return ErrNotHeld
	}
	return nil
}

func Renew(ctx context.Context, lock Lock, ttl time.Duration) error {
	if strings.TrimSpace(lock.key) == "" || strings.TrimSpace(lock.token) == "" {
		return ErrNotHeld
	}
	if ttl <= 0 {
		return errors.New("lock ttl must be positive")
	}
	managerMu.RLock()
	store := defaultStore
	managerMu.RUnlock()
	value, err := store.GetString(ctx, lock.key)
	if err != nil {
		return err
	}
	if value != lock.token {
		return ErrNotHeld
	}
	return store.Expire(ctx, lock.key, ttl)
}

func normalizeKey(key string) string {
	return strings.Trim(strings.TrimSpace(key), ":")
}
