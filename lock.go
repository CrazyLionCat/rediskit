package rediskit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strings"
	"time"
)

var ErrInvalidLockTTL = errors.New("redis lock ttl must be greater than zero")

type LockManager struct {
	store  Store
	prefix string
}

type Lock struct {
	store Store
	key   string
	token string
}

func NewLockManager(store Store, prefix string) *LockManager {
	return &LockManager{
		store:  store,
		prefix: strings.Trim(strings.TrimSpace(prefix), ":"),
	}
}

func (m *LockManager) TryLock(ctx context.Context, key string, ttl time.Duration) (*Lock, bool, error) {
	if m == nil || m.store == nil {
		return nil, false, ErrNilStore
	}
	if ttl <= 0 {
		return nil, false, ErrInvalidLockTTL
	}
	token, err := randomToken()
	if err != nil {
		return nil, false, err
	}
	lockKey := PrefixKey(m.prefix, key)
	ok, err := m.store.SetNX(ctx, lockKey, token, ttl)
	if err != nil || !ok {
		return nil, ok, err
	}
	return &Lock{
		store: m.store,
		key:   lockKey,
		token: token,
	}, true, nil
}

func (l *Lock) Key() string {
	if l == nil {
		return ""
	}
	return l.key
}

func (l *Lock) Token() string {
	if l == nil {
		return ""
	}
	return l.token
}

func (l *Lock) Release(ctx context.Context) (bool, error) {
	if l == nil || l.store == nil || l.key == "" || l.token == "" {
		return false, nil
	}
	return l.store.CompareAndDelete(ctx, l.key, l.token)
}

func randomToken() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}
