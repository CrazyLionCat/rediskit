package rediskit

import (
	"context"
	"errors"
	"strings"
	"time"
)

var ErrInvalidRateLimit = errors.New("rate limit and window must be greater than zero")

type FixedWindowLimiter struct {
	store  Store
	prefix string
}

type RateResult struct {
	Allowed   bool
	Count     int64
	Limit     int64
	Remaining int64
}

func NewFixedWindowLimiter(store Store, prefix string) *FixedWindowLimiter {
	return &FixedWindowLimiter{
		store:  store,
		prefix: strings.Trim(strings.TrimSpace(prefix), ":"),
	}
}

func (l *FixedWindowLimiter) Allow(ctx context.Context, key string, limit int64, window time.Duration) (RateResult, error) {
	if l == nil || l.store == nil {
		return RateResult{}, ErrNilStore
	}
	if limit <= 0 || window <= 0 {
		return RateResult{}, ErrInvalidRateLimit
	}
	count, err := l.store.Incr(ctx, PrefixKey(l.prefix, key))
	if err != nil {
		return RateResult{}, err
	}
	if count == 1 {
		if err := l.store.Expire(ctx, PrefixKey(l.prefix, key), window); err != nil {
			return RateResult{}, err
		}
	}
	remaining := limit - count
	if remaining < 0 {
		remaining = 0
	}
	return RateResult{
		Allowed:   count <= limit,
		Count:     count,
		Limit:     limit,
		Remaining: remaining,
	}, nil
}
