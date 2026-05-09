package rediskit

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

var (
	ErrNil                = errors.New("redis: nil")
	ErrNilStore           = errors.New("redis store is nil")
	ErrSubscriptionClosed = errors.New("redis subscription is closed")
)

type Store interface {
	SetString(ctx context.Context, key string, value string, ttl time.Duration) error
	GetString(ctx context.Context, key string) (string, error)
	MSetString(ctx context.Context, values map[string]string, ttl time.Duration) error
	MGetString(ctx context.Context, keys ...string) (map[string]string, error)
	Exists(ctx context.Context, key string) (bool, error)
	Delete(ctx context.Context, keys ...string) error
	DeleteByPrefix(ctx context.Context, prefix string) (int64, error)
	CompareAndDelete(ctx context.Context, key string, value string) (bool, error)
	SetNX(ctx context.Context, key string, value string, ttl time.Duration) (bool, error)
	Incr(ctx context.Context, key string) (int64, error)
	Expire(ctx context.Context, key string, ttl time.Duration) error
	SAdd(ctx context.Context, key string, members ...string) error
	SMembers(ctx context.Context, key string) ([]string, error)
	SRem(ctx context.Context, key string, members ...string) error
	RPush(ctx context.Context, key string, values ...string) error
	LPop(ctx context.Context, key string) (string, error)
	BLPop(ctx context.Context, timeout time.Duration, key string) (string, bool, error)
	LRem(ctx context.Context, key string, value string) (int64, error)
	ZAdd(ctx context.Context, key string, score float64, member string) error
	ZPopMin(ctx context.Context, key string) (SortedItem, bool, error)
	BZPopMin(ctx context.Context, timeout time.Duration, key string) (SortedItem, bool, error)
	ZRem(ctx context.Context, key string, member string) (int64, error)
	Publish(ctx context.Context, channel string, payload string) error
	Subscribe(ctx context.Context, channels ...string) (Subscription, error)
}

type SortedItem struct {
	Score  float64
	Member string
}

type Message struct {
	Channel string
	Payload string
}

type Subscription interface {
	Receive(ctx context.Context) (Message, error)
	Close() error
}

func PrefixKey(prefix string, key string) string {
	prefix = strings.Trim(strings.TrimSpace(prefix), ":")
	key = strings.TrimSpace(key)
	if prefix == "" || key == "" {
		return key
	}
	return prefix + ":" + key
}

func SetJSON(ctx context.Context, store Store, key string, value any, ttl time.Duration) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return store.SetString(ctx, key, string(payload), ttl)
}

func GetJSON(ctx context.Context, store Store, key string, target any) (bool, error) {
	text, err := store.GetString(ctx, key)
	if err != nil {
		if errors.Is(err, ErrNil) {
			return false, nil
		}
		return false, err
	}
	if err := json.Unmarshal([]byte(text), target); err != nil {
		return false, err
	}
	return true, nil
}

type JSONItem struct {
	Key   string
	Value any
}

func MSetJSON(ctx context.Context, store Store, items []JSONItem, ttl time.Duration) error {
	if store == nil {
		return ErrNilStore
	}
	values := make(map[string]string, len(items))
	for _, item := range items {
		if strings.TrimSpace(item.Key) == "" {
			continue
		}
		payload, err := json.Marshal(item.Value)
		if err != nil {
			return err
		}
		values[item.Key] = string(payload)
	}
	return store.MSetString(ctx, values, ttl)
}

func MGetJSON[T any](ctx context.Context, store Store, keys ...string) (map[string]T, error) {
	if store == nil {
		return nil, ErrNilStore
	}
	values, err := store.MGetString(ctx, keys...)
	if err != nil {
		return nil, err
	}
	result := make(map[string]T, len(values))
	for key, text := range values {
		var item T
		if err := json.Unmarshal([]byte(text), &item); err != nil {
			return nil, err
		}
		result[key] = item
	}
	return result, nil
}
