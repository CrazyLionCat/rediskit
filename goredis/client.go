package goredis

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	rediskit "github.com/CrazyLionCat/rediskit"
	redis "github.com/redis/go-redis/v9"
)

type Config struct {
	Addr         string
	Username     string
	Password     string
	DB           int
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	KeyPrefix    string
}

type Client struct {
	raw       *redis.Client
	keyPrefix string
}

type Subscription struct {
	raw       *redis.PubSub
	keyPrefix string
}

func NewClient(cfg Config) *Client {
	if cfg.Addr == "" {
		cfg.Addr = "127.0.0.1:6379"
	}
	return &Client{
		raw: redis.NewClient(&redis.Options{
			Addr:         cfg.Addr,
			Username:     cfg.Username,
			Password:     cfg.Password,
			DB:           cfg.DB,
			DialTimeout:  cfg.DialTimeout,
			ReadTimeout:  cfg.ReadTimeout,
			WriteTimeout: cfg.WriteTimeout,
		}),
		keyPrefix: cfg.KeyPrefix,
	}
}

func Wrap(client *redis.Client, keyPrefix string) *Client {
	return &Client{raw: client, keyPrefix: keyPrefix}
}

func (c *Client) Raw() *redis.Client {
	if c == nil {
		return nil
	}
	return c.raw
}

func (c *Client) KeyPrefix() string {
	if c == nil {
		return ""
	}
	return c.keyPrefix
}

func (c *Client) PrefixKey(key string) string {
	if c == nil {
		return rediskit.PrefixKey("", key)
	}
	return rediskit.PrefixKey(c.keyPrefix, key)
}

func (c *Client) SetString(ctx context.Context, key string, value string, ttl time.Duration) error {
	return c.raw.Set(ctx, c.PrefixKey(key), value, ttl).Err()
}

func (c *Client) GetString(ctx context.Context, key string) (string, error) {
	value, err := c.raw.Get(ctx, c.PrefixKey(key)).Result()
	if errors.Is(err, redis.Nil) {
		return "", rediskit.ErrNil
	}
	return value, err
}

func (c *Client) MSetString(ctx context.Context, values map[string]string, ttl time.Duration) error {
	if len(values) == 0 {
		return nil
	}
	pipe := c.raw.Pipeline()
	for key, value := range values {
		pipe.Set(ctx, c.PrefixKey(key), value, ttl)
	}
	_, err := pipe.Exec(ctx)
	return err
}

func (c *Client) MGetString(ctx context.Context, keys ...string) (map[string]string, error) {
	if len(keys) == 0 {
		return map[string]string{}, nil
	}
	prefixed := make([]string, 0, len(keys))
	originalByPrefixed := make(map[string]string, len(keys))
	for _, key := range keys {
		prefixedKey := c.PrefixKey(key)
		prefixed = append(prefixed, prefixedKey)
		originalByPrefixed[prefixedKey] = key
	}
	values, err := c.raw.MGet(ctx, prefixed...).Result()
	if err != nil {
		return nil, err
	}
	result := make(map[string]string, len(values))
	for index, value := range values {
		if value == nil {
			continue
		}
		text, ok := value.(string)
		if !ok {
			continue
		}
		result[originalByPrefixed[prefixed[index]]] = text
	}
	return result, nil
}

func (c *Client) Exists(ctx context.Context, key string) (bool, error) {
	count, err := c.raw.Exists(ctx, c.PrefixKey(key)).Result()
	return count > 0, err
}

func (c *Client) Delete(ctx context.Context, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	prefixed := make([]string, 0, len(keys))
	for _, key := range keys {
		prefixed = append(prefixed, c.PrefixKey(key))
	}
	return c.raw.Del(ctx, prefixed...).Err()
}

func (c *Client) DeleteByPrefix(ctx context.Context, prefix string) (int64, error) {
	match := c.PrefixKey(prefix) + "*"
	var cursor uint64
	var deleted int64
	for {
		keys, nextCursor, err := c.raw.Scan(ctx, cursor, match, 100).Result()
		if err != nil {
			return deleted, err
		}
		if len(keys) > 0 {
			count, err := c.raw.Del(ctx, keys...).Result()
			if err != nil {
				return deleted, err
			}
			deleted += count
		}
		cursor = nextCursor
		if cursor == 0 {
			return deleted, nil
		}
	}
}

func (c *Client) CompareAndDelete(ctx context.Context, key string, value string) (bool, error) {
	const script = `if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("del", KEYS[1]) else return 0 end`
	deleted, err := c.raw.Eval(ctx, script, []string{c.PrefixKey(key)}, value).Int()
	if err != nil {
		return false, err
	}
	return deleted > 0, nil
}

func (c *Client) SetNX(ctx context.Context, key string, value string, ttl time.Duration) (bool, error) {
	return c.raw.SetNX(ctx, c.PrefixKey(key), value, ttl).Result()
}

func (c *Client) Incr(ctx context.Context, key string) (int64, error) {
	return c.raw.Incr(ctx, c.PrefixKey(key)).Result()
}

func (c *Client) Expire(ctx context.Context, key string, ttl time.Duration) error {
	return c.raw.Expire(ctx, c.PrefixKey(key), ttl).Err()
}

func (c *Client) SAdd(ctx context.Context, key string, members ...string) error {
	if len(members) == 0 {
		return nil
	}
	return c.raw.SAdd(ctx, c.PrefixKey(key), stringArgs(members)...).Err()
}

func (c *Client) SMembers(ctx context.Context, key string) ([]string, error) {
	return c.raw.SMembers(ctx, c.PrefixKey(key)).Result()
}

func (c *Client) SRem(ctx context.Context, key string, members ...string) error {
	if len(members) == 0 {
		return nil
	}
	return c.raw.SRem(ctx, c.PrefixKey(key), stringArgs(members)...).Err()
}

func (c *Client) RPush(ctx context.Context, key string, values ...string) error {
	if len(values) == 0 {
		return nil
	}
	return c.raw.RPush(ctx, c.PrefixKey(key), stringArgs(values)...).Err()
}

func (c *Client) LPop(ctx context.Context, key string) (string, error) {
	value, err := c.raw.LPop(ctx, c.PrefixKey(key)).Result()
	if errors.Is(err, redis.Nil) {
		return "", rediskit.ErrNil
	}
	return value, err
}

func (c *Client) BLPop(ctx context.Context, timeout time.Duration, key string) (string, bool, error) {
	values, err := c.raw.BLPop(ctx, timeout, c.PrefixKey(key)).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if len(values) < 2 {
		return "", false, nil
	}
	return values[1], true, nil
}

func (c *Client) LRem(ctx context.Context, key string, value string) (int64, error) {
	return c.raw.LRem(ctx, c.PrefixKey(key), 0, value).Result()
}

func (c *Client) ZAdd(ctx context.Context, key string, score float64, member string) error {
	return c.raw.ZAdd(ctx, c.PrefixKey(key), redis.Z{
		Score:  score,
		Member: member,
	}).Err()
}

func (c *Client) ZPopMin(ctx context.Context, key string) (rediskit.SortedItem, bool, error) {
	values, err := c.raw.ZPopMin(ctx, c.PrefixKey(key), 1).Result()
	if err != nil {
		return rediskit.SortedItem{}, false, err
	}
	if len(values) == 0 {
		return rediskit.SortedItem{}, false, nil
	}
	return rediskit.SortedItem{Score: values[0].Score, Member: fmt.Sprint(values[0].Member)}, true, nil
}

func (c *Client) BZPopMin(ctx context.Context, timeout time.Duration, key string) (rediskit.SortedItem, bool, error) {
	value, err := c.raw.BZPopMin(ctx, timeout, c.PrefixKey(key)).Result()
	if errors.Is(err, redis.Nil) {
		return rediskit.SortedItem{}, false, nil
	}
	if err != nil {
		return rediskit.SortedItem{}, false, err
	}
	if value == nil {
		return rediskit.SortedItem{}, false, nil
	}
	return rediskit.SortedItem{Score: value.Score, Member: fmt.Sprint(value.Member)}, true, nil
}

func (c *Client) ZRem(ctx context.Context, key string, member string) (int64, error) {
	return c.raw.ZRem(ctx, c.PrefixKey(key), member).Result()
}

func (c *Client) Publish(ctx context.Context, channel string, payload string) error {
	return c.raw.Publish(ctx, c.PrefixKey(channel), payload).Err()
}

func (c *Client) Subscribe(ctx context.Context, channels ...string) (rediskit.Subscription, error) {
	prefixed := make([]string, 0, len(channels))
	for _, channel := range channels {
		channel = strings.Trim(strings.TrimSpace(channel), ":")
		if channel == "" {
			continue
		}
		prefixed = append(prefixed, c.PrefixKey(channel))
	}
	return &Subscription{raw: c.raw.Subscribe(ctx, prefixed...), keyPrefix: c.keyPrefix}, nil
}

func (c *Client) Ping(ctx context.Context) error {
	return c.raw.Ping(ctx).Err()
}

func (c *Client) Close() error {
	if c == nil || c.raw == nil {
		return nil
	}
	return c.raw.Close()
}

func (s *Subscription) Receive(ctx context.Context) (rediskit.Message, error) {
	message, err := s.raw.ReceiveMessage(ctx)
	if err != nil {
		return rediskit.Message{}, err
	}
	return rediskit.Message{
		Channel: trimPrefix(s.keyPrefix, message.Channel),
		Payload: message.Payload,
	}, nil
}

func (s *Subscription) Close() error {
	if s == nil || s.raw == nil {
		return nil
	}
	return s.raw.Close()
}

func stringArgs(values []string) []any {
	args := make([]any, 0, len(values))
	for _, value := range values {
		args = append(args, value)
	}
	return args
}

func trimPrefix(prefix string, value string) string {
	prefix = strings.Trim(strings.TrimSpace(prefix), ":")
	if prefix == "" {
		return value
	}
	return strings.TrimPrefix(value, prefix+":")
}
