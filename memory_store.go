package rediskit

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"
)

type MemoryStore struct {
	mu      sync.Mutex
	items   map[string]memoryItem
	sets    map[string]memorySet
	lists   map[string][]string
	zsets   map[string]map[string]float64
	pubsubs map[string]map[*memorySubscription]struct{}
	now     func() time.Time
}

type memoryItem struct {
	value     string
	expiresAt time.Time
}

type memorySet struct {
	members   map[string]struct{}
	expiresAt time.Time
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		items:   make(map[string]memoryItem),
		sets:    make(map[string]memorySet),
		lists:   make(map[string][]string),
		zsets:   make(map[string]map[string]float64),
		pubsubs: make(map[string]map[*memorySubscription]struct{}),
		now:     time.Now,
	}
}

type memorySubscription struct {
	store    *MemoryStore
	channels []string
	messages chan Message
	done     chan struct{}
	once     sync.Once
}

func (s *MemoryStore) SetNow(now func() time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if now == nil {
		now = time.Now
	}
	s.now = now
}

func (s *MemoryStore) SetString(ctx context.Context, key string, value string, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items[key] = memoryItem{value: value, expiresAt: s.expiresAt(ttl)}
	return nil
}

func (s *MemoryStore) GetString(ctx context.Context, key string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.items[key]
	if !ok || s.expired(item) {
		delete(s.items, key)
		return "", ErrNil
	}
	return item.value, nil
}

func (s *MemoryStore) MSetString(ctx context.Context, values map[string]string, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	expiresAt := s.expiresAt(ttl)
	for key, value := range values {
		s.items[key] = memoryItem{value: value, expiresAt: expiresAt}
	}
	return nil
}

func (s *MemoryStore) MGetString(ctx context.Context, keys ...string) (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make(map[string]string, len(keys))
	for _, key := range keys {
		item, ok := s.items[key]
		if !ok || s.expired(item) {
			delete(s.items, key)
			continue
		}
		result[key] = item.value
	}
	return result, nil
}

func (s *MemoryStore) Exists(ctx context.Context, key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if item, ok := s.items[key]; ok {
		if s.expired(item) {
			delete(s.items, key)
		} else {
			return true, nil
		}
	}
	if set, ok := s.sets[key]; ok {
		if s.expiredSet(set) {
			delete(s.sets, key)
		} else {
			return true, nil
		}
	}
	if _, ok := s.lists[key]; ok {
		return true, nil
	}
	if _, ok := s.zsets[key]; ok {
		return true, nil
	}
	return false, nil
}

func (s *MemoryStore) Delete(ctx context.Context, keys ...string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range keys {
		delete(s.items, key)
		delete(s.sets, key)
		delete(s.lists, key)
		delete(s.zsets, key)
	}
	return nil
}

func (s *MemoryStore) DeleteByPrefix(ctx context.Context, prefix string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var deleted int64
	deleted += deleteMapByPrefix(s.items, prefix)
	deleted += deleteMapByPrefix(s.sets, prefix)
	deleted += deleteMapByPrefix(s.lists, prefix)
	deleted += deleteMapByPrefix(s.zsets, prefix)
	return deleted, nil
}

func (s *MemoryStore) CompareAndDelete(ctx context.Context, key string, value string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.items[key]
	if !ok || s.expired(item) {
		delete(s.items, key)
		return false, nil
	}
	if item.value != value {
		return false, nil
	}
	delete(s.items, key)
	return true, nil
}

func (s *MemoryStore) SetNX(ctx context.Context, key string, value string, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if item, ok := s.items[key]; ok && !s.expired(item) {
		return false, nil
	}
	s.items[key] = memoryItem{value: value, expiresAt: s.expiresAt(ttl)}
	return true, nil
}

func (s *MemoryStore) Incr(ctx context.Context, key string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.items[key]
	if !ok || s.expired(item) {
		s.items[key] = memoryItem{value: "1"}
		return 1, nil
	}
	value, err := strconv.ParseInt(item.value, 10, 64)
	if err != nil {
		value = 0
	}
	value++
	item.value = strconv.FormatInt(value, 10)
	s.items[key] = item
	return value, nil
}

func (s *MemoryStore) Expire(ctx context.Context, key string, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.items[key]
	if ok {
		if s.expired(item) {
			delete(s.items, key)
			return nil
		}
		item.expiresAt = s.expiresAt(ttl)
		s.items[key] = item
	}
	set, ok := s.sets[key]
	if ok {
		if s.expiredSet(set) {
			delete(s.sets, key)
			return nil
		}
		set.expiresAt = s.expiresAt(ttl)
		s.sets[key] = set
	}
	return nil
}

func (s *MemoryStore) SAdd(ctx context.Context, key string, members ...string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	set := s.sets[key]
	if set.members == nil || s.expiredSet(set) {
		set = memorySet{members: make(map[string]struct{})}
	}
	for _, member := range members {
		set.members[member] = struct{}{}
	}
	s.sets[key] = set
	return nil
}

func (s *MemoryStore) SMembers(ctx context.Context, key string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	set, ok := s.sets[key]
	if !ok || s.expiredSet(set) {
		delete(s.sets, key)
		return []string{}, nil
	}
	members := make([]string, 0, len(set.members))
	for member := range set.members {
		members = append(members, member)
	}
	return members, nil
}

func (s *MemoryStore) SRem(ctx context.Context, key string, members ...string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	set, ok := s.sets[key]
	if !ok || s.expiredSet(set) {
		delete(s.sets, key)
		return nil
	}
	for _, member := range members {
		delete(set.members, member)
	}
	s.sets[key] = set
	return nil
}

func (s *MemoryStore) RPush(ctx context.Context, key string, values ...string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lists[key] = append(s.lists[key], values...)
	return nil
}

func (s *MemoryStore) LPop(ctx context.Context, key string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lpopLocked(key)
}

func (s *MemoryStore) BLPop(ctx context.Context, timeout time.Duration, key string) (string, bool, error) {
	var deadline time.Time
	if timeout > 0 {
		deadline = s.now().Add(timeout)
	}
	for {
		value, err := s.LPop(ctx, key)
		if err == nil {
			return value, true, nil
		}
		if err != ErrNil {
			return "", false, err
		}
		if !deadline.IsZero() && !s.now().Before(deadline) {
			return "", false, nil
		}
		select {
		case <-ctx.Done():
			return "", false, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (s *MemoryStore) LRem(ctx context.Context, key string, value string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.lists[key]
	if len(list) == 0 {
		return 0, nil
	}
	filtered := list[:0]
	var removed int64
	for _, item := range list {
		if item == value {
			removed++
			continue
		}
		filtered = append(filtered, item)
	}
	s.lists[key] = filtered
	return removed, nil
}

func (s *MemoryStore) ZAdd(ctx context.Context, key string, score float64, member string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.zsets[key] == nil {
		s.zsets[key] = make(map[string]float64)
	}
	s.zsets[key][member] = score
	return nil
}

func (s *MemoryStore) ZPopMin(ctx context.Context, key string) (SortedItem, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.zpopMinLocked(key)
}

func (s *MemoryStore) BZPopMin(ctx context.Context, timeout time.Duration, key string) (SortedItem, bool, error) {
	var deadline time.Time
	if timeout > 0 {
		deadline = s.now().Add(timeout)
	}
	for {
		item, ok, err := s.ZPopMin(ctx, key)
		if err != nil || ok {
			return item, ok, err
		}
		if !deadline.IsZero() && !s.now().Before(deadline) {
			return SortedItem{}, false, nil
		}
		select {
		case <-ctx.Done():
			return SortedItem{}, false, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (s *MemoryStore) ZRem(ctx context.Context, key string, member string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	set := s.zsets[key]
	if set == nil {
		return 0, nil
	}
	if _, ok := set[member]; !ok {
		return 0, nil
	}
	delete(set, member)
	return 1, nil
}

func (s *MemoryStore) Publish(ctx context.Context, channel string, payload string) error {
	s.mu.Lock()
	subscribers := make([]*memorySubscription, 0, len(s.pubsubs[channel]))
	for subscriber := range s.pubsubs[channel] {
		subscribers = append(subscribers, subscriber)
	}
	s.mu.Unlock()

	message := Message{Channel: channel, Payload: payload}
	for _, subscriber := range subscribers {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-subscriber.done:
		case subscriber.messages <- message:
		}
	}
	return nil
}

func (s *MemoryStore) Subscribe(ctx context.Context, channels ...string) (Subscription, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	subscription := &memorySubscription{
		store:    s,
		channels: append([]string{}, channels...),
		messages: make(chan Message, 16),
		done:     make(chan struct{}),
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, channel := range channels {
		if s.pubsubs[channel] == nil {
			s.pubsubs[channel] = make(map[*memorySubscription]struct{})
		}
		s.pubsubs[channel][subscription] = struct{}{}
	}
	return subscription, nil
}

func (s *MemoryStore) unsubscribe(subscription *memorySubscription) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, channel := range subscription.channels {
		subscribers := s.pubsubs[channel]
		delete(subscribers, subscription)
		if len(subscribers) == 0 {
			delete(s.pubsubs, channel)
		}
	}
}

func (s *memorySubscription) Receive(ctx context.Context) (Message, error) {
	select {
	case <-ctx.Done():
		return Message{}, ctx.Err()
	case <-s.done:
		return Message{}, ErrSubscriptionClosed
	case message := <-s.messages:
		return message, nil
	}
}

func (s *memorySubscription) Close() error {
	s.once.Do(func() {
		close(s.done)
		s.store.unsubscribe(s)
	})
	return nil
}

func (s *MemoryStore) lpopLocked(key string) (string, error) {
	list := s.lists[key]
	if len(list) == 0 {
		return "", ErrNil
	}
	value := list[0]
	if len(list) == 1 {
		delete(s.lists, key)
	} else {
		s.lists[key] = append([]string{}, list[1:]...)
	}
	return value, nil
}

func (s *MemoryStore) zpopMinLocked(key string) (SortedItem, bool, error) {
	set := s.zsets[key]
	if len(set) == 0 {
		return SortedItem{}, false, nil
	}
	var result SortedItem
	first := true
	for member, score := range set {
		if first || score < result.Score || (score == result.Score && member < result.Member) {
			result = SortedItem{Score: score, Member: member}
			first = false
		}
	}
	delete(set, result.Member)
	return result, true, nil
}

func (s *MemoryStore) expiresAt(ttl time.Duration) time.Time {
	if ttl <= 0 {
		return time.Time{}
	}
	return s.now().Add(ttl)
}

func (s *MemoryStore) expired(item memoryItem) bool {
	return !item.expiresAt.IsZero() && !s.now().Before(item.expiresAt)
}

func (s *MemoryStore) expiredSet(set memorySet) bool {
	return !set.expiresAt.IsZero() && !s.now().Before(set.expiresAt)
}

func deleteMapByPrefix[T any](items map[string]T, prefix string) int64 {
	var deleted int64
	for key := range items {
		if key == prefix || strings.HasPrefix(key, prefix) {
			delete(items, key)
			deleted++
		}
	}
	return deleted
}
