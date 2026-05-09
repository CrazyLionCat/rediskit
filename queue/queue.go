package queue

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"time"

	commonredis "github.com/CrazyLionCat/rediskit"
)

const (
	defaultQueueName = "default"
	queueKeyPrefix   = "queue"
	zsetKeyPrefix    = "priority_queue"
	subscribeTimeout = time.Second
)

var ErrNilTarget = errors.New("redis queue target is nil")

type Manager struct {
	store commonredis.Store
}

func New(store commonredis.Store) *Manager {
	return &Manager{store: store}
}

func (m *Manager) Add(ctx context.Context, queueName string, value any) error {
	if err := m.validateStore(); err != nil {
		return err
	}
	payload, err := encode(value)
	if err != nil {
		return err
	}
	return m.store.RPush(ctx, queueKey(queueName), payload)
}

func (m *Manager) Poll(ctx context.Context, queueName string, target any) (bool, error) {
	if err := m.validateStore(); err != nil {
		return false, err
	}
	if err := validateTarget(target); err != nil {
		return false, err
	}
	payload, err := m.store.LPop(ctx, queueKey(queueName))
	if errors.Is(err, commonredis.ErrNil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, decode(payload, target)
}

func (m *Manager) BlockingPoll(ctx context.Context, queueName string, timeout time.Duration, target any) (bool, error) {
	if err := m.validateStore(); err != nil {
		return false, err
	}
	if err := validateTarget(target); err != nil {
		return false, err
	}
	payload, ok, err := m.store.BLPop(ctx, timeout, queueKey(queueName))
	if err != nil || !ok {
		return ok, err
	}
	return true, decode(payload, target)
}

func (m *Manager) Remove(ctx context.Context, queueName string, value any) (int64, error) {
	if err := m.validateStore(); err != nil {
		return 0, err
	}
	payload, err := encode(value)
	if err != nil {
		return 0, err
	}
	return m.store.LRem(ctx, queueKey(queueName), payload)
}

func (m *Manager) Destroy(ctx context.Context, queueName string) error {
	if err := m.validateStore(); err != nil {
		return err
	}
	return m.store.Delete(ctx, queueKey(queueName))
}

func (m *Manager) AddPriority(ctx context.Context, queueName string, score float64, value any) error {
	if err := m.validateStore(); err != nil {
		return err
	}
	payload, err := encode(value)
	if err != nil {
		return err
	}
	return m.store.ZAdd(ctx, priorityQueueKey(queueName), score, payload)
}

func (m *Manager) PollPriority(ctx context.Context, queueName string, target any) (bool, error) {
	if err := m.validateStore(); err != nil {
		return false, err
	}
	if err := validateTarget(target); err != nil {
		return false, err
	}
	item, ok, err := m.store.ZPopMin(ctx, priorityQueueKey(queueName))
	if err != nil || !ok {
		return ok, err
	}
	return true, decode(item.Member, target)
}

func (m *Manager) BlockingPollPriority(ctx context.Context, queueName string, timeout time.Duration, target any) (bool, error) {
	if err := m.validateStore(); err != nil {
		return false, err
	}
	if err := validateTarget(target); err != nil {
		return false, err
	}
	item, ok, err := m.store.BZPopMin(ctx, timeout, priorityQueueKey(queueName))
	if err != nil || !ok {
		return ok, err
	}
	return true, decode(item.Member, target)
}

func (m *Manager) RemovePriority(ctx context.Context, queueName string, value any) (int64, error) {
	if err := m.validateStore(); err != nil {
		return 0, err
	}
	payload, err := encode(value)
	if err != nil {
		return 0, err
	}
	return m.store.ZRem(ctx, priorityQueueKey(queueName), payload)
}

func (m *Manager) DestroyPriority(ctx context.Context, queueName string) error {
	if err := m.validateStore(); err != nil {
		return err
	}
	return m.store.Delete(ctx, priorityQueueKey(queueName))
}

func Poll[T any](ctx context.Context, manager *Manager, queueName string) (T, bool, error) {
	var target T
	if manager == nil {
		return target, false, commonredis.ErrNilStore
	}
	ok, err := manager.Poll(ctx, queueName, &target)
	return target, ok, err
}

func BlockingPoll[T any](ctx context.Context, manager *Manager, queueName string, timeout time.Duration) (T, bool, error) {
	var target T
	if manager == nil {
		return target, false, commonredis.ErrNilStore
	}
	ok, err := manager.BlockingPoll(ctx, queueName, timeout, &target)
	return target, ok, err
}

func PollPriority[T any](ctx context.Context, manager *Manager, queueName string) (T, bool, error) {
	var target T
	if manager == nil {
		return target, false, commonredis.ErrNilStore
	}
	ok, err := manager.PollPriority(ctx, queueName, &target)
	return target, ok, err
}

func BlockingPollPriority[T any](ctx context.Context, manager *Manager, queueName string, timeout time.Duration) (T, bool, error) {
	var target T
	if manager == nil {
		return target, false, commonredis.ErrNilStore
	}
	ok, err := manager.BlockingPollPriority(ctx, queueName, timeout, &target)
	return target, ok, err
}

func SubscribeBlockingQueue[T any](ctx context.Context, manager *Manager, queueName string, consumer func(context.Context, T) error) (func(), error) {
	if manager == nil || manager.store == nil {
		return nil, commonredis.ErrNilStore
	}
	if consumer == nil {
		return nil, errors.New("redis queue consumer is nil")
	}
	subCtx, cancel := context.WithCancel(ctx)
	go func() {
		defer cancel()
		for {
			item, ok, err := BlockingPoll[T](subCtx, manager, queueName, subscribeTimeout)
			if err != nil {
				return
			}
			if !ok {
				select {
				case <-subCtx.Done():
					return
				default:
				}
				continue
			}
			if err := consumer(subCtx, item); err != nil {
				return
			}
		}
	}()
	return cancel, nil
}

func (m *Manager) validateStore() error {
	if m == nil || m.store == nil {
		return commonredis.ErrNilStore
	}
	return nil
}

func queueKey(queueName string) string {
	return commonredis.PrefixKey(queueKeyPrefix, normalizeQueueName(queueName))
}

func priorityQueueKey(queueName string) string {
	return commonredis.PrefixKey(zsetKeyPrefix, normalizeQueueName(queueName))
}

func normalizeQueueName(queueName string) string {
	name := strings.Trim(strings.TrimSpace(queueName), ":")
	if name == "" {
		return defaultQueueName
	}
	return name
}

func encode(value any) (string, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	return string(payload), nil
}

func decode(payload string, target any) error {
	return json.Unmarshal([]byte(payload), target)
}

func validateTarget(target any) error {
	if target == nil {
		return ErrNilTarget
	}
	value := reflect.ValueOf(target)
	if value.Kind() != reflect.Ptr || value.IsNil() {
		return ErrNilTarget
	}
	return nil
}
