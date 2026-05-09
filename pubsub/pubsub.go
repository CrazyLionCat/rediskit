package pubsub

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"

	commonredis "github.com/CrazyLionCat/rediskit"
)

var ErrNilTarget = errors.New("redis pubsub target is nil")

type Message = commonredis.Message
type Subscription = commonredis.Subscription

type Manager struct {
	store commonredis.Store
}

func New(store commonredis.Store) *Manager {
	return &Manager{store: store}
}

func Channel(name string) string {
	return strings.Trim(strings.TrimSpace(name), ":")
}

func (m *Manager) Publish(ctx context.Context, channel string, payload string) error {
	if err := m.validateStore(); err != nil {
		return err
	}
	channel = Channel(channel)
	if channel == "" {
		return nil
	}
	return m.store.Publish(ctx, channel, payload)
}

func (m *Manager) PublishJSON(ctx context.Context, channel string, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return m.Publish(ctx, channel, string(data))
}

func (m *Manager) Subscribe(ctx context.Context, channels ...string) (Subscription, error) {
	if err := m.validateStore(); err != nil {
		return nil, err
	}
	normalized := make([]string, 0, len(channels))
	for _, channel := range channels {
		channel = Channel(channel)
		if channel != "" {
			normalized = append(normalized, channel)
		}
	}
	return m.store.Subscribe(ctx, normalized...)
}

func Receive(ctx context.Context, subscription Subscription) (Message, error) {
	if subscription == nil {
		return Message{}, commonredis.ErrSubscriptionClosed
	}
	return subscription.Receive(ctx)
}

func ReceiveJSON(ctx context.Context, subscription Subscription, target any) (Message, error) {
	if err := validateTarget(target); err != nil {
		return Message{}, err
	}
	message, err := Receive(ctx, subscription)
	if err != nil {
		return Message{}, err
	}
	if err := json.Unmarshal([]byte(message.Payload), target); err != nil {
		return Message{}, err
	}
	return message, nil
}

func (m *Manager) validateStore() error {
	if m == nil || m.store == nil {
		return commonredis.ErrNilStore
	}
	return nil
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
