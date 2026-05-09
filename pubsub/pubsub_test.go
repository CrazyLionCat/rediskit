package pubsub

import (
	"context"
	"errors"
	"testing"
	"time"

	commonredis "github.com/CrazyLionCat/rediskit"
)

type testPayload struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

func TestPublishSubscribe(t *testing.T) {
	manager := New(commonredis.NewMemoryStore())
	subscription, err := manager.Subscribe(t.Context(), " notices ")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer subscription.Close()

	if err := manager.Publish(t.Context(), ":notices:", "hello"); err != nil {
		t.Fatalf("publish: %v", err)
	}
	message, err := Receive(t.Context(), subscription)
	if err != nil {
		t.Fatalf("receive: %v", err)
	}
	if message.Channel != "notices" || message.Payload != "hello" {
		t.Fatalf("unexpected message: %#v", message)
	}
}

func TestPublishJSONAndReceiveJSON(t *testing.T) {
	manager := New(commonredis.NewMemoryStore())
	subscription, err := manager.Subscribe(t.Context(), "events")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer subscription.Close()

	if err := manager.PublishJSON(t.Context(), "events", testPayload{ID: 7, Name: "created"}); err != nil {
		t.Fatalf("publish json: %v", err)
	}
	var got testPayload
	message, err := ReceiveJSON(t.Context(), subscription, &got)
	if err != nil {
		t.Fatalf("receive json: %v", err)
	}
	if message.Channel != "events" || got.ID != 7 || got.Name != "created" {
		t.Fatalf("unexpected json message: %#v %#v", message, got)
	}
}

func TestPublishFanout(t *testing.T) {
	manager := New(commonredis.NewMemoryStore())
	first, _ := manager.Subscribe(t.Context(), "events")
	second, _ := manager.Subscribe(t.Context(), "events")
	defer first.Close()
	defer second.Close()

	if err := manager.Publish(t.Context(), "events", "fanout"); err != nil {
		t.Fatalf("publish: %v", err)
	}
	for _, subscription := range []Subscription{first, second} {
		message, err := Receive(t.Context(), subscription)
		if err != nil || message.Payload != "fanout" {
			t.Fatalf("unexpected fanout message: %#v %v", message, err)
		}
	}
}

func TestSubscriptionClose(t *testing.T) {
	manager := New(commonredis.NewMemoryStore())
	subscription, err := manager.Subscribe(t.Context(), "events")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := subscription.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if _, err := Receive(t.Context(), subscription); !errors.Is(err, commonredis.ErrSubscriptionClosed) {
		t.Fatalf("expected subscription closed error, got %v", err)
	}
}

func TestReceiveHonorsContext(t *testing.T) {
	manager := New(commonredis.NewMemoryStore())
	subscription, err := manager.Subscribe(t.Context(), "events")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer subscription.Close()

	ctx, cancel := contextWithTimeout(t, 20*time.Millisecond)
	defer cancel()
	if _, err := Receive(ctx, subscription); err == nil {
		t.Fatal("expected context timeout")
	}
}

func TestValidation(t *testing.T) {
	var nilManager *Manager
	if err := nilManager.Publish(t.Context(), "events", "payload"); !errors.Is(err, commonredis.ErrNilStore) {
		t.Fatalf("expected nil store error, got %v", err)
	}
	if _, err := nilManager.Subscribe(t.Context(), "events"); !errors.Is(err, commonredis.ErrNilStore) {
		t.Fatalf("expected nil store error, got %v", err)
	}

	manager := New(commonredis.NewMemoryStore())
	subscription, _ := manager.Subscribe(t.Context(), "events")
	defer subscription.Close()
	if _, err := ReceiveJSON(t.Context(), subscription, nil); !errors.Is(err, ErrNilTarget) {
		t.Fatalf("expected nil target error, got %v", err)
	}
	var target testPayload
	if _, err := ReceiveJSON(t.Context(), subscription, target); !errors.Is(err, ErrNilTarget) {
		t.Fatalf("expected non-pointer target error, got %v", err)
	}
}

func contextWithTimeout(t *testing.T, timeout time.Duration) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(t.Context(), timeout)
}
