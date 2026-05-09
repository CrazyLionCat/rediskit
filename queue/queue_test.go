package queue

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

func TestQueuePollFIFO(t *testing.T) {
	manager := New(commonredis.NewMemoryStore())

	if err := manager.Add(t.Context(), "jobs", testPayload{ID: 1, Name: "first"}); err != nil {
		t.Fatalf("add first: %v", err)
	}
	if err := manager.Add(t.Context(), "jobs", testPayload{ID: 2, Name: "second"}); err != nil {
		t.Fatalf("add second: %v", err)
	}

	got, ok, err := Poll[testPayload](t.Context(), manager, "jobs")
	if err != nil || !ok || got.ID != 1 || got.Name != "first" {
		t.Fatalf("unexpected first poll: %#v %v %v", got, ok, err)
	}
	got, ok, err = Poll[testPayload](t.Context(), manager, "jobs")
	if err != nil || !ok || got.ID != 2 || got.Name != "second" {
		t.Fatalf("unexpected second poll: %#v %v %v", got, ok, err)
	}
	_, ok, err = Poll[testPayload](t.Context(), manager, "jobs")
	if err != nil || ok {
		t.Fatalf("expected empty queue: %v %v", ok, err)
	}
}

func TestQueueRemoveAndDestroy(t *testing.T) {
	manager := New(commonredis.NewMemoryStore())
	first := testPayload{ID: 1, Name: "first"}
	second := testPayload{ID: 2, Name: "second"}
	_ = manager.Add(t.Context(), "jobs", first)
	_ = manager.Add(t.Context(), "jobs", second)
	_ = manager.Add(t.Context(), "jobs", second)

	removed, err := manager.Remove(t.Context(), "jobs", second)
	if err != nil || removed != 2 {
		t.Fatalf("unexpected removed count: %d %v", removed, err)
	}
	got, ok, err := Poll[testPayload](t.Context(), manager, "jobs")
	if err != nil || !ok || got.ID != first.ID {
		t.Fatalf("unexpected remaining item: %#v %v %v", got, ok, err)
	}
	if err := manager.Destroy(t.Context(), "jobs"); err != nil {
		t.Fatalf("destroy: %v", err)
	}
	_, ok, err = Poll[testPayload](t.Context(), manager, "jobs")
	if err != nil || ok {
		t.Fatalf("expected destroyed queue to be empty: %v %v", ok, err)
	}
}

func TestQueueBlockingPoll(t *testing.T) {
	manager := New(commonredis.NewMemoryStore())

	_, ok, err := BlockingPoll[testPayload](t.Context(), manager, "jobs", 20*time.Millisecond)
	if err != nil || ok {
		t.Fatalf("expected timeout: %v %v", ok, err)
	}

	go func() {
		time.Sleep(20 * time.Millisecond)
		_ = manager.Add(t.Context(), "jobs", testPayload{ID: 9, Name: "async"})
	}()

	got, ok, err := BlockingPoll[testPayload](t.Context(), manager, "jobs", time.Second)
	if err != nil || !ok || got.ID != 9 {
		t.Fatalf("unexpected blocking item: %#v %v %v", got, ok, err)
	}
}

func TestSubscribeBlockingQueue(t *testing.T) {
	manager := New(commonredis.NewMemoryStore())
	received := make(chan testPayload, 1)

	cancel, err := SubscribeBlockingQueue[testPayload](t.Context(), manager, "jobs", func(_ context.Context, item testPayload) error {
		received <- item
		return nil
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer cancel()

	if err := manager.Add(t.Context(), "jobs", testPayload{ID: 3, Name: "sub"}); err != nil {
		t.Fatalf("add: %v", err)
	}

	select {
	case got := <-received:
		if got.ID != 3 || got.Name != "sub" {
			t.Fatalf("unexpected received item: %#v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for subscription item")
	}
	cancel()
}

func TestPriorityQueuePollsLowestScore(t *testing.T) {
	manager := New(commonredis.NewMemoryStore())
	_ = manager.AddPriority(t.Context(), "jobs", 20, testPayload{ID: 2, Name: "later"})
	_ = manager.AddPriority(t.Context(), "jobs", 10, testPayload{ID: 1, Name: "first"})

	got, ok, err := PollPriority[testPayload](t.Context(), manager, "jobs")
	if err != nil || !ok || got.ID != 1 {
		t.Fatalf("unexpected priority item: %#v %v %v", got, ok, err)
	}
	got, ok, err = PollPriority[testPayload](t.Context(), manager, "jobs")
	if err != nil || !ok || got.ID != 2 {
		t.Fatalf("unexpected priority item: %#v %v %v", got, ok, err)
	}
}

func TestPriorityQueueRemoveAndBlockingPoll(t *testing.T) {
	manager := New(commonredis.NewMemoryStore())
	first := testPayload{ID: 1, Name: "first"}
	second := testPayload{ID: 2, Name: "second"}
	_ = manager.AddPriority(t.Context(), "jobs", 10, first)
	_ = manager.AddPriority(t.Context(), "jobs", 20, second)

	removed, err := manager.RemovePriority(t.Context(), "jobs", first)
	if err != nil || removed != 1 {
		t.Fatalf("unexpected removed count: %d %v", removed, err)
	}
	got, ok, err := BlockingPollPriority[testPayload](t.Context(), manager, "jobs", 20*time.Millisecond)
	if err != nil || !ok || got.ID != second.ID {
		t.Fatalf("unexpected priority item: %#v %v %v", got, ok, err)
	}
	_, ok, err = BlockingPollPriority[testPayload](t.Context(), manager, "jobs", 20*time.Millisecond)
	if err != nil || ok {
		t.Fatalf("expected priority timeout: %v %v", ok, err)
	}
}

func TestQueueValidation(t *testing.T) {
	var nilManager *Manager
	if _, _, err := Poll[testPayload](t.Context(), nilManager, "jobs"); !errors.Is(err, commonredis.ErrNilStore) {
		t.Fatalf("expected nil store error, got %v", err)
	}

	manager := New(commonredis.NewMemoryStore())
	if ok, err := manager.Poll(t.Context(), "jobs", nil); ok || !errors.Is(err, ErrNilTarget) {
		t.Fatalf("expected nil target error: %v %v", ok, err)
	}
	var target testPayload
	if ok, err := manager.Poll(t.Context(), "jobs", target); ok || !errors.Is(err, ErrNilTarget) {
		t.Fatalf("expected non-pointer target error: %v %v", ok, err)
	}
}
