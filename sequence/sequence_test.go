package sequence

import (
	"errors"
	"testing"
	"time"

	commonredis "github.com/CrazyLionCat/rediskit"
)

func TestNextIDUsesInitAndStep(t *testing.T) {
	gen := New(commonredis.NewMemoryStore())
	first, err := gen.NextID(t.Context(), "test:id", Options{
		Expire:    time.Minute,
		InitValue: 100,
		StepValue: 5,
	})
	if err != nil {
		t.Fatalf("first id: %v", err)
	}
	second, err := gen.NextID(t.Context(), "test:id", Options{
		Expire:    time.Minute,
		InitValue: 100,
		StepValue: 5,
	})
	if err != nil {
		t.Fatalf("second id: %v", err)
	}
	if first != 100 || second != 105 {
		t.Fatalf("unexpected ids: %d %d", first, second)
	}
}

func TestNextIDExpires(t *testing.T) {
	now := time.Date(2026, 5, 8, 10, 0, 0, 0, time.UTC)
	store := commonredis.NewMemoryStore()
	store.SetNow(func() time.Time { return now })
	gen := New(store)
	if id, err := gen.NextID(t.Context(), "daily", Options{Expire: time.Second}); err != nil || id != 1 {
		t.Fatalf("first id: %d %v", id, err)
	}
	now = now.Add(time.Second)
	if id, err := gen.NextID(t.Context(), "daily", Options{Expire: time.Second}); err != nil || id != 1 {
		t.Fatalf("expired id should reset: %d %v", id, err)
	}
}

func TestPaddedNextString(t *testing.T) {
	gen := New(commonredis.NewMemoryStore())
	got, err := gen.PaddedNextString(t.Context(), "order", 4, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got != "0001" {
		t.Fatalf("unexpected padded id: %s", got)
	}
}

func TestDateIDWithPadding(t *testing.T) {
	gen := New(commonredis.NewMemoryStore())
	got, err := gen.DateID(t.Context(), PatternOptions{
		Prefix:     "ORD",
		WithPrefix: true,
		MinWidth:   4,
		Time:       time.Date(2026, 4, 30, 10, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got != "ORD202604300001" {
		t.Fatalf("unexpected date id: %s", got)
	}
}

func TestDateTimeIDWithoutBusinessPrefix(t *testing.T) {
	gen := New(commonredis.NewMemoryStore())
	got, err := gen.DateTimeID(t.Context(), PatternOptions{
		Prefix:     "MSG",
		WithPrefix: false,
		MinWidth:   2,
		Time:       time.Date(2026, 4, 30, 10, 11, 12, 0, time.UTC),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got != "2026043010111201" {
		t.Fatalf("unexpected datetime id: %s", got)
	}
}

func TestSequenceValidation(t *testing.T) {
	if _, err := New(nil).NextID(t.Context(), "k", Options{}); !errors.Is(err, commonredis.ErrNilStore) {
		t.Fatalf("expected nil store error, got %v", err)
	}
	if _, err := New(commonredis.NewMemoryStore()).NextID(t.Context(), " :", Options{}); err == nil {
		t.Fatal("expected empty key error")
	}
	if got := LeftPadZero("123", 2); got != "123" {
		t.Fatalf("unexpected pad: %s", got)
	}
}
