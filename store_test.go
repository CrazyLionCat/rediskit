package rediskit

import (
	"errors"
	"testing"
	"time"
)

func TestPrefixKey(t *testing.T) {
	if got := PrefixKey("app:", "global:key"); got != "app:global:key" {
		t.Fatalf("unexpected key: %s", got)
	}
}

func TestMemoryStoreStringAndSetNX(t *testing.T) {
	store := NewMemoryStore()
	if ok, err := store.SetNX(t.Context(), "k", "v", time.Minute); err != nil || !ok {
		t.Fatalf("expected first setnx ok: %v %v", ok, err)
	}
	if ok, err := store.SetNX(t.Context(), "k", "v2", time.Minute); err != nil || ok {
		t.Fatalf("expected second setnx false: %v %v", ok, err)
	}
	got, err := store.GetString(t.Context(), "k")
	if err != nil || got != "v" {
		t.Fatalf("unexpected get: %q %v", got, err)
	}
}

func TestMemoryStoreJSON(t *testing.T) {
	store := NewMemoryStore()
	type payload struct {
		Name string `json:"name"`
	}
	if err := SetJSON(t.Context(), store, "json", payload{Name: "admin"}, time.Minute); err != nil {
		t.Fatalf("set json: %v", err)
	}
	var got payload
	ok, err := GetJSON(t.Context(), store, "json", &got)
	if err != nil || !ok || got.Name != "admin" {
		t.Fatalf("unexpected json: %#v %v %v", got, ok, err)
	}
	ok, err = GetJSON(t.Context(), store, "missing", &got)
	if err != nil || ok {
		t.Fatalf("expected missing json: %v %v", ok, err)
	}
	if _, err := store.GetString(t.Context(), "missing"); !errors.Is(err, ErrNil) {
		t.Fatalf("expected ErrNil, got %v", err)
	}
}

func TestMemoryStoreBatchString(t *testing.T) {
	store := NewMemoryStore()
	if err := store.MSetString(t.Context(), map[string]string{
		"k1": "v1",
		"k2": "v2",
	}, time.Minute); err != nil {
		t.Fatalf("mset string: %v", err)
	}

	got, err := store.MGetString(t.Context(), "k1", "missing", "k2")
	if err != nil {
		t.Fatalf("mget string: %v", err)
	}
	if len(got) != 2 || got["k1"] != "v1" || got["k2"] != "v2" {
		t.Fatalf("unexpected batch values: %#v", got)
	}
	if _, ok := got["missing"]; ok {
		t.Fatalf("missing key should not be returned: %#v", got)
	}
}

func TestMemoryStoreBatchJSON(t *testing.T) {
	store := NewMemoryStore()
	type payload struct {
		Name string `json:"name"`
	}
	err := MSetJSON(t.Context(), store, []JSONItem{
		{Key: "u1", Value: payload{Name: "alice"}},
		{Key: "u2", Value: payload{Name: "bob"}},
	}, time.Minute)
	if err != nil {
		t.Fatalf("mset json: %v", err)
	}

	got, err := MGetJSON[payload](t.Context(), store, "u1", "missing", "u2")
	if err != nil {
		t.Fatalf("mget json: %v", err)
	}
	if len(got) != 2 || got["u1"].Name != "alice" || got["u2"].Name != "bob" {
		t.Fatalf("unexpected json values: %#v", got)
	}
}

func TestMemoryStoreSet(t *testing.T) {
	store := NewMemoryStore()
	if err := store.SAdd(t.Context(), "s", "a", "b", "a"); err != nil {
		t.Fatalf("sadd: %v", err)
	}
	members, err := store.SMembers(t.Context(), "s")
	if err != nil {
		t.Fatalf("smembers: %v", err)
	}
	if len(members) != 2 {
		t.Fatalf("unexpected members: %#v", members)
	}
	if err := store.SRem(t.Context(), "s", "a"); err != nil {
		t.Fatalf("srem: %v", err)
	}
	members, err = store.SMembers(t.Context(), "s")
	if err != nil {
		t.Fatalf("smembers after srem: %v", err)
	}
	if len(members) != 1 || members[0] != "b" {
		t.Fatalf("unexpected members after srem: %#v", members)
	}
}
