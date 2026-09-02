package store_test

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/akmalkhaniub/go-redis-kv/pkg/store"
)

func TestStringOperations(t *testing.T) {
	eng := store.NewEngine(16)

	eng.Set("name", "antigravity", 0)
	val, ok := eng.Get("name")
	if !ok || val != "antigravity" {
		t.Fatalf("expected 'antigravity', got '%s'", val)
	}

	// Incr
	n, err := eng.IncrBy("counter", 5)
	if err != nil || n != 5 {
		t.Fatalf("expected 5, got %d, err: %v", n, err)
	}

	n, _ = eng.IncrBy("counter", -2)
	if n != 3 {
		t.Fatalf("expected 3, got %d", n)
	}

	// Exists & Del
	if !eng.Exists("counter") {
		t.Fatal("expected 'counter' to exist")
	}

	deleted := eng.Del("name", "counter")
	if deleted != 2 {
		t.Fatalf("expected 2 deleted, got %d", deleted)
	}

	if eng.Exists("name") {
		t.Fatal("expected 'name' to be deleted")
	}
}

func TestHashOperations(t *testing.T) {
	eng := store.NewEngine(16)

	_, _ = eng.HSet("user:100", "username", "akmal")
	_, _ = eng.HSet("user:100", "role", "architect")

	val, found, err := eng.HGet("user:100", "username")
	if err != nil || !found || val != "akmal" {
		t.Fatalf("expected 'akmal', got '%s'", val)
	}

	all, err := eng.HGetAll("user:100")
	if err != nil || len(all) != 2 || all["role"] != "architect" {
		t.Fatalf("invalid HGetAll output: %v", all)
	}
}

func TestListOperations(t *testing.T) {
	eng := store.NewEngine(16)

	_, _ = eng.RPush("tasks", "task1", "task2", "task3")
	_, _ = eng.LPush("tasks", "task0")

	items, err := eng.LRange("tasks", 0, -1)
	if err != nil || len(items) != 4 {
		t.Fatalf("expected 4 items, got %d: %v", len(items), items)
	}
	if items[0] != "task0" || items[3] != "task3" {
		t.Fatalf("invalid list ordering: %v", items)
	}

	lval, _, _ := eng.LPop("tasks")
	if lval != "task0" {
		t.Fatalf("expected 'task0' from LPop, got '%s'", lval)
	}

	rval, _, _ := eng.RPop("tasks")
	if rval != "task3" {
		t.Fatalf("expected 'task3' from RPop, got '%s'", rval)
	}
}

func TestTTLExpiration(t *testing.T) {
	eng := store.NewEngine(16)

	eng.Set("temp_key", "temporary", 50*time.Millisecond)

	val, ok := eng.Get("temp_key")
	if !ok || val != "temporary" {
		t.Fatal("expected key to exist immediately")
	}

	time.Sleep(70 * time.Millisecond)

	_, ok = eng.Get("temp_key")
	if ok {
		t.Fatal("expected key to be expired and removed")
	}
}

func TestConcurrentShardedReadWrites(t *testing.T) {
	eng := store.NewEngine(32)
	var wg sync.WaitGroup
	workers := 100

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key := fmt.Sprintf("key-%d", id%20)
			eng.Set(key, fmt.Sprintf("val-%d", id), 0)
			_, _ = eng.Get(key)
			_, _ = eng.IncrBy(fmt.Sprintf("counter-%d", id%10), 1)
		}(i)
	}

	wg.Wait()

	if eng.DBSize() < 10 {
		t.Fatalf("expected at least 10 keys, got %d", eng.DBSize())
	}
}
