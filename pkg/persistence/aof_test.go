package persistence

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/akmalkhaniub/go-redis-kv/pkg/store"
)

func TestAOF_WriteAndReplay(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "aof-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	aofPath := filepath.Join(tempDir, "test.aof")
	aof, err := OpenAOF(aofPath)
	if err != nil {
		t.Fatalf("failed to open AOF: %v", err)
	}
	defer aof.Close()

	// Write modifying commands
	commands := [][]string{
		{"SET", "user:1", "akmal"},
		{"SET", "counter", "10"},
		{"INCR", "counter"},
		{"HSET", "profile:1", "role", "architect"},
		{"LPUSH", "events", "evt_init", "evt_start"},
	}

	for _, cmd := range commands {
		if err := aof.WriteCommand(cmd); err != nil {
			t.Fatalf("failed to write command %v: %v", cmd, err)
		}
	}

	if err := aof.Sync(); err != nil {
		t.Fatalf("failed to sync AOF: %v", err)
	}

	// Replay into a fresh store engine
	freshEngine := store.NewEngine(16)
	count, err := aof.Replay(freshEngine)
	if err != nil {
		t.Fatalf("failed to replay AOF: %v", err)
	}

	if count != len(commands) {
		t.Errorf("expected %d commands replayed, got %d", len(commands), count)
	}

	// Verify recovered state
	val, exists := freshEngine.Get("user:1")
	if !exists || val != "akmal" {
		t.Errorf("expected user:1='akmal', got %q (exists=%v)", val, exists)
	}

	counterVal, exists := freshEngine.Get("counter")
	if !exists || counterVal != "11" {
		t.Errorf("expected counter='11', got %q (exists=%v)", counterVal, exists)
	}

	roleVal, found, err := freshEngine.HGet("profile:1", "role")
	if err != nil || !found || roleVal != "architect" {
		t.Errorf("expected role='architect', got %q (found=%v, err=%v)", roleVal, found, err)
	}

	items, err := freshEngine.LRange("events", 0, -1)
	if err != nil || len(items) != 2 {
		t.Errorf("expected events len=2, got %d (err=%v)", len(items), err)
	}
}

func TestAOF_Truncate(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "aof-trunc-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	aofPath := filepath.Join(tempDir, "trunc.aof")
	aof, err := OpenAOF(aofPath)
	if err != nil {
		t.Fatalf("failed to open AOF: %v", err)
	}
	defer aof.Close()

	_ = aof.WriteCommand([]string{"SET", "key", "val"})
	_ = aof.Sync()

	if err := aof.Truncate(); err != nil {
		t.Fatalf("failed to truncate AOF: %v", err)
	}

	freshEngine := store.NewEngine(16)
	count, err := aof.Replay(freshEngine)
	if err != nil {
		t.Fatalf("failed to replay truncated AOF: %v", err)
	}

	if count != 0 {
		t.Errorf("expected 0 commands replayed after truncate, got %d", count)
	}
}
