package server_test

import (
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/akmalkhaniub/go-redis-kv/pkg/persistence"
	"github.com/akmalkhaniub/go-redis-kv/pkg/resp"
	"github.com/akmalkhaniub/go-redis-kv/pkg/server"
	"github.com/akmalkhaniub/go-redis-kv/pkg/store"
)

func sendCmd(t *testing.T, writer *resp.Writer, reader *resp.Reader, args ...string) resp.Value {
	t.Helper()
	arr := make([]resp.Value, len(args))
	for i, a := range args {
		arr[i] = resp.Value{Type: resp.BulkString, Bulk: a}
	}
	if err := writer.WriteArray(arr); err != nil {
		t.Fatalf("write command %v failed: %v", args, err)
	}
	val, err := reader.ReadValue()
	if err != nil {
		t.Fatalf("read response for %v failed: %v", args, err)
	}
	return val
}

func TestTCPServer_CommandsAndAOF(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
	aof, err := persistence.OpenAOF(aofPath)
	if err != nil {
		t.Fatalf("OpenAOF failed: %v", err)
	}

	engine := store.NewEngine(8)
	srv := server.NewTCPServer("127.0.0.1:0", engine, aof)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	conn, err := net.DialTimeout("tcp", srv.Addr(), 2*time.Second)
	if err != nil {
		srv.Stop()
		_ = aof.Close()
		t.Fatalf("Dial failed: %v", err)
	}
	writer := resp.NewWriter(conn)
	reader := resp.NewReader(conn)

	// PING & ECHO
	if v := sendCmd(t, writer, reader, "PING"); v.Type != resp.SimpleString || v.Str != "PONG" {
		t.Fatalf("expected +PONG, got %+v", v)
	}
	if v := sendCmd(t, writer, reader, "ECHO", "hello"); v.Type != resp.BulkString || v.Bulk != "hello" {
		t.Fatalf("expected hello, got %+v", v)
	}

	// SET / GET / EX validation
	if v := sendCmd(t, writer, reader, "SET", "k1", "v1"); v.Str != "OK" {
		t.Fatalf("expected OK, got %+v", v)
	}
	if v := sendCmd(t, writer, reader, "GET", "k1"); v.Bulk != "v1" {
		t.Fatalf("expected v1, got %+v", v)
	}
	if v := sendCmd(t, writer, reader, "SET", "k_bad", "v", "EX", "0"); v.Type != resp.Error {
		t.Fatalf("expected error for EX 0, got %+v", v)
	}
	if v := sendCmd(t, writer, reader, "SET", "k_bad", "v", "BADOPT"); v.Type != resp.Error {
		t.Fatalf("expected syntax error for BADOPT, got %+v", v)
	}

	// INCR / DECR / EXPIRE / TTL / DEL / EXISTS
	if v := sendCmd(t, writer, reader, "INCR", "counter"); v.Num != 1 {
		t.Fatalf("expected 1, got %+v", v)
	}
	if v := sendCmd(t, writer, reader, "DECR", "counter"); v.Num != 0 {
		t.Fatalf("expected 0, got %+v", v)
	}
	if v := sendCmd(t, writer, reader, "EXPIRE", "k1", "60"); v.Num != 1 {
		t.Fatalf("expected EXPIRE 1, got %+v", v)
	}
	if v := sendCmd(t, writer, reader, "TTL", "k1"); v.Num <= 0 {
		t.Fatalf("expected positive TTL, got %+v", v)
	}
	if v := sendCmd(t, writer, reader, "EXISTS", "k1"); v.Num != 1 {
		t.Fatalf("expected EXISTS 1, got %+v", v)
	}

	// HASH & LIST
	if v := sendCmd(t, writer, reader, "HSET", "h1", "f1", "val1"); v.Num != 1 {
		t.Fatalf("expected HSET 1, got %+v", v)
	}
	if v := sendCmd(t, writer, reader, "HGET", "h1", "f1"); v.Bulk != "val1" {
		t.Fatalf("expected val1, got %+v", v)
	}
	if v := sendCmd(t, writer, reader, "LPUSH", "l1", "a", "b"); v.Num != 2 {
		t.Fatalf("expected LPUSH 2, got %+v", v)
	}
	if v := sendCmd(t, writer, reader, "LRANGE", "l1", "0", "-1"); len(v.Array) != 2 {
		t.Fatalf("expected 2 list items, got %+v", v)
	}

	// Unknown command
	if v := sendCmd(t, writer, reader, "NOPE"); v.Type != resp.Error {
		t.Fatalf("expected error for unknown command, got %+v", v)
	}

	_ = conn.Close()
	srv.Stop()
	_ = aof.Close()

	// Verify AOF replay preserves EXPIRE TTL and keys
	aof2, err := persistence.OpenAOF(aofPath)
	if err != nil {
		t.Fatalf("reopen AOF failed: %v", err)
	}
	defer aof2.Close()

	engine2 := store.NewEngine(8)
	replayed, err := aof2.Replay(engine2)
	if err != nil {
		t.Fatalf("AOF Replay failed: %v", err)
	}
	if replayed == 0 {
		t.Fatalf("expected replayed commands > 0")
	}
	if val, ok := engine2.Get("k1"); !ok || val != "v1" {
		t.Fatalf("expected k1=v1 after replay, got %q (ok=%v)", val, ok)
	}
	if ttl := engine2.TTL("k1"); ttl <= 0 {
		t.Fatalf("expected positive TTL on k1 after EXPIRE replay, got %d", ttl)
	}
}
