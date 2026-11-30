package server

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/akmalkhaniub/go-redis-kv/pkg/persistence"
	"github.com/akmalkhaniub/go-redis-kv/pkg/resp"
	"github.com/akmalkhaniub/go-redis-kv/pkg/store"
)

// TCPServer manages TCP client sessions.
type TCPServer struct {
	addr     string
	engine   *store.Engine
	aof      *persistence.AOF
	listener net.Listener
	wg       sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc
}

// NewTCPServer initializes a Redis-compatible TCP server.
func NewTCPServer(addr string, engine *store.Engine, aof *persistence.AOF) *TCPServer {
	ctx, cancel := context.WithCancel(context.Background())
	return &TCPServer{
		addr:   addr,
		engine: engine,
		aof:    aof,
		ctx:    ctx,
		cancel: cancel,
	}
}

	// Start listens and accepts TCP connections.
func (s *TCPServer) Start() error {
	l, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("failed to bind TCP address %s: %w", s.addr, err)
	}
	s.listener = l

	slog.Info("Go-Redis TCP server ready for connections", "address", l.Addr().String())

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			conn, err := s.listener.Accept()
			if err != nil {
				select {
				case <-s.ctx.Done():
					return
				default:
					slog.Error("Accept connection error", "err", err)
					continue
				}
			}
			go s.handleConnection(conn)
		}
	}()

	return nil
}

// Addr returns the bound listener address, or the configured address if not yet started.
func (s *TCPServer) Addr() string {
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.addr
}

func (s *TCPServer) handleConnection(conn net.Conn) {
	defer conn.Close()

	reader := resp.NewReader(conn)
	writer := resp.NewWriter(conn)

	for {
		val, err := reader.ReadValue()
		if err != nil {
			if err != io.EOF {
				slog.Debug("Connection read error", "remote", conn.RemoteAddr(), "err", err)
			}
			return
		}

		if val.Type != resp.Array || len(val.Array) == 0 {
			_ = writer.WriteError("ERR invalid command format")
			continue
		}

		args := make([]string, 0, len(val.Array))
		for _, item := range val.Array {
			args = append(args, item.Bulk)
		}

		s.dispatchCommand(args, writer)
	}
}

func (s *TCPServer) dispatchCommand(args []string, writer *resp.Writer) {
	cmd := strings.ToUpper(args[0])

	switch cmd {
	case "PING":
		msg := "PONG"
		if len(args) > 1 {
			msg = args[1]
		}
		_ = writer.WriteSimpleString(msg)

	case "ECHO":
		if len(args) < 2 {
			_ = writer.WriteError("ERR wrong number of arguments for 'echo' command")
			return
		}
		_ = writer.WriteBulk(args[1])

	case "SET":
		if len(args) < 3 {
			_ = writer.WriteError("ERR wrong number of arguments for 'set' command")
			return
		}
		key, value := args[1], args[2]
		var ttl time.Duration
		if len(args) > 3 {
			if strings.ToUpper(args[3]) != "EX" || len(args) < 5 {
				_ = writer.WriteError("ERR syntax error")
				return
			}
			seconds, err := strconv.Atoi(args[4])
			if err != nil {
				_ = writer.WriteError("ERR value is not an integer or out of range")
				return
			}
			if seconds <= 0 {
				_ = writer.WriteError("ERR invalid expire time in 'set' command")
				return
			}
			ttl = time.Duration(seconds) * time.Second
		}
		s.engine.Set(key, value, ttl)
		if s.aof != nil {
			_ = s.aof.WriteCommand(args)
		}
		_ = writer.WriteSimpleString("OK")

	case "GET":
		if len(args) < 2 {
			_ = writer.WriteError("ERR wrong number of arguments for 'get' command")
			return
		}
		val, exists := s.engine.Get(args[1])
		if !exists {
			_ = writer.WriteNull()
			return
		}
		_ = writer.WriteBulk(val)

	case "INCR":
		if len(args) < 2 {
			_ = writer.WriteError("ERR wrong number of arguments for 'incr' command")
			return
		}
		n, err := s.engine.IncrBy(args[1], 1)
		if err != nil {
			_ = writer.WriteError(err.Error())
			return
		}
		if s.aof != nil {
			_ = s.aof.WriteCommand(args)
		}
		_ = writer.WriteInteger(n)

	case "DECR":
		if len(args) < 2 {
			_ = writer.WriteError("ERR wrong number of arguments for 'decr' command")
			return
		}
		n, err := s.engine.IncrBy(args[1], -1)
		if err != nil {
			_ = writer.WriteError(err.Error())
			return
		}
		if s.aof != nil {
			_ = s.aof.WriteCommand(args)
		}
		_ = writer.WriteInteger(n)

	case "DEL":
		if len(args) < 2 {
			_ = writer.WriteError("ERR wrong number of arguments for 'del' command")
			return
		}
		count := s.engine.Del(args[1:]...)
		if s.aof != nil {
			_ = s.aof.WriteCommand(args)
		}
		_ = writer.WriteInteger(count)

	case "EXISTS":
		if len(args) < 2 {
			_ = writer.WriteError("ERR wrong number of arguments for 'exists' command")
			return
		}
		var count int64
		for _, k := range args[1:] {
			if s.engine.Exists(k) {
				count++
			}
		}
		_ = writer.WriteInteger(count)

	case "EXPIRE":
		if len(args) < 3 {
			_ = writer.WriteError("ERR wrong number of arguments for 'expire' command")
			return
		}
		sec, err := strconv.Atoi(args[2])
		if err != nil {
			_ = writer.WriteError("ERR value is not an integer or out of range")
			return
		}
		ok := s.engine.Expire(args[1], time.Duration(sec)*time.Second)
		if ok {
			if s.aof != nil {
				_ = s.aof.WriteCommand(args)
			}
			_ = writer.WriteInteger(1)
		} else {
			_ = writer.WriteInteger(0)
		}

	case "TTL":
		if len(args) < 2 {
			_ = writer.WriteError("ERR wrong number of arguments for 'ttl' command")
			return
		}
		t := s.engine.TTL(args[1])
		_ = writer.WriteInteger(t)

	// HASHES
	case "HSET":
		if len(args) < 4 {
			_ = writer.WriteError("ERR wrong number of arguments for 'hset' command")
			return
		}
		n, err := s.engine.HSet(args[1], args[2], args[3])
		if err != nil {
			_ = writer.WriteError(err.Error())
			return
		}
		if s.aof != nil {
			_ = s.aof.WriteCommand(args)
		}
		_ = writer.WriteInteger(n)

	case "HGET":
		if len(args) < 3 {
			_ = writer.WriteError("ERR wrong number of arguments for 'hget' command")
			return
		}
		val, exists, err := s.engine.HGet(args[1], args[2])
		if err != nil {
			_ = writer.WriteError(err.Error())
			return
		}
		if !exists {
			_ = writer.WriteNull()
			return
		}
		_ = writer.WriteBulk(val)

	case "HGETALL":
		if len(args) < 2 {
			_ = writer.WriteError("ERR wrong number of arguments for 'hgetall' command")
			return
		}
		res, err := s.engine.HGetAll(args[1])
		if err != nil {
			_ = writer.WriteError(err.Error())
			return
		}
		respArr := make([]resp.Value, 0, len(res)*2)
		for k, v := range res {
			respArr = append(respArr, resp.Value{Type: resp.BulkString, Bulk: k})
			respArr = append(respArr, resp.Value{Type: resp.BulkString, Bulk: v})
		}
		_ = writer.WriteArray(respArr)

	// LISTS
	case "LPUSH":
		if len(args) < 3 {
			_ = writer.WriteError("ERR wrong number of arguments for 'lpush' command")
			return
		}
		lenList, err := s.engine.LPush(args[1], args[2:]...)
		if err != nil {
			_ = writer.WriteError(err.Error())
			return
		}
		if s.aof != nil {
			_ = s.aof.WriteCommand(args)
		}
		_ = writer.WriteInteger(lenList)

	case "RPUSH":
		if len(args) < 3 {
			_ = writer.WriteError("ERR wrong number of arguments for 'rpush' command")
			return
		}
		lenList, err := s.engine.RPush(args[1], args[2:]...)
		if err != nil {
			_ = writer.WriteError(err.Error())
			return
		}
		if s.aof != nil {
			_ = s.aof.WriteCommand(args)
		}
		_ = writer.WriteInteger(lenList)

	case "LPOP":
		if len(args) < 2 {
			_ = writer.WriteError("ERR wrong number of arguments for 'lpop' command")
			return
		}
		val, exists, err := s.engine.LPop(args[1])
		if err != nil {
			_ = writer.WriteError(err.Error())
			return
		}
		if !exists {
			_ = writer.WriteNull()
			return
		}
		if s.aof != nil {
			_ = s.aof.WriteCommand(args)
		}
		_ = writer.WriteBulk(val)

	case "RPOP":
		if len(args) < 2 {
			_ = writer.WriteError("ERR wrong number of arguments for 'rpop' command")
			return
		}
		val, exists, err := s.engine.RPop(args[1])
		if err != nil {
			_ = writer.WriteError(err.Error())
			return
		}
		if !exists {
			_ = writer.WriteNull()
			return
		}
		if s.aof != nil {
			_ = s.aof.WriteCommand(args)
		}
		_ = writer.WriteBulk(val)

	case "LRANGE":
		if len(args) < 4 {
			_ = writer.WriteError("ERR wrong number of arguments for 'lrange' command")
			return
		}
		start, err1 := strconv.ParseInt(args[2], 10, 64)
		stop, err2 := strconv.ParseInt(args[3], 10, 64)
		if err1 != nil || err2 != nil {
			_ = writer.WriteError("ERR value is not an integer or out of range")
			return
		}
		items, err := s.engine.LRange(args[1], start, stop)
		if err != nil {
			_ = writer.WriteError(err.Error())
			return
		}
		respArr := make([]resp.Value, 0, len(items))
		for _, it := range items {
			respArr = append(respArr, resp.Value{Type: resp.BulkString, Bulk: it})
		}
		_ = writer.WriteArray(respArr)

	case "KEYS":
		pattern := "*"
		if len(args) > 1 {
			pattern = args[1]
		}
		keys := s.engine.Keys(pattern)
		respArr := make([]resp.Value, 0, len(keys))
		for _, k := range keys {
			respArr = append(respArr, resp.Value{Type: resp.BulkString, Bulk: k})
		}
		_ = writer.WriteArray(respArr)

	case "DBSIZE":
		_ = writer.WriteInteger(s.engine.DBSize())

	case "FLUSHDB":
		s.engine.FlushDB()
		if s.aof != nil {
			_ = s.aof.WriteCommand(args)
		}
		_ = writer.WriteSimpleString("OK")

	case "COMMAND":
		// Compatibility with redis-cli initial handshake
		_ = writer.WriteArray([]resp.Value{})

	default:
		_ = writer.WriteError(fmt.Sprintf("unknown command '%s'", args[0]))
	}
}

// Stop closes active listeners.
func (s *TCPServer) Stop() {
	s.cancel()
	if s.listener != nil {
		_ = s.listener.Close()
	}
	s.wg.Wait()
	slog.Info("Go-Redis server stopped cleanly")
}
