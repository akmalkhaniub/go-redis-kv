package store

import (
	"errors"
	"hash/fnv"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// DataType marks the kind of stored value.
type DataType int

const (
	TypeString DataType = iota
	TypeHash
	TypeList
)

// Object represents a memory value node.
type Object struct {
	Type   DataType
	StrVal string
	Hash   map[string]string
	List   []string
}

// Shard manages a isolated subset of keys with its own read-write lock.
type Shard struct {
	data    map[string]*Object
	expires map[string]time.Time
	mux     sync.RWMutex
}

func newShard() *Shard {
	return &Shard{
		data:    make(map[string]*Object),
		expires: make(map[string]time.Time),
	}
}

// Engine implements the sharded in-memory key-value database.
type Engine struct {
	numShards        uint32
	shards           []*Shard
	totalCommands    uint64
	keyspaceHits     uint64
	keyspaceMisses   uint64
	startTime        time.Time
}

// NewEngine initializes a database engine with `shardsCount` partitions (default 32).
func NewEngine(shardsCount int) *Engine {
	if shardsCount <= 0 {
		shardsCount = 32
	}

	e := &Engine{
		numShards: uint32(shardsCount),
		shards:    make([]*Shard, shardsCount),
		startTime: time.Now(),
	}

	for i := 0; i < shardsCount; i++ {
		e.shards[i] = newShard()
	}

	// Launch active TTL sampling cleaner
	go e.startActiveTTLWorker()

	return e
}

func (e *Engine) getShard(key string) *Shard {
	h := fnv.New32a()
	h.Write([]byte(key))
	idx := h.Sum32() % e.numShards
	return e.shards[idx]
}

func (s *Shard) isExpired(key string) bool {
	if exp, exists := s.expires[key]; exists {
		if time.Now().After(exp) {
			delete(s.data, key)
			delete(s.expires, key)
			return true
		}
	}
	return false
}

// -------------------------------------------------------------
// STRING COMMANDS
// -------------------------------------------------------------

// Set stores a string value with optional TTL expiration.
func (e *Engine) Set(key string, value string, ttl time.Duration) {
	atomic.AddUint64(&e.totalCommands, 1)
	s := e.getShard(key)
	s.mux.Lock()
	defer s.mux.Unlock()

	s.data[key] = &Object{
		Type:   TypeString,
		StrVal: value,
	}

	if ttl > 0 {
		s.expires[key] = time.Now().Add(ttl)
	} else {
		delete(s.expires, key)
	}
}

// Get retrieves a string value.
func (e *Engine) Get(key string) (string, bool) {
	atomic.AddUint64(&e.totalCommands, 1)
	s := e.getShard(key)
	s.mux.Lock()
	defer s.mux.Unlock()

	if s.isExpired(key) {
		atomic.AddUint64(&e.keyspaceMisses, 1)
		return "", false
	}

	obj, exists := s.data[key]
	if !exists || obj.Type != TypeString {
		atomic.AddUint64(&e.keyspaceMisses, 1)
		return "", false
	}

	atomic.AddUint64(&e.keyspaceHits, 1)
	return obj.StrVal, true
}

// Incr increments integer stored at key by delta.
func (e *Engine) IncrBy(key string, delta int64) (int64, error) {
	atomic.AddUint64(&e.totalCommands, 1)
	s := e.getShard(key)
	s.mux.Lock()
	defer s.mux.Unlock()

	if s.isExpired(key) {
		s.data[key] = &Object{Type: TypeString, StrVal: "0"}
	}

	obj, exists := s.data[key]
	if !exists {
		obj = &Object{Type: TypeString, StrVal: "0"}
		s.data[key] = obj
	}

	if obj.Type != TypeString {
		return 0, errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	}

	n, err := strconv.ParseInt(obj.StrVal, 10, 64)
	if err != nil {
		return 0, errors.New("value is not an integer or out of range")
	}

	n += delta
	obj.StrVal = strconv.FormatInt(n, 10)
	return n, nil
}

// Del removes one or more keys.
func (e *Engine) Del(keys ...string) int64 {
	atomic.AddUint64(&e.totalCommands, 1)
	var deleted int64

	for _, key := range keys {
		s := e.getShard(key)
		s.mux.Lock()
		if s.isExpired(key) {
			s.mux.Unlock()
			continue
		}
		if _, exists := s.data[key]; exists {
			delete(s.data, key)
			delete(s.expires, key)
			deleted++
		}
		s.mux.Unlock()
	}
	return deleted
}

// Exists checks if key exists and is not expired.
func (e *Engine) Exists(key string) bool {
	atomic.AddUint64(&e.totalCommands, 1)
	s := e.getShard(key)
	s.mux.Lock()
	defer s.mux.Unlock()

	if s.isExpired(key) {
		return false
	}
	_, exists := s.data[key]
	return exists
}

// Expire sets a key expiration duration.
func (e *Engine) Expire(key string, ttl time.Duration) bool {
	atomic.AddUint64(&e.totalCommands, 1)
	s := e.getShard(key)
	s.mux.Lock()
	defer s.mux.Unlock()

	if s.isExpired(key) {
		return false
	}
	if _, exists := s.data[key]; !exists {
		return false
	}

	s.expires[key] = time.Now().Add(ttl)
	return true
}

// TTL returns remaining TTL in seconds (-2 if non-existent, -1 if no TTL).
func (e *Engine) TTL(key string) int64 {
	atomic.AddUint64(&e.totalCommands, 1)
	s := e.getShard(key)
	s.mux.Lock()
	defer s.mux.Unlock()

	if s.isExpired(key) {
		return -2
	}
	if _, exists := s.data[key]; !exists {
		return -2
	}

	exp, hasExp := s.expires[key]
	if !hasExp {
		return -1
	}

	remaining := int64(time.Until(exp).Seconds())
	if remaining < 0 {
		return -2
	}
	return remaining
}

// -------------------------------------------------------------
// HASH COMMANDS
// -------------------------------------------------------------

// HSet sets a field in a hash.
func (e *Engine) HSet(key string, field string, value string) (int64, error) {
	atomic.AddUint64(&e.totalCommands, 1)
	s := e.getShard(key)
	s.mux.Lock()
	defer s.mux.Unlock()

	if s.isExpired(key) {
		delete(s.data, key)
	}

	obj, exists := s.data[key]
	if !exists {
		obj = &Object{Type: TypeHash, Hash: make(map[string]string)}
		s.data[key] = obj
	}

	if obj.Type != TypeHash {
		return 0, errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	}

	_, isNew := obj.Hash[field]
	obj.Hash[field] = value
	if !isNew {
		return 1, nil // new field
	}
	return 0, nil // updated existing
}

// HGet retrieves a field value from a hash.
func (e *Engine) HGet(key string, field string) (string, bool, error) {
	atomic.AddUint64(&e.totalCommands, 1)
	s := e.getShard(key)
	s.mux.Lock()
	defer s.mux.Unlock()

	if s.isExpired(key) {
		return "", false, nil
	}

	obj, exists := s.data[key]
	if !exists {
		return "", false, nil
	}
	if obj.Type != TypeHash {
		return "", false, errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	}

	val, found := obj.Hash[field]
	return val, found, nil
}

// HGetAll returns all fields and values of a hash.
func (e *Engine) HGetAll(key string) (map[string]string, error) {
	atomic.AddUint64(&e.totalCommands, 1)
	s := e.getShard(key)
	s.mux.Lock()
	defer s.mux.Unlock()

	if s.isExpired(key) {
		return nil, nil
	}

	obj, exists := s.data[key]
	if !exists {
		return make(map[string]string), nil
	}
	if obj.Type != TypeHash {
		return nil, errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	}

	res := make(map[string]string, len(obj.Hash))
	for k, v := range obj.Hash {
		res[k] = v
	}
	return res, nil
}

// -------------------------------------------------------------
// LIST COMMANDS
// -------------------------------------------------------------

// LPush prepends one or multiple values to a list.
func (e *Engine) LPush(key string, values ...string) (int64, error) {
	atomic.AddUint64(&e.totalCommands, 1)
	s := e.getShard(key)
	s.mux.Lock()
	defer s.mux.Unlock()

	if s.isExpired(key) {
		delete(s.data, key)
	}

	obj, exists := s.data[key]
	if !exists {
		obj = &Object{Type: TypeList, List: make([]string, 0)}
		s.data[key] = obj
	}

	if obj.Type != TypeList {
		return 0, errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	}

	for _, v := range values {
		obj.List = append([]string{v}, obj.List...)
	}
	return int64(len(obj.List)), nil
}

// RPush appends one or multiple values to a list.
func (e *Engine) RPush(key string, values ...string) (int64, error) {
	atomic.AddUint64(&e.totalCommands, 1)
	s := e.getShard(key)
	s.mux.Lock()
	defer s.mux.Unlock()

	if s.isExpired(key) {
		delete(s.data, key)
	}

	obj, exists := s.data[key]
	if !exists {
		obj = &Object{Type: TypeList, List: make([]string, 0)}
		s.data[key] = obj
	}

	if obj.Type != TypeList {
		return 0, errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	}

	obj.List = append(obj.List, values...)
	return int64(len(obj.List)), nil
}

// LPop removes and returns the first element of a list.
func (e *Engine) LPop(key string) (string, bool, error) {
	atomic.AddUint64(&e.totalCommands, 1)
	s := e.getShard(key)
	s.mux.Lock()
	defer s.mux.Unlock()

	if s.isExpired(key) {
		return "", false, nil
	}

	obj, exists := s.data[key]
	if !exists || len(obj.List) == 0 {
		return "", false, nil
	}
	if obj.Type != TypeList {
		return "", false, errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	}

	val := obj.List[0]
	obj.List = obj.List[1:]
	return val, true, nil
}

// RPop removes and returns the last element of a list.
func (e *Engine) RPop(key string) (string, bool, error) {
	atomic.AddUint64(&e.totalCommands, 1)
	s := e.getShard(key)
	s.mux.Lock()
	defer s.mux.Unlock()

	if s.isExpired(key) {
		return "", false, nil
	}

	obj, exists := s.data[key]
	if !exists || len(obj.List) == 0 {
		return "", false, nil
	}
	if obj.Type != TypeList {
		return "", false, errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	}

	lastIdx := len(obj.List) - 1
	val := obj.List[lastIdx]
	obj.List = obj.List[:lastIdx]
	return val, true, nil
}

// LRange returns elements of a list in range [start, stop].
func (e *Engine) LRange(key string, start int64, stop int64) ([]string, error) {
	atomic.AddUint64(&e.totalCommands, 1)
	s := e.getShard(key)
	s.mux.Lock()
	defer s.mux.Unlock()

	if s.isExpired(key) {
		return []string{}, nil
	}

	obj, exists := s.data[key]
	if !exists {
		return []string{}, nil
	}
	if obj.Type != TypeList {
		return nil, errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	}

	l := int64(len(obj.List))
	if l == 0 {
		return []string{}, nil
	}

	if start < 0 {
		start = l + start
	}
	if stop < 0 {
		stop = l + stop
	}
	if start < 0 {
		start = 0
	}
	if stop >= l {
		stop = l - 1
	}
	if start > stop || start >= l {
		return []string{}, nil
	}

	dst := make([]string, stop-start+1)
	copy(dst, obj.List[start:stop+1])
	return dst, nil
}

// -------------------------------------------------------------
// SYSTEM COMMANDS
// -------------------------------------------------------------

// Keys returns all matching keys (supports prefix matching `prefix*` or all `*`).
func (e *Engine) Keys(pattern string) []string {
	atomic.AddUint64(&e.totalCommands, 1)
	var keys []string

	prefix := strings.TrimSuffix(pattern, "*")
	matchAll := pattern == "*"

	for _, s := range e.shards {
		s.mux.Lock()
		for k := range s.data {
			if s.isExpired(k) {
				continue
			}
			if matchAll || strings.HasPrefix(k, prefix) {
				keys = append(keys, k)
			}
		}
		s.mux.Unlock()
	}
	return keys
}

// DBSize returns total live keys count.
func (e *Engine) DBSize() int64 {
	var count int64
	for _, s := range e.shards {
		s.mux.Lock()
		for k := range s.data {
			if !s.isExpired(k) {
				count++
			}
		}
		s.mux.Unlock()
	}
	return count
}

// FlushDB deletes all keys across all shards.
func (e *Engine) FlushDB() {
	atomic.AddUint64(&e.totalCommands, 1)
	for _, s := range e.shards {
		s.mux.Lock()
		s.data = make(map[string]*Object)
		s.expires = make(map[string]time.Time)
		s.mux.Unlock()
	}
}

// startActiveTTLWorker periodically runs probabilistic sampling of expiring keys to prevent memory leaks.
func (e *Engine) startActiveTTLWorker() {
	ticker := time.NewTicker(100 * time.Millisecond)
	for range ticker.C {
		now := time.Now()
		for _, s := range e.shards {
			s.mux.Lock()
			count := 0
			for k, exp := range s.expires {
				if now.After(exp) {
					delete(s.data, k)
					delete(s.expires, k)
				}
				count++
				if count >= 20 { // Sample up to 20 keys per shard per tick
					break
				}
			}
			s.mux.Unlock()
		}
	}
}
