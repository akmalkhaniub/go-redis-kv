# ⚡ Go-Redis-KV: High-Performance Sharded In-Memory Key-Value Store

A concurrent, high-throughput in-memory database implementing the **Redis Serialization Protocol (RESP v2)** written in Go. Connectable via official `redis-cli`, Python `redis-py`, Go `go-redis`, or raw TCP sockets.

Demonstrates production Go storage engine design: **sharded mutex partitioning** (to eliminate global lock contention), **probabilistic active TTL sampling**, stream-based **RESP protocol parsing**, and **Append-Only File (AOF)** crash recovery.

---

## ✨ Key Features & Go Paradigms Showcased

- **⚡ Sharded Concurrency Model:**
  - Partitions the keyspace across 32+ independent shards using FNV-32a hashing.
  - Each shard owns an independent `sync.RWMutex`, allowing concurrent reads and writes across different keys without global mutex bottlenecks.
- **🔌 RESP v2 Protocol Compatibility:**
  - Native stream parser and serializer supporting Simple Strings (`+`), Errors (`-`), Integers (`:`), Bulk Strings (`$`), and Arrays (`*`).
  - Compatible with standard `redis-cli` and Redis client SDKs.
- **⏱️ Active & Passive TTL Key Expiration:**
  - **Passive:** Expired keys are pruned lazily on read access.
  - **Active:** Dedicated background goroutine samples expiring keys across shards every 100ms to reclaim memory automatically.
- **💾 Append-Only File (AOF) Persistence:**
  - Synchronously logs all mutating commands (`SET`, `DEL`, `LPUSH`, `HSET`, etc.) to disk in standard RESP format.
  - Replays and reconstructs database state seamlessly on startup.
- **📦 Supported Commands:**
  - **Strings:** `SET`, `GET`, `DEL`, `EXISTS`, `INCR`, `DECR`, `EXPIRE`, `TTL`
  - **Hashes:** `HSET`, `HGET`, `HGETALL`
  - **Lists:** `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`
  - **System:** `PING`, `ECHO`, `KEYS`, `DBSIZE`, `FLUSHDB`, `COMMAND`

---

## 🏗️ Architecture

```
                      +-----------------------------+
                      |   Client (redis-cli / SDK)  |
                      +--------------+--------------+
                                     |
                             (RESP over TCP :6379)
                                     |
                                     v
                      +-----------------------------+
                      |     TCP Connection Reader   |
                      |    (Stream Protocol Parser) |
                      +--------------+--------------+
                                     |
                             (FNV-32a Hash Key)
                                     |
         +---------------------------+---------------------------+
         |                           |                           |
         v                           v                           v
+------------------+        +------------------+        +------------------+
|     Shard #0     |        |     Shard #1     |        |    Shard #31     |
| [sync.RWMutex]   |        | [sync.RWMutex]   |        | [sync.RWMutex]   |
| map[string]*Obj  |        | map[string]*Obj  |        | map[string]*Obj  |
+--------+---------+        +--------+---------+        +--------+---------+
         |                           |                           |
         +---------------------------+---------------------------+
                                     |
                    +----------------+----------------+
                    |                                 |
                    v                                 v
        +-----------------------+         +-----------------------+
        |  Active TTL Evictor   |         |    AOF Persistence    |
        |  (100ms Sampling Loop)|         |  (appendonly.aof Log) |
        +-----------------------+         +-----------------------+
```

---

## 🚀 Quick Start

### 1. Start the Server

```bash
go run main.go --port=6379 --shards=32 --aof=true
```

### 2. Connect with `redis-cli`

```bash
redis-cli -p 6379
```

**Interactive Session:**
```text
127.0.0.1:6379> PING
PONG
127.0.0.1:6379> SET user:1 "Akmal Khan" EX 60
OK
127.0.0.1:6379> GET user:1
"Akmal Khan"
127.0.0.1:6379> TTL user:1
(integer) 58
127.0.0.1:6379> INCR page_views
(integer) 1
127.0.0.1:6379> INCR page_views
(integer) 2
127.0.0.1:6379> HSET user:100 name "Akmal" role "Lead Architect"
(integer) 1
127.0.0.1:6379> HGETALL user:100
1) "name"
2) "Akmal"
3) "role"
4) "Lead Architect"
127.0.0.1:6379> LPUSH queue job1 job2 job3
(integer) 3
127.0.0.1:6379> LRANGE queue 0 -1
1) "job3"
2) "job2"
3) "job1"
```

### 3. Connect via Python (`redis-py`)

```python
import redis

client = redis.Redis(host='localhost', port=6379, decode_responses=True)
client.set('framework', 'Go-Redis-KV', ex=30)
print(client.get('framework')) # 'Go-Redis-KV'
```

---

## ⚙️ Configuration Flags

| Flag | Default | Description |
|---|---|---|
| `--port` | `6379` | TCP port for client connections |
| `--shards` | `32` | Number of concurrent lock shards |
| `--aof` | `true` | Enable Append-Only File disk persistence |
| `--aof-file` | `appendonly.aof` | Path to persistence file |

---

## 🧪 Running Tests

```bash
go test -v ./...
go test -race ./...
```

---

## 📄 License
MIT License.
