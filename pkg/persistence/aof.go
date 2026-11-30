package persistence

import (
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/akmalkhaniub/go-redis-kv/pkg/resp"
	"github.com/akmalkhaniub/go-redis-kv/pkg/store"
)

// AOF manages the Append-Only File persistence logging and recovery.
type AOF struct {
	file *os.File
	mux  sync.Mutex
}

// OpenAOF opens or creates the AOF file for append writing.
func OpenAOF(path string) (*AOF, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0666)
	if err != nil {
		return nil, fmt.Errorf("failed to open AOF file %q: %w", path, err)
	}

	return &AOF{file: file}, nil
}

// WriteCommand serializes and appends a modifying command into the AOF stream.
func (a *AOF) WriteCommand(args []string) error {
	a.mux.Lock()
	defer a.mux.Unlock()

	var buf strings.Builder
	buf.WriteString(fmt.Sprintf("*%d\r\n", len(args)))
	for _, arg := range args {
		buf.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(arg), arg))
	}

	_, err := a.file.WriteString(buf.String())
	return err
}

// Replay reads the entire AOF file and restores state into the engine.
func (a *AOF) Replay(engine *store.Engine) (int, error) {
	a.mux.Lock()
	defer a.mux.Unlock()

	if _, err := a.file.Seek(0, 0); err != nil {
		return 0, err
	}

	reader := resp.NewReader(a.file)
	commandCount := 0

	for {
		val, err := reader.ReadValue()
		if err != nil {
			if err == io.EOF {
				break
			}
			return commandCount, err
		}

		if val.Type != resp.Array || len(val.Array) == 0 {
			continue
		}

		cmdArgs := make([]string, 0, len(val.Array))
		for _, item := range val.Array {
			cmdArgs = append(cmdArgs, item.Bulk)
		}

		cmd := strings.ToUpper(cmdArgs[0])
		switch cmd {
		case "SET":
			if len(cmdArgs) >= 3 {
				var ttl time.Duration
				if len(cmdArgs) >= 5 && strings.ToUpper(cmdArgs[3]) == "EX" {
					if sec, e := strconv.Atoi(cmdArgs[4]); e == nil {
						ttl = time.Duration(sec) * time.Second
					}
				}
				engine.Set(cmdArgs[1], cmdArgs[2], ttl)
			}
		case "DEL":
			if len(cmdArgs) >= 2 {
				engine.Del(cmdArgs[1:]...)
			}
		case "INCR":
			if len(cmdArgs) >= 2 {
				_, _ = engine.IncrBy(cmdArgs[1], 1)
			}
		case "DECR":
			if len(cmdArgs) >= 2 {
				_, _ = engine.IncrBy(cmdArgs[1], -1)
			}
		case "HSET":
			if len(cmdArgs) >= 4 {
				_, _ = engine.HSet(cmdArgs[1], cmdArgs[2], cmdArgs[3])
			}
		case "LPUSH":
			if len(cmdArgs) >= 3 {
				_, _ = engine.LPush(cmdArgs[1], cmdArgs[2:]...)
			}
		case "RPUSH":
			if len(cmdArgs) >= 3 {
				_, _ = engine.RPush(cmdArgs[1], cmdArgs[2:]...)
			}
		case "LPOP":
			if len(cmdArgs) >= 2 {
				_, _, _ = engine.LPop(cmdArgs[1])
			}
		case "RPOP":
			if len(cmdArgs) >= 2 {
				_, _, _ = engine.RPop(cmdArgs[1])
			}
		case "FLUSHDB":
			engine.FlushDB()
		case "EXPIRE":
			if len(cmdArgs) >= 3 {
				if sec, e := strconv.Atoi(cmdArgs[2]); e == nil {
					engine.Expire(cmdArgs[1], time.Duration(sec)*time.Second)
				}
			}
		}
		commandCount++
	}

	return commandCount, nil
}

// Sync forces flushing the AOF file buffer to physical disk.
func (a *AOF) Sync() error {
	a.mux.Lock()
	defer a.mux.Unlock()
	return a.file.Sync()
}

// Truncate clears the AOF file contents safely across OS file handles.
func (a *AOF) Truncate() error {
	a.mux.Lock()
	defer a.mux.Unlock()

	path := a.file.Name()
	if err := a.file.Close(); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC|os.O_APPEND, 0666)
	if err != nil {
		return err
	}
	a.file = file
	return nil
}

// Close flushes and closes the AOF file.
func (a *AOF) Close() error {
	a.mux.Lock()
	defer a.mux.Unlock()
	return a.file.Close()
}
