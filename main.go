package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/akmalkhaniub/go-redis-kv/pkg/persistence"
	"github.com/akmalkhaniub/go-redis-kv/pkg/server"
	"github.com/akmalkhaniub/go-redis-kv/pkg/store"
)

func main() {
	port := flag.Int("port", 6379, "TCP port to listen on (standard Redis default is 6379)")
	shards := flag.Int("shards", 32, "Number of concurrent lock shards to eliminate bottleneck")
	enableAOF := flag.Bool("aof", true, "Enable Append-Only File (AOF) persistence logging")
	aofPath := flag.String("aof-file", "appendonly.aof", "Path to AOF persistence file")
	flag.Parse()

	// Structured Logger
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	slog.Info("Initializing Go-Redis-KV In-Memory Database",
		"port", *port,
		"shards", *shards,
		"aof_enabled", *enableAOF,
	)

	engine := store.NewEngine(*shards)

	var aof *persistence.AOF
	if *enableAOF {
		var err error
		aof, err = persistence.OpenAOF(*aofPath)
		if err != nil {
			slog.Error("Failed to open AOF file", "err", err)
			os.Exit(1)
		}

		replayed, err := aof.Replay(engine)
		if err != nil {
			slog.Warn("AOF recovery encountered issues", "err", err)
		} else {
			slog.Info("Recovered state from AOF file", "commands_replayed", replayed, "keys_loaded", engine.DBSize())
		}
	}

	tcpServer := server.NewTCPServer(fmt.Sprintf(":%d", *port), engine, aof)
	if err := tcpServer.Start(); err != nil {
		slog.Error("Failed to start TCP server", "err", err)
		os.Exit(1)
	}

	// Trap OS interrupt signals for graceful shutdown
	stopChan := make(chan os.Signal, 1)
	signal.Notify(stopChan, os.Interrupt, syscall.SIGTERM)

	<-stopChan
	slog.Info("Shutdown signal received. Flushing persistence and closing sockets...")

	tcpServer.Stop()
	if aof != nil {
		_ = aof.Close()
	}
	slog.Info("Go-Redis-KV shutdown completed cleanly")
}
