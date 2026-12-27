package main

import (
	"fmt"
	"log/slog"
	"os"

	"github.com/KlevitskyVl/WebHook/internal/config"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load config: %v\n", err)
		os.Exit(1)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.LogLevel,
	}))
	slog.SetDefault(logger)

	logger.Info("webhook dispatcher initialized",
		slog.String("http_addr", cfg.HTTPAddr),
		slog.Int("worker_count", cfg.WorkerCount),
		slog.Int("batch_size", cfg.BatchSize),
		slog.Duration("poll_interval", cfg.PollInterval),
		slog.Duration("lock_ttl", cfg.LockTTL),
	)
}
