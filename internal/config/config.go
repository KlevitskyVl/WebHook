package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	DatabaseURL       string
	HTTPAddr          string
	WorkerCount       int
	PollInterval      time.Duration
	BatchSize         int
	LockTTL           time.Duration
	ReaperInterval    time.Duration
	HTTPClientTimeout time.Duration
	RetryBaseDelay    time.Duration
	RetryMaxDelay     time.Duration
	ShutdownTimeout   time.Duration
	LogLevel          slog.Level
}

func Load() (Config, error) {
	var cfg Config
	var err error

	cfg.DatabaseURL = strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if cfg.DatabaseURL == "" {
		return Config{}, fmt.Errorf("DATABASE_URL is required")
	}

	cfg.HTTPAddr = getEnvString("HTTP_ADDR", ":8080")

	if cfg.WorkerCount, err = getEnvPositiveInt("WORKER_COUNT", 10); err != nil {
		return Config{}, err
	}
	if cfg.BatchSize, err = getEnvPositiveInt("BATCH_SIZE", 20); err != nil {
		return Config{}, err
	}
	if cfg.PollInterval, err = getEnvPositiveDuration("POLL_INTERVAL", time.Second); err != nil {
		return Config{}, err
	}
	if cfg.LockTTL, err = getEnvPositiveDuration("LOCK_TTL", time.Minute); err != nil {
		return Config{}, err
	}
	if cfg.ReaperInterval, err = getEnvPositiveDuration("REAPER_INTERVAL", 30*time.Second); err != nil {
		return Config{}, err
	}
	if cfg.HTTPClientTimeout, err = getEnvPositiveDuration("HTTP_CLIENT_TIMEOUT", 10*time.Second); err != nil {
		return Config{}, err
	}
	if cfg.RetryBaseDelay, err = getEnvPositiveDuration("RETRY_BASE_DELAY", 10*time.Second); err != nil {
		return Config{}, err
	}
	if cfg.RetryMaxDelay, err = getEnvPositiveDuration("RETRY_MAX_DELAY", time.Hour); err != nil {
		return Config{}, err
	}
	if cfg.ShutdownTimeout, err = getEnvPositiveDuration("SHUTDOWN_TIMEOUT", 15*time.Second); err != nil {
		return Config{}, err
	}
	if cfg.LogLevel, err = parseLogLevel(getEnvString("LOG_LEVEL", "info")); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func getEnvString(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func getEnvPositiveInt(key string, fallback int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	val, err := strconv.Atoi(raw)
	if err != nil || val <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", key, raw)
	}
	return val, nil
}

func getEnvPositiveDuration(key string, fallback time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	val, err := time.ParseDuration(raw)
	if err != nil || val <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration, got %q", key, raw)
	}
	return val, nil
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("invalid LOG_LEVEL %q (expected debug, info, warn, error)", raw)
	}
}
