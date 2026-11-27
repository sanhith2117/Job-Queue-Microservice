package config

import (
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds service configuration parsed from environment variables.
type Config struct {
	Port            string
	WorkerCount     int
	MaxRetries      int
	JobTimeout      time.Duration
	BaseBackoff     time.Duration
	ShutdownTimeout time.Duration
	LogLevel        slog.Level
}

// Load reads configuration from environment variables with sensible defaults.
func Load() *Config {
	return &Config{
		Port:            getEnv("PORT", "8080"),
		WorkerCount:     getEnvInt("WORKER_COUNT", 4),
		MaxRetries:      getEnvInt("MAX_RETRIES", 3),
		JobTimeout:      getEnvDuration("JOB_TIMEOUT", 10*time.Second),
		BaseBackoff:     getEnvDuration("BASE_BACKOFF", 200*time.Millisecond),
		ShutdownTimeout: getEnvDuration("SHUTDOWN_TIMEOUT", 15*time.Second),
		LogLevel:        parseLogLevel(getEnv("LOG_LEVEL", "INFO")),
	}
}

func parseLogLevel(lvl string) slog.Level {
	switch strings.ToUpper(lvl) {
	case "DEBUG":
		return slog.LevelDebug
	case "WARN":
		return slog.LevelWarn
	case "ERROR":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func getEnv(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}

func getEnvInt(key string, defaultVal int) int {
	if val := os.Getenv(key); val != "" {
		if parsed, err := strconv.Atoi(val); err == nil {
			return parsed
		}
	}
	return defaultVal
}

func getEnvDuration(key string, defaultVal time.Duration) time.Duration {
	if val := os.Getenv(key); val != "" {
		if parsed, err := time.ParseDuration(val); err == nil {
			return parsed
		}
	}
	return defaultVal
}
