package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/sanhith2117/Job-Queue-Microservice/internal/api"
	"github.com/sanhith2117/Job-Queue-Microservice/internal/config"
	"github.com/sanhith2117/Job-Queue-Microservice/internal/metrics"
	"github.com/sanhith2117/Job-Queue-Microservice/internal/queue"
	"github.com/sanhith2117/Job-Queue-Microservice/internal/store"
	"github.com/sanhith2117/Job-Queue-Microservice/internal/worker"
)

func main() {
	// 1. Load configuration from environment variables
	cfg := config.Load()

	// 2. Initialize structured logger (log/slog introduced in Go 1.21)
	// Outputs JSON formatted logs suitable for Kubernetes log aggregators (e.g. FluentBit, Datadog)
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.LogLevel,
	}))
	slog.SetDefault(logger)

	logger.Info("starting distributed job queue microservice",
		slog.String("port", cfg.Port),
		slog.Int("worker_count", cfg.WorkerCount),
		slog.Int("max_retries", cfg.MaxRetries),
		slog.Duration("job_timeout", cfg.JobTimeout),
	)

	// 3. Initialize core components
	jobStore := store.NewMemoryStore()
	jobQueue := queue.New()
	serviceMetrics := metrics.New(jobQueue.Len)

	// 4. Initialize and start worker pool
	poolCfg := worker.PoolConfig{
		WorkerCount: cfg.WorkerCount,
		MaxRetries:  cfg.MaxRetries,
		JobTimeout:  cfg.JobTimeout,
		BaseBackoff: cfg.BaseBackoff,
	}
	workerPool := worker.NewPool(poolCfg, jobQueue, jobStore, serviceMetrics, logger)

	workerCtx, cancelWorkers := context.WithCancel(context.Background())
	defer cancelWorkers()
	workerPool.Start(workerCtx)

	// 5. Initialize HTTP API Server
	apiServer := api.NewServer(jobQueue, jobStore, workerPool, serviceMetrics, logger)

	httpServer := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      apiServer.Handler(),
		ReadTimeout:  10 * cfg.JobTimeout, // Generous read limit for request bodies
		WriteTimeout: 10 * cfg.JobTimeout,
	}

	// 6. Start HTTP server in a separate background goroutine
	go func() {
		logger.Info("http server listening", slog.String("addr", httpServer.Addr))
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed unexpectedly", slog.String("error", err.Error()))
			os.Exit(1)
		}
	}()

	// 7. Setup signal handling for Graceful Shutdown
	// In Go, os/signal catches OS signals like SIGTERM sent by Kubernetes pod termination
	shutdownSig := make(chan os.Signal, 1)
	signal.Notify(shutdownSig, os.Interrupt, syscall.SIGTERM)

	// Block until a termination signal is received
	sig := <-shutdownSig
	logger.Info("shutdown signal received; commencing graceful teardown", slog.String("signal", sig.String()))

	// 8. Graceful teardown
	// Step A: Stop accepting new HTTP requests with a shutdown timeout
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancelShutdown()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server forced to shutdown", slog.String("error", err.Error()))
	} else {
		logger.Info("http server stopped accepting requests")
	}

	// Step B: Stop worker pool and let in-flight jobs finish processing
	workerPool.Stop()

	logger.Info("distributed job queue microservice shutdown completed cleanly")
	fmt.Println("Shutdown complete.")
}
