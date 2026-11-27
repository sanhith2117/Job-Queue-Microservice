package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/sanhith2117/Job-Queue-Microservice/internal/metrics"
	"github.com/sanhith2117/Job-Queue-Microservice/internal/queue"
	"github.com/sanhith2117/Job-Queue-Microservice/internal/store"
)

// ErrHandlerNotFound indicates no handler is registered for a given job type.
var ErrHandlerNotFound = errors.New("handler not found for job type")

// Handler defines the interface for job execution.
// In Go, interfaces promote decoupling and testability (e.g. mocking in unit tests).
type Handler interface {
	Handle(ctx context.Context, payload map[string]any) (any, error)
}

// HandlerFunc allows using plain functions as Handlers (similar to http.HandlerFunc).
type HandlerFunc func(ctx context.Context, payload map[string]any) (any, error)

func (f HandlerFunc) Handle(ctx context.Context, payload map[string]any) (any, error) {
	return f(ctx, payload)
}

// EchoHandler is a sample handler that echoes back the provided payload.
type EchoHandler struct{}

func (h *EchoHandler) Handle(ctx context.Context, payload map[string]any) (any, error) {
	return map[string]any{
		"echo": payload,
	}, nil
}

// SleepHandler simulates a time-consuming task, honoring context cancellation.
type SleepHandler struct{}

func (h *SleepHandler) Handle(ctx context.Context, payload map[string]any) (any, error) {
	durationMs := 100 // default 100ms
	if dVal, ok := payload["duration_ms"]; ok {
		switch v := dVal.(type) {
		case float64:
			durationMs = int(v)
		case int:
			durationMs = v
		}
	}

	d := time.Duration(durationMs) * time.Millisecond
	select {
	case <-time.After(d):
		return map[string]any{"slept_ms": durationMs}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// PoolConfig holds the settings for the worker pool.
type PoolConfig struct {
	WorkerCount int
	MaxRetries  int
	JobTimeout  time.Duration
	BaseBackoff time.Duration
}

// Pool manages a fixed pool of worker goroutines consuming jobs from a priority queue.
type Pool struct {
	cfg      PoolConfig
	queue    *queue.PriorityQueue
	store    store.JobStore
	metrics  *metrics.Metrics
	logger   *slog.Logger
	handlers map[string]Handler

	mu        sync.RWMutex
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	retryWg   sync.WaitGroup
	isStopped bool
}

// NewPool constructs a new Worker Pool.
func NewPool(cfg PoolConfig, q *queue.PriorityQueue, s store.JobStore, m *metrics.Metrics, logger *slog.Logger) *Pool {
	if logger == nil {
		logger = slog.Default()
	}
	p := &Pool{
		cfg:      cfg,
		queue:    q,
		store:    s,
		metrics:  m,
		logger:   logger,
		handlers: make(map[string]Handler),
	}

	// Register built-in sample handlers
	p.RegisterHandler("echo", &EchoHandler{})
	p.RegisterHandler("sleep", &SleepHandler{})

	return p
}

// RegisterHandler binds a job type name to an execution Handler.
func (p *Pool) RegisterHandler(jobType string, h Handler) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.handlers[jobType] = h
}

// GetHandler safely retrieves a handler for the given job type.
func (p *Pool) GetHandler(jobType string) (Handler, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	h, ok := p.handlers[jobType]
	return h, ok
}

// Start launches the worker pool goroutines.
func (p *Pool) Start(ctx context.Context) {
	p.ctx, p.cancel = context.WithCancel(ctx)

	for i := 1; i <= p.cfg.WorkerCount; i++ {
		p.wg.Add(1)
		// Launch each worker in its own goroutine (lightweight green thread managed by Go runtime)
		go p.workerLoop(i)
	}

	p.logger.Info("worker pool started", slog.Int("workers", p.cfg.WorkerCount))
}

// workerLoop is the execution loop for an individual worker goroutine.
func (p *Pool) workerLoop(workerID int) {
	defer p.wg.Done()

	for {
		// Pop blocks until a job is available or context is cancelled
		job, err := p.queue.Pop(p.ctx)
		if err != nil {
			// Context canceled or queue closed during graceful shutdown
			return
		}

		p.processJob(workerID, job)
	}
}

// processJob executes a single job, tracks status, updates the store, and manages retries.
func (p *Pool) processJob(workerID int, job *store.Job) {
	jobLogger := p.logger.With(
		slog.String("job_id", job.ID),
		slog.String("job_type", job.Type),
		slog.Int("worker_id", workerID),
		slog.Int("attempt", job.Attempts+1),
	)

	// 1. Mark as running in store
	now := time.Now().UTC()
	job.Status = store.StatusRunning
	job.Attempts++
	if job.StartedAt == nil {
		job.StartedAt = &now
	}
	job.UpdatedAt = now
	if err := p.store.Update(p.ctx, job); err != nil {
		jobLogger.Error("failed to update job status to running", slog.String("error", err.Error()))
	}

	// 2. Fetch handler
	handler, exists := p.GetHandler(job.Type)
	if !exists {
		p.failJob(job, fmt.Errorf("%w: %s", ErrHandlerNotFound, job.Type), jobLogger)
		return
	}

	// 3. Execute with per-job timeout
	// context.WithTimeout ensures long-running or hanging jobs are bounded
	jobCtx, cancel := context.WithTimeout(p.ctx, p.cfg.JobTimeout)
	res, err := handler.Handle(jobCtx, job.Payload)
	cancel()

	// 4. Handle success or retry
	if err == nil {
		p.succeedJob(job, res, jobLogger)
		return
	}

	// Check retry condition
	maxRetries := p.cfg.MaxRetries
	if job.MaxRetries > 0 {
		maxRetries = job.MaxRetries
	}

	if job.Attempts < maxRetries {
		p.retryJob(job, err, jobLogger)
	} else {
		p.failJob(job, err, jobLogger)
	}
}

// succeedJob updates the store and metrics upon successful execution.
func (p *Pool) succeedJob(job *store.Job, result any, logger *slog.Logger) {
	now := time.Now().UTC()
	job.Status = store.StatusSucceeded
	job.Result = result
	job.CompletedAt = &now
	job.UpdatedAt = now
	job.Error = ""

	_ = p.store.Update(p.ctx, job)
	if p.metrics != nil {
		p.metrics.IncSucceeded()
	}
	logger.Info("job completed successfully")
}

// retryJob schedules a job re-enqueue with exponential backoff.
func (p *Pool) retryJob(job *store.Job, err error, logger *slog.Logger) {
	// Exponential backoff: baseBackoff * 2^(attempts-1)
	backoffMultiplier := math.Pow(2, float64(job.Attempts-1))
	backoff := time.Duration(float64(p.cfg.BaseBackoff) * backoffMultiplier)

	logger.Warn("job failed; scheduling retry",
		slog.String("error", err.Error()),
		slog.Duration("backoff", backoff),
	)

	job.Status = store.StatusQueued
	job.Error = fmt.Sprintf("attempt %d failed: %v", job.Attempts, err)
	job.UpdatedAt = time.Now().UTC()
	_ = p.store.Update(p.ctx, job)

	p.retryWg.Add(1)
	go func() {
		defer p.retryWg.Done()
		select {
		case <-time.After(backoff):
			_ = p.queue.Push(job)
		case <-p.ctx.Done():
			// Shutdown occurred before retry timer fired
		}
	}()
}

// failJob permanently marks a job as failed after exhausting retries.
func (p *Pool) failJob(job *store.Job, err error, logger *slog.Logger) {
	now := time.Now().UTC()
	job.Status = store.StatusFailed
	job.Error = err.Error()
	job.CompletedAt = &now
	job.UpdatedAt = now

	_ = p.store.Update(p.ctx, job)
	if p.metrics != nil {
		p.metrics.IncFailed()
	}
	logger.Error("job failed permanently after max retries", slog.String("error", err.Error()))
}

// Stop gracefully stops the worker pool, letting in-flight jobs finish.
func (p *Pool) Stop() {
	p.mu.Lock()
	if p.isStopped {
		p.mu.Unlock()
		return
	}
	p.isStopped = true
	p.mu.Unlock()

	// Signal queue closure so waiting workers wake up and exit
	p.queue.Close()

	// Cancel worker context
	if p.cancel != nil {
		p.cancel()
	}

	// Wait for workers to finish current jobs
	p.wg.Wait()
	p.retryWg.Wait()

	p.logger.Info("worker pool stopped cleanly")
}
