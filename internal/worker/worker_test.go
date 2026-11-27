package worker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sanhith2117/Job-Queue-Microservice/internal/metrics"
	"github.com/sanhith2117/Job-Queue-Microservice/internal/queue"
	"github.com/sanhith2117/Job-Queue-Microservice/internal/store"
)

// TestWorkerPool_EchoAndSleep tests processing normal echo and sleep tasks.
func TestWorkerPool_EchoAndSleep(t *testing.T) {
	q := queue.New()
	s := store.NewMemoryStore()
	m := metrics.New(q.Len)

	cfg := PoolConfig{
		WorkerCount: 2,
		MaxRetries:  2,
		JobTimeout:  2 * time.Second,
		BaseBackoff: 10 * time.Millisecond,
	}
	pool := NewPool(cfg, q, s, m, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool.Start(ctx)
	defer pool.Stop()

	// 1. Submit Echo Job
	echoJob := &store.Job{
		ID:         "job-echo-1",
		Type:       "echo",
		Payload:    map[string]any{"data": "test-val"},
		Priority:   5,
		Status:     store.StatusQueued,
		MaxRetries: 2,
		CreatedAt:  time.Now().UTC(),
		UpdatedAt:  time.Now().UTC(),
	}
	_ = s.Create(ctx, echoJob)
	_ = q.Push(echoJob)

	// Poll until status is succeeded
	pollForStatus(t, s, "job-echo-1", store.StatusSucceeded, 2*time.Second)

	resJob, err := s.Get(ctx, "job-echo-1")
	if err != nil {
		t.Fatalf("failed to get echo job: %v", err)
	}
	if resJob.Attempts != 1 {
		t.Fatalf("expected 1 attempt, got %d", resJob.Attempts)
	}

	// 2. Submit Sleep Job
	sleepJob := &store.Job{
		ID:         "job-sleep-1",
		Type:       "sleep",
		Payload:    map[string]any{"duration_ms": 20},
		Priority:   5,
		Status:     store.StatusQueued,
		MaxRetries: 2,
		CreatedAt:  time.Now().UTC(),
		UpdatedAt:  time.Now().UTC(),
	}
	_ = s.Create(ctx, sleepJob)
	_ = q.Push(sleepJob)

	pollForStatus(t, s, "job-sleep-1", store.StatusSucceeded, 2*time.Second)
}

// TestWorkerPool_RetrySuccess tests a job that fails once then succeeds on the 2nd attempt.
func TestWorkerPool_RetrySuccess(t *testing.T) {
	q := queue.New()
	s := store.NewMemoryStore()
	m := metrics.New(q.Len)

	cfg := PoolConfig{
		WorkerCount: 1,
		MaxRetries:  3,
		JobTimeout:  1 * time.Second,
		BaseBackoff: 10 * time.Millisecond,
	}
	pool := NewPool(cfg, q, s, m, nil)

	var runCount atomic.Int32
	pool.RegisterHandler("flaky", HandlerFunc(func(ctx context.Context, payload map[string]any) (any, error) {
		val := runCount.Add(1)
		if val == 1 {
			return nil, errors.New("transient database glitch")
		}
		return map[string]any{"recovered": true}, nil
	}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool.Start(ctx)
	defer pool.Stop()

	job := &store.Job{
		ID:         "flaky-job",
		Type:       "flaky",
		Priority:   1,
		Status:     store.StatusQueued,
		MaxRetries: 3,
		CreatedAt:  time.Now().UTC(),
		UpdatedAt:  time.Now().UTC(),
	}
	_ = s.Create(ctx, job)
	_ = q.Push(job)

	pollForStatus(t, s, "flaky-job", store.StatusSucceeded, 3*time.Second)

	finalJob, err := s.Get(ctx, "flaky-job")
	if err != nil {
		t.Fatalf("failed to get flaky job: %v", err)
	}
	if finalJob.Attempts != 2 {
		t.Fatalf("expected 2 attempts, got %d", finalJob.Attempts)
	}
}

// TestWorkerPool_MaxRetriesExceeded tests a job that fails continuously until max retries.
func TestWorkerPool_MaxRetriesExceeded(t *testing.T) {
	q := queue.New()
	s := store.NewMemoryStore()
	m := metrics.New(q.Len)

	cfg := PoolConfig{
		WorkerCount: 1,
		MaxRetries:  2,
		JobTimeout:  1 * time.Second,
		BaseBackoff: 10 * time.Millisecond,
	}
	pool := NewPool(cfg, q, s, m, nil)

	pool.RegisterHandler("always-fail", HandlerFunc(func(ctx context.Context, payload map[string]any) (any, error) {
		return nil, errors.New("permanent failure")
	}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool.Start(ctx)
	defer pool.Stop()

	job := &store.Job{
		ID:         "fail-job",
		Type:       "always-fail",
		Priority:   1,
		Status:     store.StatusQueued,
		MaxRetries: 2,
		CreatedAt:  time.Now().UTC(),
		UpdatedAt:  time.Now().UTC(),
	}
	_ = s.Create(ctx, job)
	_ = q.Push(job)

	pollForStatus(t, s, "fail-job", store.StatusFailed, 3*time.Second)

	finalJob, _ := s.Get(ctx, "fail-job")
	if finalJob.Attempts != 2 {
		t.Fatalf("expected 2 attempts, got %d", finalJob.Attempts)
	}
	if finalJob.Error == "" {
		t.Fatal("expected error message recorded on job, got empty string")
	}
}

// TestWorkerPool_JobTimeout tests that long-running jobs are cancelled when exceeding JobTimeout.
func TestWorkerPool_JobTimeout(t *testing.T) {
	q := queue.New()
	s := store.NewMemoryStore()
	m := metrics.New(q.Len)

	cfg := PoolConfig{
		WorkerCount: 1,
		MaxRetries:  1, // Only 1 attempt to fail immediately on timeout
		JobTimeout:  30 * time.Millisecond,
		BaseBackoff: 5 * time.Millisecond,
	}
	pool := NewPool(cfg, q, s, m, nil)

	pool.RegisterHandler("hang", HandlerFunc(func(ctx context.Context, payload map[string]any) (any, error) {
		select {
		case <-time.After(500 * time.Millisecond):
			return "too-late", nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool.Start(ctx)
	defer pool.Stop()

	job := &store.Job{
		ID:         "hang-job",
		Type:       "hang",
		Priority:   1,
		Status:     store.StatusQueued,
		MaxRetries: 1,
		CreatedAt:  time.Now().UTC(),
		UpdatedAt:  time.Now().UTC(),
	}
	_ = s.Create(ctx, job)
	_ = q.Push(job)

	pollForStatus(t, s, "hang-job", store.StatusFailed, 2*time.Second)
}

// pollForStatus helper repeatedly checks job status until expected or timeout.
func pollForStatus(t *testing.T, s store.JobStore, jobID string, expected store.JobStatus, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		j, err := s.Get(context.Background(), jobID)
		if err == nil && j.Status == expected {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	j, _ := s.Get(context.Background(), jobID)
	t.Fatalf("timed out waiting for job %s to reach %s; current status: %s", jobID, expected, j.Status)
}
