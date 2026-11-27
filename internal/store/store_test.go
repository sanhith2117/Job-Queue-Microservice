package store

import (
	"context"
	"testing"
	"time"
)

// TestMemoryStore demonstrates unit testing of JobStore implementations.
func TestMemoryStore(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()

	job1 := &Job{
		ID:         "job-1",
		Type:       "echo",
		Payload:    map[string]any{"msg": "hello"},
		Priority:   5,
		Status:     StatusQueued,
		CreatedAt:  time.Now().UTC(),
		UpdatedAt:  time.Now().UTC(),
		MaxRetries: 3,
	}

	// 1. Create
	if err := store.Create(ctx, job1); err != nil {
		t.Fatalf("unexpected error creating job: %v", err)
	}

	// Duplicate create should fail
	if err := store.Create(ctx, job1); err == nil {
		t.Fatal("expected error on duplicate ID, got nil")
	}

	// 2. Get
	fetched, err := store.Get(ctx, "job-1")
	if err != nil {
		t.Fatalf("unexpected error fetching job: %v", err)
	}
	if fetched.ID != "job-1" || fetched.Status != StatusQueued {
		t.Fatalf("unexpected job state: %+v", fetched)
	}

	// Get non-existent
	if _, err := store.Get(ctx, "non-existent"); err != ErrJobNotFound {
		t.Fatalf("expected ErrJobNotFound, got %v", err)
	}

	// 3. Update
	now := time.Now().UTC()
	fetched.Status = StatusRunning
	fetched.StartedAt = &now
	if err := store.Update(ctx, fetched); err != nil {
		t.Fatalf("unexpected error updating job: %v", err)
	}

	updated, err := store.Get(ctx, "job-1")
	if err != nil {
		t.Fatalf("unexpected error fetching updated job: %v", err)
	}
	if updated.Status != StatusRunning || updated.StartedAt == nil {
		t.Fatalf("expected StatusRunning, got %s", updated.Status)
	}

	// 4. List with filter
	job2 := &Job{
		ID:        "job-2",
		Type:      "sleep",
		Priority:  1,
		Status:    StatusSucceeded,
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
	}
	_ = store.Create(ctx, job2)

	allJobs, err := store.List(ctx, "")
	if err != nil || len(allJobs) != 2 {
		t.Fatalf("expected 2 jobs, got %d (err: %v)", len(allJobs), err)
	}

	runningJobs, err := store.List(ctx, string(StatusRunning))
	if err != nil || len(runningJobs) != 1 {
		t.Fatalf("expected 1 running job, got %d (err: %v)", len(runningJobs), err)
	}
	if runningJobs[0].ID != "job-1" {
		t.Fatalf("expected job-1, got %s", runningJobs[0].ID)
	}
}
