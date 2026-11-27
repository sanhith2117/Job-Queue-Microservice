package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrJobNotFound is returned when a requested job does not exist in the store.
// In Go, sentinel errors start with Err by convention.
var ErrJobNotFound = errors.New("job not found")

// JobStatus represents the lifecycle state of a background job.
type JobStatus string

const (
	StatusQueued    JobStatus = "queued"
	StatusRunning   JobStatus = "running"
	StatusSucceeded JobStatus = "succeeded"
	StatusFailed    JobStatus = "failed"
)

// Job represents a background task managed by the microservice.
// Struct tags like `json:"..."` inform encoding/json how to serialize/deserialize fields.
type Job struct {
	ID          string         `json:"id"`
	Type        string         `json:"type"`
	Payload     map[string]any `json:"payload"`
	Priority    int            `json:"priority"`
	Status      JobStatus      `json:"status"`
	Attempts    int            `json:"attempts"`
	MaxRetries  int            `json:"max_retries"`
	Result      any            `json:"result,omitempty"`
	Error       string         `json:"error,omitempty"`
	CreatedAt   time.Time      `json:"created_at"`
	UpdatedAt   time.Time      `json:"updated_at"`
	StartedAt   *time.Time     `json:"started_at,omitempty"`
	CompletedAt *time.Time     `json:"completed_at,omitempty"`
}

// JobStore defines the contract for job persistence.
// Interfaces in Go are satisfied implicitly; no "implements" keyword is required.
type JobStore interface {
	Create(ctx context.Context, job *Job) error
	Get(ctx context.Context, id string) (*Job, error)
	Update(ctx context.Context, job *Job) error
	List(ctx context.Context, statusFilter string) ([]*Job, error)
}

// MemoryStore is a thread-safe in-memory implementation of JobStore.
// In an interview, explain that sync.RWMutex allows concurrent readers but exclusive writers.
type MemoryStore struct {
	mu   sync.RWMutex
	jobs map[string]*Job
}

// NewMemoryStore initializes and returns a ready-to-use MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		jobs: make(map[string]*Job),
	}
}

// Create stores a new job. It returns an error if a job with the same ID already exists.
func (s *MemoryStore) Create(ctx context.Context, job *Job) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.jobs[job.ID]; exists {
		return fmt.Errorf("job with ID %q already exists", job.ID)
	}

	// Store a clone to prevent external mutation race conditions
	s.jobs[job.ID] = cloneJob(job)
	return nil
}

// Get retrieves a job by ID.
func (s *MemoryStore) Get(ctx context.Context, id string) (*Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	job, exists := s.jobs[id]
	if !exists {
		return nil, ErrJobNotFound
	}

	// Return a copy so caller cannot mutate stored state without Update()
	return cloneJob(job), nil
}

// Update updates an existing job. Returns ErrJobNotFound if not present.
func (s *MemoryStore) Update(ctx context.Context, job *Job) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.jobs[job.ID]; !exists {
		return ErrJobNotFound
	}

	job.UpdatedAt = time.Now().UTC()
	s.jobs[job.ID] = cloneJob(job)
	return nil
}

// List returns all jobs, optionally filtered by status if statusFilter is non-empty.
func (s *MemoryStore) List(ctx context.Context, statusFilter string) ([]*Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]*Job, 0, len(s.jobs))
	for _, job := range s.jobs {
		if statusFilter != "" && string(job.Status) != statusFilter {
			continue
		}
		result = append(result, cloneJob(job))
	}
	return result, nil
}

// cloneJob creates a shallow/safe copy of a Job to protect concurrent reads from writes.
func cloneJob(j *Job) *Job {
	if j == nil {
		return nil
	}
	copy := *j
	if j.StartedAt != nil {
		t := *j.StartedAt
		copy.StartedAt = &t
	}
	if j.CompletedAt != nil {
		t := *j.CompletedAt
		copy.CompletedAt = &t
	}
	return &copy
}
