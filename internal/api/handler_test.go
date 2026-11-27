package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sanhith2117/Job-Queue-Microservice/internal/metrics"
	"github.com/sanhith2117/Job-Queue-Microservice/internal/queue"
	"github.com/sanhith2117/Job-Queue-Microservice/internal/store"
	"github.com/sanhith2117/Job-Queue-Microservice/internal/worker"
)

// setupTestServer creates a test server and underlying dependencies.
func setupTestServer() (*Server, store.JobStore, *queue.PriorityQueue) {
	q := queue.New()
	s := store.NewMemoryStore()
	m := metrics.New(q.Len)
	p := worker.NewPool(worker.PoolConfig{
		WorkerCount: 1,
		MaxRetries:  1,
		JobTimeout:  time.Second,
		BaseBackoff: 10 * time.Millisecond,
	}, q, s, m, nil)

	srv := NewServer(q, s, p, m, nil)
	return srv, s, q
}

func TestAPI_CreateJob(t *testing.T) {
	srv, _, _ := setupTestServer()

	// 1. Successful submission
	body := []byte(`{"type":"echo","payload":{"message":"test payload"},"priority":10}`)
	req := httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	srv.Handler().ServeHTTP(w, req)

	if w.Code != http.StatusCreated {
		t.Fatalf("expected status 201 Created, got %d: %s", w.Code, w.Body.String())
	}

	var resp CreateJobResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if resp.ID == "" || resp.Status != store.StatusQueued {
		t.Fatalf("unexpected response content: %+v", resp)
	}

	// 2. Missing type
	invalidBody := []byte(`{"payload":{},"priority":5}`)
	req = httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewReader(invalidBody))
	w = httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400 Bad Request, got %d", w.Code)
	}

	// 3. Unsupported job type
	unsupportedBody := []byte(`{"type":"unknown-type","payload":{}}`)
	req = httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewReader(unsupportedBody))
	w = httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400 Bad Request for unsupported type, got %d", w.Code)
	}

	// 4. Malformed JSON
	malformedBody := []byte(`{invalid-json`)
	req = httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewReader(malformedBody))
	w = httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400 Bad Request for malformed JSON, got %d", w.Code)
	}
}

func TestAPI_GetJob(t *testing.T) {
	srv, s, _ := setupTestServer()

	job := &store.Job{
		ID:        "job-xyz",
		Type:      "echo",
		Status:    store.StatusRunning,
		Priority:  3,
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
	}
	_ = s.Create(reqContext(), job)

	// Existing job
	req := httptest.NewRequest(http.MethodGet, "/jobs/job-xyz", nil)
	w := httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", w.Code)
	}

	var fetched store.Job
	if err := json.NewDecoder(w.Body).Decode(&fetched); err != nil {
		t.Fatalf("failed to decode job: %v", err)
	}
	if fetched.ID != "job-xyz" || fetched.Status != store.StatusRunning {
		t.Fatalf("unexpected fetched job: %+v", fetched)
	}

	// Non-existing job
	req = httptest.NewRequest(http.MethodGet, "/jobs/does-not-exist", nil)
	w = httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusNotFound {
		t.Fatalf("expected 404 Not Found, got %d", w.Code)
	}
}

func TestAPI_ListJobs(t *testing.T) {
	srv, s, _ := setupTestServer()

	_ = s.Create(reqContext(), &store.Job{ID: "j1", Status: store.StatusQueued, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()})
	_ = s.Create(reqContext(), &store.Job{ID: "j2", Status: store.StatusSucceeded, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()})

	// List all
	req := httptest.NewRequest(http.MethodGet, "/jobs", nil)
	w := httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", w.Code)
	}

	var allJobs []store.Job
	if err := json.NewDecoder(w.Body).Decode(&allJobs); err != nil {
		t.Fatalf("failed to decode list: %v", err)
	}
	if len(allJobs) != 2 {
		t.Fatalf("expected 2 jobs, got %d", len(allJobs))
	}

	// Filter by status
	req = httptest.NewRequest(http.MethodGet, "/jobs?status=queued", nil)
	w = httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", w.Code)
	}

	var queuedJobs []store.Job
	_ = json.NewDecoder(w.Body).Decode(&queuedJobs)
	if len(queuedJobs) != 1 || queuedJobs[0].ID != "j1" {
		t.Fatalf("expected 1 queued job, got %d", len(queuedJobs))
	}
}

func TestAPI_HealthAndMetrics(t *testing.T) {
	srv, _, _ := setupTestServer()

	// Healthz
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	w := httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "ok") {
		t.Fatalf("unexpected healthz response: %s", w.Body.String())
	}

	// Readyz
	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	w = httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "ready") {
		t.Fatalf("unexpected readyz response: %s", w.Body.String())
	}

	// Metrics
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	w = httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for metrics, got %d", w.Code)
	}
	metricsOutput := w.Body.String()
	if !strings.Contains(metricsOutput, "jobqueue_jobs_submitted_total") ||
		!strings.Contains(metricsOutput, "jobqueue_queue_depth") {
		t.Fatalf("metrics output missing expected prometheus keys:\n%s", metricsOutput)
	}
}

func reqContext() context.Context {
	return context.Background()
}
