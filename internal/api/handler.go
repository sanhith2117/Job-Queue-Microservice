package api

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/sanhith2117/Job-Queue-Microservice/internal/metrics"
	"github.com/sanhith2117/Job-Queue-Microservice/internal/queue"
	"github.com/sanhith2117/Job-Queue-Microservice/internal/store"
	"github.com/sanhith2117/Job-Queue-Microservice/internal/worker"
)

// Server encapsulates the HTTP API endpoints, dependencies, and router.
type Server struct {
	queue   *queue.PriorityQueue
	store   store.JobStore
	pool    *worker.Pool
	metrics *metrics.Metrics
	logger  *slog.Logger
	mux     *http.ServeMux
}

// CreateJobRequest is the expected JSON payload for POST /jobs.
type CreateJobRequest struct {
	Type     string         `json:"type"`
	Payload  map[string]any `json:"payload"`
	Priority int            `json:"priority"`
}

// CreateJobResponse is the JSON response returned by POST /jobs.
type CreateJobResponse struct {
	ID        string          `json:"id"`
	Status    store.JobStatus `json:"status"`
	CreatedAt time.Time       `json:"created_at"`
}

// NewServer configures routes and returns an initialized Server instance.
// Uses Go 1.22+ net/http pattern routing (e.g. "POST /jobs", "GET /jobs/{id}").
func NewServer(q *queue.PriorityQueue, s store.JobStore, p *worker.Pool, m *metrics.Metrics, l *slog.Logger) *Server {
	if l == nil {
		l = slog.Default()
	}

	srv := &Server{
		queue:   q,
		store:   s,
		pool:    p,
		metrics: m,
		logger:  l,
		mux:     http.NewServeMux(),
	}

	srv.registerRoutes()
	return srv
}

// Handler returns the underlying http.Handler with basic middleware.
func (s *Server) Handler() http.Handler {
	return s.loggingMiddleware(s.mux)
}

// registerRoutes sets up standard Go 1.22+ route patterns.
func (s *Server) registerRoutes() {
	s.mux.HandleFunc("POST /jobs", s.handleCreateJob)
	s.mux.HandleFunc("GET /jobs/{id}", s.handleGetJob)
	s.mux.HandleFunc("GET /jobs", s.handleListJobs)
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /readyz", s.handleReadyz)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
}

// handleCreateJob processes job submissions: POST /jobs.
func (s *Server) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	var req CreateJobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}

	if req.Type == "" {
		s.writeJSON(w, http.StatusBadRequest, map[string]string{"error": "'type' field is required"})
		return
	}

	if req.Payload == nil {
		req.Payload = make(map[string]any)
	}

	// Validate that a handler is registered for this job type
	if s.pool != nil {
		if _, exists := s.pool.GetHandler(req.Type); !exists {
			s.writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": fmt.Sprintf("unsupported job type %q", req.Type),
			})
			return
		}
	}

	now := time.Now().UTC()
	job := &store.Job{
		ID:        generateUUID(),
		Type:      req.Type,
		Payload:   req.Payload,
		Priority:  req.Priority,
		Status:    store.StatusQueued,
		CreatedAt: now,
		UpdatedAt: now,
	}

	if err := s.store.Create(r.Context(), job); err != nil {
		s.logger.Error("failed to create job in store", slog.String("error", err.Error()))
		s.writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to persist job"})
		return
	}

	if err := s.queue.Push(job); err != nil {
		s.logger.Error("failed to enqueue job", slog.String("error", err.Error()))
		s.writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "queue unavailable"})
		return
	}

	if s.metrics != nil {
		s.metrics.IncSubmitted()
	}

	s.logger.Info("job submitted", slog.String("id", job.ID), slog.String("type", job.Type), slog.Int("priority", job.Priority))

	resp := CreateJobResponse{
		ID:        job.ID,
		Status:    job.Status,
		CreatedAt: job.CreatedAt,
	}
	s.writeJSON(w, http.StatusCreated, resp)
}

// handleGetJob returns details of a single job: GET /jobs/{id}.
func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		s.writeJSON(w, http.StatusBadRequest, map[string]string{"error": "job ID is required"})
		return
	}

	job, err := s.store.Get(r.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			s.writeJSON(w, http.StatusNotFound, map[string]string{"error": "job not found"})
			return
		}
		s.writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal store error"})
		return
	}

	s.writeJSON(w, http.StatusOK, job)
}

// handleListJobs returns a list of jobs, with optional ?status= filter: GET /jobs.
func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	statusFilter := r.URL.Query().Get("status")

	jobs, err := s.store.List(r.Context(), statusFilter)
	if err != nil {
		s.writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to list jobs"})
		return
	}

	s.writeJSON(w, http.StatusOK, jobs)
}

// handleHealthz responds to Kubernetes liveness probes: GET /healthz.
func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// handleReadyz responds to Kubernetes readiness probes: GET /readyz.
func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	// Ready if queue is accepting jobs
	s.writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// handleMetrics exports metrics in Prometheus exposition text format: GET /metrics.
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if s.metrics != nil {
		s.metrics.WritePrometheus(w)
	}
}

// writeJSON is a helper for serializing JSON responses.
func (s *Server) writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

// loggingMiddleware provides lightweight HTTP request logging.
func (s *Server) loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		if r.URL.Path != "/healthz" && r.URL.Path != "/readyz" && r.URL.Path != "/metrics" {
			s.logger.Debug("http request handled",
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Duration("duration", time.Since(start)),
			)
		}
	})
}

// generateUUID produces a RFC 4122 compliant UUID v4 string using crypto/rand.
func generateUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = (b[6] & 0x0f) | 0x40 // Version 4
	b[8] = (b[8] & 0x3f) | 0x80 // Variant 10
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}
