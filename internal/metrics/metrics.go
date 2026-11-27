package metrics

import (
	"fmt"
	"io"
	"sync/atomic"
)

// Metrics holds Prometheus-compatible telemetry for the microservice.
// Uses atomic primitives from sync/atomic for lock-free, race-safe counter increments.
type Metrics struct {
	JobsSubmitted atomic.Uint64
	JobsSucceeded atomic.Uint64
	JobsFailed    atomic.Uint64
	getQueueLen   func() int
}

// New initializes Metrics with a callback function to query the current queue length.
func New(queueLenFunc func() int) *Metrics {
	return &Metrics{
		getQueueLen: queueLenFunc,
	}
}

// IncSubmitted increments the count of submitted jobs.
func (m *Metrics) IncSubmitted() {
	m.JobsSubmitted.Add(1)
}

// IncSucceeded increments the count of successfully processed jobs.
func (m *Metrics) IncSucceeded() {
	m.JobsSucceeded.Add(1)
}

// IncFailed increments the count of failed jobs.
func (m *Metrics) IncFailed() {
	m.JobsFailed.Add(1)
}

// WritePrometheus serializes current metrics into standard Prometheus text exposition format.
// This allows scraping by Prometheus or any OpenTelemetry collector without external heavy SDKs.
func (m *Metrics) WritePrometheus(w io.Writer) {
	qLen := 0
	if m.getQueueLen != nil {
		qLen = m.getQueueLen()
	}

	fmt.Fprintf(w, "# HELP jobqueue_jobs_submitted_total Total number of background jobs submitted.\n")
	fmt.Fprintf(w, "# TYPE jobqueue_jobs_submitted_total counter\n")
	fmt.Fprintf(w, "jobqueue_jobs_submitted_total %d\n\n", m.JobsSubmitted.Load())

	fmt.Fprintf(w, "# HELP jobqueue_jobs_succeeded_total Total number of background jobs processed successfully.\n")
	fmt.Fprintf(w, "# TYPE jobqueue_jobs_succeeded_total counter\n")
	fmt.Fprintf(w, "jobqueue_jobs_succeeded_total %d\n\n", m.JobsSucceeded.Load())

	fmt.Fprintf(w, "# HELP jobqueue_jobs_failed_total Total number of background jobs that failed after max retries.\n")
	fmt.Fprintf(w, "# TYPE jobqueue_jobs_failed_total counter\n")
	fmt.Fprintf(w, "jobqueue_jobs_failed_total %d\n\n", m.JobsFailed.Load())

	fmt.Fprintf(w, "# HELP jobqueue_queue_depth Current number of jobs waiting in the priority queue.\n")
	fmt.Fprintf(w, "# TYPE jobqueue_queue_depth gauge\n")
	fmt.Fprintf(w, "jobqueue_queue_depth %d\n", qLen)
}
