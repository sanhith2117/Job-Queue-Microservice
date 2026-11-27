package queue

import (
	"container/heap"
	"context"
	"errors"
	"sync"

	"github.com/sanhith2117/Job-Queue-Microservice/internal/store"
)

// ErrQueueClosed is returned when an operation is performed on a closed queue.
var ErrQueueClosed = errors.New("queue is closed")

// item wraps a store.Job with internal metadata for container/heap.
type item struct {
	job      *store.Job
	priority int
	seq      uint64 // Insertion sequence number for stable FIFO tie-breaking
	index    int    // Required by container/heap to maintain heap invariants
}

// priorityHeap implements heap.Interface for items.
// In Go, container/heap requires 5 methods: Len, Less, Swap, Push, Pop.
type priorityHeap []*item

func (h priorityHeap) Len() int {
	return len(h)
}

// Less defines priority ordering. Higher priority jobs come first.
// If priorities are equal, the lower sequence number (earlier insertion) comes first (FIFO).
func (h priorityHeap) Less(i, j int) bool {
	if h[i].priority == h[j].priority {
		return h[i].seq < h[j].seq // Stable FIFO tie-breaking
	}
	return h[i].priority > h[j].priority // Max-heap behavior: higher priority first
}

func (h priorityHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

// Push adds an item. container/heap passes an interface{} (any in modern Go).
func (h *priorityHeap) Push(x any) {
	n := len(*h)
	it := x.(*item)
	it.index = n
	*h = append(*h, it)
}

// Pop removes and returns the highest-priority item.
func (h *priorityHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	old[n-1] = nil // Avoid memory leak
	it.index = -1
	*h = old[0 : n-1]
	return it
}

// PriorityQueue is a thread-safe priority queue designed for concurrent worker access.
// It wraps priorityHeap with a mutex and notification mechanism for context-aware blocking.
type PriorityQueue struct {
	mu     sync.Mutex
	items  priorityHeap
	seq    uint64
	notify chan struct{}
	closed bool
}

// New creates an initialized PriorityQueue.
func New() *PriorityQueue {
	pq := &PriorityQueue{
		items:  make(priorityHeap, 0),
		notify: make(chan struct{}, 1),
	}
	heap.Init(&pq.items)
	return pq
}

// Push adds a job to the priority queue in a thread-safe manner and wakes a waiting worker.
func (pq *PriorityQueue) Push(job *store.Job) error {
	pq.mu.Lock()
	defer pq.mu.Unlock()

	if pq.closed {
		return ErrQueueClosed
	}

	it := &item{
		job:      job,
		priority: job.Priority,
		seq:      pq.seq,
	}
	pq.seq++

	heap.Push(&pq.items, it)

	// Non-blocking notification to wake waiting workers
	select {
	case pq.notify <- struct{}{}:
	default:
	}

	return nil
}

// Pop waits for and retrieves the next highest-priority job.
// It supports context cancellation, allowing graceful worker shutdown.
func (pq *PriorityQueue) Pop(ctx context.Context) (*store.Job, error) {
	for {
		pq.mu.Lock()
		if pq.closed {
			pq.mu.Unlock()
			return nil, ErrQueueClosed
		}

		if len(pq.items) > 0 {
			it := heap.Pop(&pq.items).(*item)

			// If there are more items remaining, signal again so another worker can wake
			if len(pq.items) > 0 {
				select {
				case pq.notify <- struct{}{}:
				default:
				}
			}
			pq.mu.Unlock()
			return it.job, nil
		}
		pq.mu.Unlock()

		// Wait for an item to be pushed, queue closure, or context cancellation
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-pq.notify:
			// Woken up: loop back, lock, and re-check items
		}
	}
}

// Len returns the current number of elements in the queue.
func (pq *PriorityQueue) Len() int {
	pq.mu.Lock()
	defer pq.mu.Unlock()
	return len(pq.items)
}

// Close closes the queue and unblocks all waiting Pop callers.
func (pq *PriorityQueue) Close() {
	pq.mu.Lock()
	defer pq.mu.Unlock()

	if !pq.closed {
		pq.closed = true
		close(pq.notify)
	}
}
