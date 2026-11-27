package queue

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/sanhith2117/Job-Queue-Microservice/internal/store"
)

func TestPriorityQueue_TableDrivenOrdering(t *testing.T) {
	tests := []struct {
		name     string
		input    []*store.Job
		expected []string // Expected order of job IDs
	}{
		{
			name: "Strict Priority Ordering (higher priority first)",
			input: []*store.Job{
				{ID: "low", Priority: 1},
				{ID: "critical", Priority: 100},
				{ID: "medium", Priority: 10},
				{ID: "high", Priority: 50},
			},
			expected: []string{"critical", "high", "medium", "low"},
		},
		{
			name: "FIFO Tie-Breaking on Equal Priorities",
			input: []*store.Job{
				{ID: "tie1", Priority: 5},
				{ID: "tie2", Priority: 5},
				{ID: "tie3", Priority: 5},
			},
			expected: []string{"tie1", "tie2", "tie3"},
		},
		{
			name: "Mixed Priorities and Ties",
			input: []*store.Job{
				{ID: "p1-first", Priority: 1},
				{ID: "p10-first", Priority: 10},
				{ID: "p5-first", Priority: 5},
				{ID: "p10-second", Priority: 10},
				{ID: "p5-second", Priority: 5},
				{ID: "p1-second", Priority: 1},
			},
			expected: []string{
				"p10-first",
				"p10-second",
				"p5-first",
				"p5-second",
				"p1-first",
				"p1-second",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pq := New()

			for _, job := range tc.input {
				if err := pq.Push(job); err != nil {
					t.Fatalf("unexpected push error: %v", err)
				}
			}

			if pq.Len() != len(tc.input) {
				t.Fatalf("expected queue length %d, got %d", len(tc.input), pq.Len())
			}

			ctx := context.Background()
			var got []string
			for i := 0; i < len(tc.input); i++ {
				job, err := pq.Pop(ctx)
				if err != nil {
					t.Fatalf("unexpected pop error: %v", err)
				}
				got = append(got, job.ID)
			}

			for i := range tc.expected {
				if got[i] != tc.expected[i] {
					t.Errorf("at index %d: expected %s, got %s", i, tc.expected[i], got[i])
				}
			}
		})
	}
}

func TestPriorityQueue_ContextCancellationOnEmpty(t *testing.T) {
	pq := New()

	if pq.Len() != 0 {
		t.Errorf("expected empty queue to have length 0, got %d", pq.Len())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	job, err := pq.Pop(ctx)
	if err != context.DeadlineExceeded {
		t.Errorf("expected context.DeadlineExceeded on empty queue, got %v (job: %v)", err, job)
	}
}

func TestPriorityQueue_CloseUnblocksPop(t *testing.T) {
	pq := New()

	done := make(chan error, 1)
	go func() {
		_, err := pq.Pop(context.Background())
		done <- err
	}()

	time.Sleep(20 * time.Millisecond)
	pq.Close()

	select {
	case err := <-done:
		if err != ErrQueueClosed {
			t.Errorf("expected ErrQueueClosed after Close(), got %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Pop did not unblock after queue Close()")
	}

	// Pushing to closed queue returns error
	if err := pq.Push(&store.Job{ID: "closed"}); err != ErrQueueClosed {
		t.Errorf("expected ErrQueueClosed on Push after Close(), got %v", err)
	}
}

func TestPriorityQueue_ConcurrentAccess(t *testing.T) {
	pq := New()
	const numGoroutines = 10
	const itemsPerGoroutine = 30

	var wg sync.WaitGroup

	// Concurrently Push items
	wg.Add(numGoroutines)
	for i := 0; i < numGoroutines; i++ {
		go func(routineID int) {
			defer wg.Done()
			for j := 0; j < itemsPerGoroutine; j++ {
				_ = pq.Push(&store.Job{
					ID:       fmt.Sprintf("r%d_j%d", routineID, j),
					Priority: j % 5,
				})
			}
		}(i)
	}
	wg.Wait()

	totalExpected := numGoroutines * itemsPerGoroutine
	if pq.Len() != totalExpected {
		t.Fatalf("expected length %d after concurrent pushes, got %d", totalExpected, pq.Len())
	}

	// Concurrently Pop items
	var poppedCount sync.WaitGroup
	var countLock sync.Mutex
	totalPopped := 0

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	poppedCount.Add(numGoroutines)
	for i := 0; i < numGoroutines; i++ {
		go func() {
			defer poppedCount.Done()
			localCount := 0
			for {
				job, err := pq.Pop(ctx)
				if err != nil || job == nil {
					break
				}
				localCount++
				countLock.Lock()
				totalPopped++
				if totalPopped == totalExpected {
					pq.Close()
				}
				countLock.Unlock()
			}
		}()
	}
	poppedCount.Wait()

	if totalPopped != totalExpected {
		t.Errorf("expected total popped %d, got %d", totalExpected, totalPopped)
	}
}
