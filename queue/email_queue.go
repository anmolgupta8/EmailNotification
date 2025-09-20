package queue

import (
	"context"
	"fmt"
	"sync"
	"time"

	"Wealthy/interfaces"
)

// EmailJob represents a job in the queue
type EmailJob struct {
	ID          string
	Email       interfaces.Email
	Provider    interfaces.EmailProvider
	RetryCount  int
	MaxRetries  int
	CreatedAt   time.Time
	LastAttempt time.Time
	NextAttempt time.Time
}

// EmailQueue manages email jobs with priority and retry logic
type EmailQueue struct {
	jobs      chan EmailJob
	retryJobs chan EmailJob
	mu        sync.RWMutex
	stats     QueueStats
	ctx       context.Context
	cancel    context.CancelFunc
}

// QueueStats tracks queue statistics
type QueueStats struct {
	TotalJobs     int64
	ProcessedJobs int64
	FailedJobs    int64
	RetryJobs     int64
	ActiveJobs    int64
}

// NewEmailQueue creates a new email queue
func NewEmailQueue(bufferSize int) *EmailQueue {
	ctx, cancel := context.WithCancel(context.Background())
	return &EmailQueue{
		jobs:      make(chan EmailJob, bufferSize),
		retryJobs: make(chan EmailJob, bufferSize),
		ctx:       ctx,
		cancel:    cancel,
	}
}

// Enqueue adds a job to the queue
func (eq *EmailQueue) Enqueue(job EmailJob) error {
	select {
	case eq.jobs <- job:
		eq.mu.Lock()
		eq.stats.TotalJobs++
		eq.stats.ActiveJobs++
		eq.mu.Unlock()
		return nil
	case <-eq.ctx.Done():
		return fmt.Errorf("queue is closed")
	default:
		return fmt.Errorf("queue is full")
	}
}

// EnqueueRetry adds a job to the retry queue
func (eq *EmailQueue) EnqueueRetry(job EmailJob) error {
	select {
	case eq.retryJobs <- job:
		eq.mu.Lock()
		eq.stats.RetryJobs++
		eq.mu.Unlock()
		return nil
	case <-eq.ctx.Done():
		return fmt.Errorf("retry queue is closed")
	default:
		return fmt.Errorf("retry queue is full")
	}
}

// Dequeue retrieves a job from the queue
func (eq *EmailQueue) Dequeue() (EmailJob, bool) {
	select {
	case job := <-eq.jobs:
		eq.mu.Lock()
		eq.stats.ActiveJobs--
		eq.mu.Unlock()
		return job, true
	case <-eq.ctx.Done():
		return EmailJob{}, false
	default:
		return EmailJob{}, false
	}
}

// DequeueRetry retrieves a job from the retry queue
func (eq *EmailQueue) DequeueRetry() (EmailJob, bool) {
	select {
	case job := <-eq.retryJobs:
		return job, true
	case <-eq.ctx.Done():
		return EmailJob{}, false
	default:
		return EmailJob{}, false
	}
}

// ProcessJobResult handles the result of a processed job
func (eq *EmailQueue) ProcessJobResult(job EmailJob, success bool, err error) {
	eq.mu.Lock()
	defer eq.mu.Unlock()

	if success {
		eq.stats.ProcessedJobs++
	} else {
		eq.stats.FailedJobs++

		// If we haven't exceeded max retries, schedule for retry
		if job.RetryCount < job.MaxRetries {
			job.RetryCount++
			job.LastAttempt = time.Now()
			// Exponential backoff: 2^retryCount seconds
			delay := time.Duration(1<<uint(job.RetryCount)) * time.Second
			job.NextAttempt = time.Now().Add(delay)

			// Schedule retry
			go func() {
				time.Sleep(delay)
				eq.EnqueueRetry(job)
			}()
		}
	}
}

// GetStats returns current queue statistics
func (eq *EmailQueue) GetStats() QueueStats {
	eq.mu.RLock()
	defer eq.mu.RUnlock()
	return eq.stats
}

// Close closes the queue
func (eq *EmailQueue) Close() {
	eq.cancel()
	close(eq.jobs)
	close(eq.retryJobs)
}

// IsClosed checks if the queue is closed
func (eq *EmailQueue) IsClosed() bool {
	select {
	case <-eq.ctx.Done():
		return true
	default:
		return false
	}
}
