package worker

import (
	"context"
	"fmt"
	"sync"
	"time"

	"Wealthy/interfaces"
	"Wealthy/queue"
)

// RateLimiter handles rate limiting for email providers
type RateLimiter struct {
	limiters map[string]*time.Ticker
	mu       sync.RWMutex
}

// NewRateLimiter creates a new rate limiter
func NewRateLimiter() *RateLimiter {
	return &RateLimiter{
		limiters: make(map[string]*time.Ticker),
	}
}

// GetLimiter returns or creates a rate limiter for a provider
func (rl *RateLimiter) GetLimiter(provider interfaces.EmailProvider) *time.Ticker {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	providerName := provider.GetName()
	if ticker, exists := rl.limiters[providerName]; exists {
		return ticker
	}

	// Create a new ticker based on the provider's rate limit
	rateLimit := provider.GetRateLimit()
	if rateLimit <= 0 {
		rateLimit = 1 // Default to 1 email per second
	}

	interval := time.Second / time.Duration(rateLimit)
	ticker := time.NewTicker(interval)
	rl.limiters[providerName] = ticker

	return ticker
}

// Close closes all rate limiters
func (rl *RateLimiter) Close() {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	for _, ticker := range rl.limiters {
		ticker.Stop()
	}
}

// EmailWorker processes email jobs from the queue
type EmailWorker struct {
	id          int
	queue       *queue.EmailQueue
	rateLimiter *RateLimiter
	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	stats       WorkerStats
	mu          sync.RWMutex
}

// WorkerStats tracks worker statistics
type WorkerStats struct {
	JobsProcessed int64
	JobsFailed    int64
	JobsRetried   int64
	StartTime     time.Time
}

// NewEmailWorker creates a new email worker
func NewEmailWorker(id int, emailQueue *queue.EmailQueue) *EmailWorker {
	ctx, cancel := context.WithCancel(context.Background())
	return &EmailWorker{
		id:          id,
		queue:       emailQueue,
		rateLimiter: NewRateLimiter(),
		ctx:         ctx,
		cancel:      cancel,
		stats: WorkerStats{
			StartTime: time.Now(),
		},
	}
}

// Start begins processing jobs
func (w *EmailWorker) Start() {
	w.wg.Add(1)
	go w.processJobs()
}

// Stop stops the worker
func (w *EmailWorker) Stop() {
	w.cancel()
	w.wg.Wait()
	w.rateLimiter.Close()
}

// processJobs continuously processes jobs from the queue
func (w *EmailWorker) processJobs() {
	defer w.wg.Done()

	for {
		select {
		case <-w.ctx.Done():
			return
		default:
			// Try to get a job from the main queue first
			job, found := w.queue.Dequeue()
			if !found {
				// If no job in main queue, try retry queue
				job, found = w.queue.DequeueRetry()
				if !found {
					// No jobs available, wait a bit
					time.Sleep(100 * time.Millisecond)
					continue
				}
			}

			w.processJob(job)
		}
	}
}

// processJob processes a single email job
func (w *EmailWorker) processJob(job queue.EmailJob) {
	// Apply rate limiting
	limiter := w.rateLimiter.GetLimiter(job.Provider)
	select {
	case <-limiter.C:
		// Rate limit tick received, proceed with sending
	case <-w.ctx.Done():
		// Worker is stopping, re-enqueue the job
		w.queue.EnqueueRetry(job)
		return
	}

	// Attempt to send the email
	ctx, cancel := context.WithTimeout(w.ctx, 30*time.Second)
	defer cancel()

	err := job.Provider.SendEmail(ctx, job.Email)
	success := err == nil

	if !success {
		fmt.Printf("Worker %d: Failed to send email to %s: %v (retry %d/%d)\n",
			w.id, job.Email.To, err, job.RetryCount, job.MaxRetries)
	} else {
		fmt.Printf("Worker %d: Successfully sent email to %s\n",
			w.id, job.Email.To)
	}

	// Update worker stats
	w.mu.Lock()
	if success {
		w.stats.JobsProcessed++
	} else {
		w.stats.JobsFailed++
		if job.RetryCount < job.MaxRetries {
			w.stats.JobsRetried++
		}
	}
	w.mu.Unlock()

	// Report result to queue
	w.queue.ProcessJobResult(job, success, err)
}

// GetStats returns worker statistics
func (w *EmailWorker) GetStats() WorkerStats {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.stats
}

// WorkerPool manages multiple workers
type WorkerPool struct {
	workers []*EmailWorker
	queue   *queue.EmailQueue
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewWorkerPool creates a new worker pool
func NewWorkerPool(numWorkers int, emailQueue *queue.EmailQueue) *WorkerPool {
	ctx, cancel := context.WithCancel(context.Background())

	workers := make([]*EmailWorker, numWorkers)
	for i := range numWorkers {
		workers[i] = NewEmailWorker(i+1, emailQueue)
	}

	return &WorkerPool{
		workers: workers,
		queue:   emailQueue,
		ctx:     ctx,
		cancel:  cancel,
	}
}

// Start starts all workers in the pool
func (wp *WorkerPool) Start() {
	for _, worker := range wp.workers {
		worker.Start()
	}
}

// Stop stops all workers in the pool
func (wp *WorkerPool) Stop() {
	wp.cancel()
	for _, worker := range wp.workers {
		worker.Stop()
	}
}

// GetStats returns statistics for all workers
func (wp *WorkerPool) GetStats() []WorkerStats {
	stats := make([]WorkerStats, len(wp.workers))
	for i, worker := range wp.workers {
		stats[i] = worker.GetStats()
	}
	return stats
}
