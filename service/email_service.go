package service

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"Wealthy/interfaces"
	"Wealthy/queue"
	"Wealthy/worker"
)

// EmailService orchestrates the entire email processing system
type EmailService struct {
	sourceProviders []interfaces.EmailSourceProvider
	emailProviders  []interfaces.EmailProvider
	emailQueue      *queue.EmailQueue
	workerPool      *worker.WorkerPool
	ctx             context.Context
	cancel          context.CancelFunc
	wg              sync.WaitGroup
	processedEmails map[string]bool // Track processed email addresses
	mu              sync.RWMutex    // Protect processedEmails map
	providerIndex   int64           // For round-robin provider selection
	providerMu      sync.Mutex      // Protect providerIndex
}

// NewEmailService creates a new email service
func NewEmailService() *EmailService {
	ctx, cancel := context.WithCancel(context.Background())

	// Create queue with buffer size
	emailQueue := queue.NewEmailQueue(1000)

	// Create worker pool with 5 workers
	workerPool := worker.NewWorkerPool(5, emailQueue)

	return &EmailService{
		emailQueue:      emailQueue,
		workerPool:      workerPool,
		ctx:             ctx,
		cancel:          cancel,
		processedEmails: make(map[string]bool),
	}
}

// AddSourceProvider adds an email source provider
func (es *EmailService) AddSourceProvider(provider interfaces.EmailSourceProvider) {
	es.sourceProviders = append(es.sourceProviders, provider)
}

// AddEmailProvider adds an email provider
func (es *EmailService) AddEmailProvider(provider interfaces.EmailProvider) {
	es.emailProviders = append(es.emailProviders, provider)
}

// Start starts the email service
func (es *EmailService) Start() error {
	if len(es.emailProviders) == 0 {
		return fmt.Errorf("no email providers configured")
	}

	// Start worker pool
	es.workerPool.Start()

	// Start email fetching
	es.wg.Add(1)
	go es.fetchAndQueueEmails()

	// Start statistics reporting
	es.wg.Add(1)
	go es.reportStats()

	fmt.Println("Email service started successfully!")
	return nil
}

// Stop stops the email service
func (es *EmailService) Stop() {
	fmt.Println("Stopping email service...")
	es.cancel()
	es.workerPool.Stop()
	es.emailQueue.Close()
	es.wg.Wait()
	fmt.Println("Email service stopped.")
}

// fetchAndQueueEmails continuously fetches emails from source providers and queues them
func (es *EmailService) fetchAndQueueEmails() {
	defer es.wg.Done()

	for {
		select {
		case <-es.ctx.Done():
			return
		default:
			for _, sourceProvider := range es.sourceProviders {
				emails, err := sourceProvider.GetEmails(es.ctx)
				if err != nil {
					log.Printf("Error fetching emails from %s: %v", sourceProvider.GetName(), err)
					continue
				}

				// Queue emails for processing (with deduplication)
				for _, email := range emails {
					// Check if this email has already been processed
					es.mu.RLock()
					alreadyProcessed := es.processedEmails[email.To]
					es.mu.RUnlock()

					if alreadyProcessed {
						continue // Skip this email as it's already been processed
					}

					// Distribute emails across available providers
					provider := es.selectProvider()
					fmt.Printf("Selected provider: %s\n", provider.GetName())
					job := queue.EmailJob{
						ID:         fmt.Sprintf("%s-%d", email.ID, time.Now().UnixNano()),
						Email:      email,
						Provider:   provider,
						RetryCount: 0,
						MaxRetries: 3,
						CreatedAt:  time.Now(),
					}

					if err := es.emailQueue.Enqueue(job); err != nil {
						log.Printf("Error queuing email %s: %v", email.ID, err)
					} else {
						// Mark this email as processed
						es.mu.Lock()
						es.processedEmails[email.To] = true
						es.mu.Unlock()
						log.Printf("Queued email for %s (total processed: %d)", email.To, len(es.processedEmails))
					}
				}
			}

			// Wait before next fetch cycle
			time.Sleep(5 * time.Second)
		}
	}
}

// selectProvider selects an email provider using round-robin
func (es *EmailService) selectProvider() interfaces.EmailProvider {
	if len(es.emailProviders) == 0 {
		return nil
	}

	// Thread-safe round-robin selection
	es.providerMu.Lock()
	defer es.providerMu.Unlock()

	provider := es.emailProviders[es.providerIndex]
	es.providerIndex = (es.providerIndex + 1) % int64(len(es.emailProviders))

	return provider
}

// reportStats periodically reports service statistics
func (es *EmailService) reportStats() {
	defer es.wg.Done()

	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-es.ctx.Done():
			return
		case <-ticker.C:
			queueStats := es.emailQueue.GetStats()
			workerStats := es.workerPool.GetStats()

			fmt.Printf("\n=== Service Statistics ===\n")
			fmt.Printf("Queue Stats:\n")
			fmt.Printf("  Total Jobs: %d\n", queueStats.TotalJobs)
			fmt.Printf("  Processed: %d\n", queueStats.ProcessedJobs)
			fmt.Printf("  Failed: %d\n", queueStats.FailedJobs)
			fmt.Printf("  Retry Jobs: %d\n", queueStats.RetryJobs)
			fmt.Printf("  Active Jobs: %d\n", queueStats.ActiveJobs)

			fmt.Printf("Worker Stats:\n")
			totalProcessed := int64(0)
			totalFailed := int64(0)
			for i, stats := range workerStats {
				fmt.Printf("  Worker %d: Processed=%d, Failed=%d, Retried=%d\n",
					i+1, stats.JobsProcessed, stats.JobsFailed, stats.JobsRetried)
				totalProcessed += stats.JobsProcessed
				totalFailed += stats.JobsFailed
			}
			fmt.Printf("  Total Processed: %d, Total Failed: %d\n", totalProcessed, totalFailed)

			// Show deduplication stats
			es.mu.RLock()
			uniqueEmailsProcessed := len(es.processedEmails)
			es.mu.RUnlock()
			fmt.Printf("Deduplication Stats:\n")
			fmt.Printf("  Unique Emails Processed: %d\n", uniqueEmailsProcessed)
			fmt.Printf("========================\n\n")
		}
	}
}

// RunWithGracefulShutdown runs the service with graceful shutdown handling
func (es *EmailService) RunWithGracefulShutdown() {
	// Handle graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Start the service
	if err := es.Start(); err != nil {
		log.Fatalf("Failed to start email service: %v", err)
	}

	// Wait for shutdown signal
	<-sigChan
	fmt.Println("\nReceived shutdown signal...")
	es.Stop()
}
