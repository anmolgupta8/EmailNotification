package interfaces

import "context"

// Email represents an email message
type Email struct {
	ID      string
	To      string
	Subject string
	Body    string
}

// EmailSourceProvider defines the interface for email source providers
type EmailSourceProvider interface {
	// GetEmails fetches emails from the source
	GetEmails(ctx context.Context) ([]Email, error)
	// GetName returns the name of the provider
	GetName() string
}

// EmailProvider defines the interface for email sending providers
type EmailProvider interface {
	// SendEmail sends an email
	SendEmail(ctx context.Context, email Email) error
	// GetName returns the name of the provider
	GetName() string
	// GetRateLimit returns the rate limit for this provider (emails per second)
	GetRateLimit() int
}
