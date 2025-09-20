package providers

import (
	"context"
	"fmt"
	"time"

	"Wealthy/interfaces"
)

// ConsoleEmailProvider implements EmailProvider for console output (testing)
type ConsoleEmailProvider struct {
	name      string
	rateLimit int
}

// NewConsoleEmailProvider creates a new console email provider
func NewConsoleEmailProvider(name string, rateLimit int) *ConsoleEmailProvider {
	return &ConsoleEmailProvider{
		name:      name,
		rateLimit: rateLimit,
	}
}

// SendEmail prints email details to console
func (c *ConsoleEmailProvider) SendEmail(ctx context.Context, email interfaces.Email) error {
	fmt.Printf("[%s] Sending email to %s with subject '%s' and body '%s'\n",
		c.name, email.To, email.Subject, email.Body)

	// Simulate some processing time
	time.Sleep(10 * time.Millisecond)
	return nil
}

// GetName returns the provider name
func (c *ConsoleEmailProvider) GetName() string {
	return c.name
}

// GetRateLimit returns the rate limit
func (c *ConsoleEmailProvider) GetRateLimit() int {
	return c.rateLimit
}

// SMTPEmailProvider implements EmailProvider for SMTP (placeholder)
type SMTPEmailProvider struct {
	name      string
	rateLimit int
	host      string
	port      int
	username  string
	password  string
}

// NewSMTPEmailProvider creates a new SMTP email provider
func NewSMTPEmailProvider(name, host string, port int, username, password string, rateLimit int) *SMTPEmailProvider {
	return &SMTPEmailProvider{
		name:      name,
		rateLimit: rateLimit,
		host:      host,
		port:      port,
		username:  username,
		password:  password,
	}
}

// SendEmail sends email via SMTP (placeholder implementation)
func (s *SMTPEmailProvider) SendEmail(ctx context.Context, email interfaces.Email) error {
	// In a real implementation, this would use net/smtp or a library like gomail
	fmt.Printf("[%s] SMTP: Sending email to %s via %s:%d\n",
		s.name, email.To, s.host, s.port)

	// Simulate SMTP processing time
	time.Sleep(50 * time.Millisecond)
	return nil
}

// GetName returns the provider name
func (s *SMTPEmailProvider) GetName() string {
	return s.name
}

// GetRateLimit returns the rate limit
func (s *SMTPEmailProvider) GetRateLimit() int {
	return s.rateLimit
}

// SendGridEmailProvider implements EmailProvider for SendGrid (placeholder)
type SendGridEmailProvider struct {
	name      string
	rateLimit int
	apiKey    string
}

// NewSendGridEmailProvider creates a new SendGrid email provider
func NewSendGridEmailProvider(name, apiKey string, rateLimit int) *SendGridEmailProvider {
	return &SendGridEmailProvider{
		name:      name,
		rateLimit: rateLimit,
		apiKey:    apiKey,
	}
}

// SendEmail sends email via SendGrid (placeholder implementation)
func (sg *SendGridEmailProvider) SendEmail(ctx context.Context, email interfaces.Email) error {
	// In a real implementation, this would use SendGrid's API
	fmt.Printf("[%s] SendGrid: Sending email to %s with API key %s...\n",
		sg.name, email.To, sg.apiKey[:8]+"...")

	// Simulate API call processing time
	time.Sleep(30 * time.Millisecond)
	return nil
}

// GetName returns the provider name
func (sg *SendGridEmailProvider) GetName() string {
	return sg.name
}

// GetRateLimit returns the rate limit
func (sg *SendGridEmailProvider) GetRateLimit() int {
	return sg.rateLimit
}
