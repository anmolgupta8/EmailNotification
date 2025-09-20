package providers

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"strings"

	"Wealthy/interfaces"
)

// FileEmailSourceProvider implements EmailSourceProvider for file-based email sources
type FileEmailSourceProvider struct {
	filePath string
	name     string
}

// NewFileEmailSourceProvider creates a new file-based email source provider
func NewFileEmailSourceProvider(filePath, name string) *FileEmailSourceProvider {
	return &FileEmailSourceProvider{
		filePath: filePath,
		name:     name,
	}
}

// GetEmails reads emails from a file
func (f *FileEmailSourceProvider) GetEmails(ctx context.Context) ([]interfaces.Email, error) {
	file, err := os.Open(f.filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open file %s: %w", f.filePath, err)
	}
	defer file.Close()

	var emails []interfaces.Email
	scanner := bufio.NewScanner(file)
	emailID := 1

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return emails, ctx.Err()
		default:
		}

		emailAddress := strings.TrimSpace(scanner.Text())
		if emailAddress == "" {
			continue // Skip empty lines
		}

		email := interfaces.Email{
			ID:      fmt.Sprintf("%s-%d", f.name, emailID),
			To:      emailAddress,
			Subject: "Hello from Wealthy",
			Body:    "Welcome to our email service!",
		}
		emails = append(emails, email)
		emailID++
	}

	if err := scanner.Err(); err != nil {
		return emails, fmt.Errorf("error reading file %s: %w", f.filePath, err)
	}

	return emails, nil
}

// GetName returns the provider name
func (f *FileEmailSourceProvider) GetName() string {
	return f.name
}

// MockEmailSourceProvider implements EmailSourceProvider for testing
type MockEmailSourceProvider struct {
	name   string
	emails []interfaces.Email
}

// NewMockEmailSourceProvider creates a new mock email source provider
func NewMockEmailSourceProvider(name string, emails []interfaces.Email) *MockEmailSourceProvider {
	return &MockEmailSourceProvider{
		name:   name,
		emails: emails,
	}
}

// GetEmails returns the mock emails
func (m *MockEmailSourceProvider) GetEmails(ctx context.Context) ([]interfaces.Email, error) {
	return m.emails, nil
}

// GetName returns the provider name
func (m *MockEmailSourceProvider) GetName() string {
	return m.name
}
