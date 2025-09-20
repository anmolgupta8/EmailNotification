package main

import (
	"fmt"

	// "Wealthy/interfaces"
	"Wealthy/providers"
	"Wealthy/service"
)

func main() {
	fmt.Println("Starting Wealthy Email Processing Service...")

	// Create email service
	emailService := service.NewEmailService()

	// Add email source providers
	fileSourceProvider := providers.NewFileEmailSourceProvider("emails2.txt", "file-source")
	emailService.AddSourceProvider(fileSourceProvider)

	// Add mock source provider for testing
	// mockEmails := []interfaces.Email{
	// 	{ID: "mock-1", To: "test1@example.com", Subject: "Test Email 1", Body: "This is a test email"},
	// 	{ID: "mock-2", To: "test2@example.com", Subject: "Test Email 2", Body: "This is another test email"},
	// }
	// mockSourceProvider := providers.NewMockEmailSourceProvider("mock-source", mockEmails)
	// emailService.AddSourceProvider(mockSourceProvider)

	// Add email providers with different rate limits
	consoleProvider := providers.NewConsoleEmailProvider("console", 10) // 10 emails per second
	emailService.AddEmailProvider(consoleProvider)

	smtpProvider := providers.NewSMTPEmailProvider("smtp", "smtp.gmail.com", 587, "user", "pass", 5) // 5 emails per second
	emailService.AddEmailProvider(smtpProvider)

	// sendGridProvider := providers.NewSendGridEmailProvider("sendgrid", "SG.test-api-key", 20) // 20 emails per second
	// emailService.AddEmailProvider(sendGridProvider)

	// Run the service with graceful shutdown
	emailService.RunWithGracefulShutdown()
}
