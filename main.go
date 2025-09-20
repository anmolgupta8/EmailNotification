package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"
)

func sendEmail(emailId string, title string, content string) {
	// Send email to emailId
	fmt.Printf("Sending email to %s with title %s and content %s\n", emailId, title, content)
}

func processEmail(email Email, wg *sync.WaitGroup) {
	defer wg.Done()
	// fmt.Printf("Processing email: %s\n", emailId)
	sendEmail(email.emailId, email.title, email.content)
	time.Sleep(20 * time.Millisecond)
}

type Email struct {
	emailId string
	title   string
	content string
}

func main() {
	var (
		wg sync.WaitGroup
	)
	// Fetch emails from emails.txt
	file, err := os.Open("emails.txt")
	if err != nil {
		fmt.Printf("Failed to open emails.txt: %v", err)
		return
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		emailId := strings.TrimSpace(scanner.Text())
		if emailId == "" {
			continue // Skip empty lines
		}
		email := Email{
			emailId: emailId,
			title:   "Hello",
			content: "World",
		}
		wg.Add(1)
		go processEmail(email, &wg)
	}

	if err := scanner.Err(); err != nil {
		fmt.Printf("Error reading emails.txt: %v", err)
		return
	}

	// Wait for all goroutines to complete
	wg.Wait()

	// Process each email
	// for _, email := range emails {
	// 	processEmail(email)
	// }

}

// main ==> G1, G2, .. No Of emails