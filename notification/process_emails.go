package notification

type Email struct {
	emailId string
	title   string
	content string
}

// create an interface for the Email struct
type NotificationService interface {
	FetchEmailSource() string
	SendEmail(email Email)
}

// create a struct that implements the EmailService interface
type NotificationServiceImpl struct {
}