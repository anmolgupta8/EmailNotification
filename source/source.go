package source

const (
	SourceFile = "file"
	SourceDatabase = "database"
	SourceAPI = "api"
)

// create an interface for the Source struct
type SourceService interface {
	GetSourceName() string
}

// create a struct that implements the SourceService interface
type SourceServiceImpl struct {
	sourceName string
}

func (s *SourceServiceImpl) GetSourceName() string {
	return s.sourceName
}