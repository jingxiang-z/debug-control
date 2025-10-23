package server

// Service exposes the agent's gRPC handlers.
type Service struct{}

// New creates a new Service instance.
func New() *Service {
    return &Service{}
}
