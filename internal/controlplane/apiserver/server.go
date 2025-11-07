package apiserver

// Server hosts the control-plane gRPC API.
// TODO: Add authentication and authorization flow:
// 1. Extract bearer token from gRPC metadata
// 2. Authenticate user via TokenReview
// 3. Load policy for target machine
// 4. Resolve user's role
// 5. Authorize operation and clamp limits
// 6. Dispatch with actor/role in request
type Server struct{}

// New creates a new Server instance.
func New() *Server {
	return &Server{}
}
