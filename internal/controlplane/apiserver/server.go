package apiserver

// Server hosts the control-plane gRPC API.
type Server struct{}

// New creates a new Server instance.
func New() *Server {
	return &Server{}
}
