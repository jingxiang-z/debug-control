package dispatcher

// Dispatcher routes requests to connected agents.
type Dispatcher struct{}

// New creates a new Dispatcher.
func New() *Dispatcher {
    return &Dispatcher{}
}
