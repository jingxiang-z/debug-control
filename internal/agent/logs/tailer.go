package logs

// Tailer streams log data from configured sources.
type Tailer struct{}

// New creates a new Tailer.
func New(sources []string) *Tailer {
    return &Tailer{}
}
