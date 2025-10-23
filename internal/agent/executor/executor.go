package executor

// Executor will run allow-listed diagnostic commands on the target host.
type Executor struct{}

// New creates a new Executor.
func New(allowList []string) *Executor {
    return &Executor{}
}
