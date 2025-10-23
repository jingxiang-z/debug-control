package policy

// Evaluator enforces RBAC and policy decisions for requests.
type Evaluator struct{}

// New creates a new policy evaluator.
func New() *Evaluator {
    return &Evaluator{}
}
