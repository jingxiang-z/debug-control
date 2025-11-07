package policy

// Evaluator enforces RBAC and policy decisions for requests.
type Evaluator struct{}

// New creates a new policy evaluator.
func New() *Evaluator {
	return &Evaluator{}
}

// TODO: Implement authentication and authorization logic:
// - AuthenticateUser(ctx, bearerToken) - TokenReview API
// - LoadPolicyForMachine(machineID) - Load from K8s API
// - ResolveRole(userInfo, policy) - Match roleBindings
// - AuthorizeExec(role, command, limits) - Check allow/deny lists
// - AuthorizeLogs(role, source, limits) - Check log access
