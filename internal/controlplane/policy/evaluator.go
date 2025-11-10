package policy

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jingxiang-z/debug-control/internal/controlplane/k8sclient"
)

// Config defines dependencies for policy evaluation.
type Config struct {
	MachineClient k8sclient.MachineClient
	PolicyClient  k8sclient.PolicyClient

	// DefaultPolicyName is used when a machine does not specify spec.policyRef.
	DefaultPolicyName string

	// CacheTTL controls how long policy results are cached. Defaults to 30s.
	CacheTTL time.Duration

	Logger *slog.Logger
}

// Evaluator resolves policies for machines and caches results.
type Evaluator struct {
	machineClient k8sclient.MachineClient
	policyClient  k8sclient.PolicyClient
	defaultPolicy string
	cacheTTL      time.Duration
	logger        *slog.Logger

	mu    sync.RWMutex
	cache map[string]cachedPolicy
}

type cachedPolicy struct {
	policy  *k8sclient.Policy
	expires time.Time
}

// New creates a new policy evaluator.
func New(cfg Config) (*Evaluator, error) {
	if cfg.MachineClient == nil {
		return nil, fmt.Errorf("machine client is required")
	}
	if cfg.PolicyClient == nil {
		return nil, fmt.Errorf("policy client is required")
	}

	cacheTTL := cfg.CacheTTL
	if cacheTTL <= 0 {
		cacheTTL = 30 * time.Second
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	return &Evaluator{
		machineClient: cfg.MachineClient,
		policyClient:  cfg.PolicyClient,
		defaultPolicy: cfg.DefaultPolicyName,
		cacheTTL:      cacheTTL,
		logger:        logger.With("component", "policy-evaluator"),
		cache:         make(map[string]cachedPolicy),
	}, nil
}

// PolicyForMachine resolves the Policy referenced by a machine, applying the configured default if needed.
func (e *Evaluator) PolicyForMachine(ctx context.Context, machineID string) (*k8sclient.Policy, error) {
	if machineID == "" {
		return nil, fmt.Errorf("machine id is required")
	}

	machine, err := e.machineClient.Get(ctx, machineID)
	if err != nil {
		return nil, fmt.Errorf("failed to load machine %q: %w", machineID, err)
	}

	policyName := machine.Spec.PolicyRef
	if policyName == "" {
		policyName = e.defaultPolicy
	}
	if policyName == "" {
		return nil, fmt.Errorf("machine %q has no policyRef and no default policy configured", machineID)
	}

	return e.loadPolicy(ctx, policyName)
}

// Invalidate removes a cached policy entry (for tests or manual cache busting).
func (e *Evaluator) Invalidate(name string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.cache, name)
}

func (e *Evaluator) loadPolicy(ctx context.Context, name string) (*k8sclient.Policy, error) {
	if policy, ok := e.getCached(name); ok {
		return policy, nil
	}

	policy, err := e.policyClient.Get(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("failed to load policy %q: %w", name, err)
	}

	e.setCached(name, policy)
	return policy, nil
}

func (e *Evaluator) getCached(name string) (*k8sclient.Policy, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	entry, ok := e.cache[name]
	if !ok || time.Now().After(entry.expires) {
		return nil, false
	}
	return entry.policy, true
}

func (e *Evaluator) setCached(name string, policy *k8sclient.Policy) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.cache[name] = cachedPolicy{
		policy:  policy,
		expires: time.Now().Add(e.cacheTTL),
	}
}
