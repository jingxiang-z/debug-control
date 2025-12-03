package policy

import (
	"context"
	"path/filepath"
	"strings"

	"github.com/jingxiang-z/debug-control/internal/auth"
	"github.com/jingxiang-z/debug-control/internal/controlplane/k8sclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const unknownActor = "unknown"

// ExecRequest captures the fields needed to authorize an exec invocation.
type ExecRequest struct {
	MachineID      string
	Command        string
	Args           []string
	TimeoutSec     uint32
	MaxOutputBytes uint64
}

// ExecAuthorization describes the enforced limits and metadata for an authorized exec.
type ExecAuthorization struct {
	Actor          string
	Role           string
	PolicyRevision string
	TimeoutSec     uint32
	MaxOutputBytes uint64
}

// LogsRequest captures the fields needed to authorize a log streaming invocation.
type LogsRequest struct {
	MachineID          string
	FilePath           string
	JournalUnit        string
	MaxBytes           uint64
	MaxDurationS       uint32
	MaxRateBytesPerSec uint64
}

// LogsAuthorization describes the enforced limits and metadata for authorized log access.
type LogsAuthorization struct {
	Actor              string
	Role               string
	PolicyRevision     string
	MaxBytes           uint64
	MaxDurationS       uint32
	MaxRateBytesPerSec uint64
}

// ExecAuthorizer authorizes exec requests.
type ExecAuthorizer interface {
	AuthorizeExec(ctx context.Context, claims *auth.Claims, req ExecRequest) (*ExecAuthorization, error)
}

// LogsAuthorizer authorizes log streaming requests.
type LogsAuthorizer interface {
	AuthorizeLogs(ctx context.Context, claims *auth.Claims, req LogsRequest) (*LogsAuthorization, error)
}

// AuthorizeExec validates that the provided request complies with policy and
// returns the enforced limits plus metadata for downstream dispatch.
func (e *Evaluator) AuthorizeExec(ctx context.Context, claims *auth.Claims, req ExecRequest) (*ExecAuthorization, error) {
	machineID := strings.TrimSpace(req.MachineID)
	if machineID == "" {
		return nil, status.Error(codes.InvalidArgument, "machine_id is required")
	}

	command := strings.TrimSpace(req.Command)
	if command == "" {
		return nil, status.Error(codes.InvalidArgument, "command is required")
	}

	policy, err := e.PolicyForMachine(ctx, machineID)
	if err != nil {
		return nil, err
	}
	if policy == nil {
		return nil, status.Errorf(codes.PermissionDenied, "no policy found for machine %q", machineID)
	}
	policyRev := strings.TrimSpace(policy.Spec.Revision)
	if policyRev == "" {
		policyRev = "unknown"
	}

	actor := unknownActor
	if claims != nil {
		if trimmed := strings.TrimSpace(claims.Actor()); trimmed != "" {
			actor = trimmed
		}
	}

	authz := &ExecAuthorization{
		Actor:          actor,
		PolicyRevision: policyRev,
	}

	if policy.Spec.EmergencyLockdown {
		return authz, status.Error(codes.PermissionDenied, "policy is in emergency lockdown")
	}

	roleName, err := resolveRoleName(policy, claims)
	if err != nil {
		return authz, err
	}

	role := roleByName(policy.Spec.Roles, roleName)
	if role == nil {
		return authz, status.Errorf(codes.PermissionDenied, "role %q is not defined in policy %q", roleName, policy.Name)
	}
	authz.Role = role.Name

	if !commandAllowed(command, role.Commands) {
		return authz, status.Errorf(codes.PermissionDenied, "command %q is not permitted for role %q", command, role.Name)
	}

	timeout, err := clampTimeout(req.TimeoutSec, role.Limits.MaxExecSec, role.Name, policy.Name)
	if err != nil {
		return authz, err
	}
	maxBytes, err := clampExecBytes(req.MaxOutputBytes, role.Limits.MaxExecBytes, role.Name, policy.Name)
	if err != nil {
		return authz, err
	}

	authz.TimeoutSec = timeout
	authz.MaxOutputBytes = maxBytes

	return authz, nil
}

func resolveRoleName(policy *k8sclient.Policy, claims *auth.Claims) (string, error) {
	if claims != nil {
		username := strings.TrimSpace(claims.Username)
		groupSet := make(map[string]struct{}, len(claims.Groups))
		for _, g := range claims.Groups {
			g = strings.TrimSpace(g)
			if g != "" {
				groupSet[g] = struct{}{}
			}
		}

		for _, binding := range policy.Spec.RoleBindings {
			role := strings.TrimSpace(binding.Role)
			if role == "" {
				continue
			}
			for _, subj := range binding.Subjects {
				name := strings.TrimSpace(subj.Name)
				if name == "" {
					continue
				}
				switch strings.ToLower(strings.TrimSpace(subj.Kind)) {
				case "user":
					if username != "" && username == name {
						return role, nil
					}
				case "group":
					if _, ok := groupSet[name]; ok {
						return role, nil
					}
				}
			}
		}
	}

	if policy.Spec.DefaultRole != "" {
		return policy.Spec.DefaultRole, nil
	}
	return "", status.Error(codes.PermissionDenied, "no matching role binding and no default role configured")
}

func roleByName(roles []k8sclient.PolicyRole, name string) *k8sclient.PolicyRole {
	for idx := range roles {
		if roles[idx].Name == name {
			return &roles[idx]
		}
	}
	return nil
}

func commandAllowed(command string, rules k8sclient.PolicyCommandRules) bool {
	if matchCommand(command, rules.Deny) {
		return false
	}
	return matchCommand(command, rules.Allow)
}

func matchCommand(command string, patterns []string) bool {
	if len(patterns) == 0 {
		return false
	}
	for _, pattern := range patterns {
		pattern = strings.TrimSpace(pattern)
		if pattern == "" {
			continue
		}
		if pattern == "*" {
			return true
		}
		if strings.EqualFold(command, pattern) {
			return true
		}
	}
	return false
}

func clampTimeout(requested uint32, limit int32, role, policy string) (uint32, error) {
	if limit <= 0 {
		return 0, status.Errorf(codes.PermissionDenied, "policy %q role %q maxExecSec must be > 0", policy, role)
	}
	max := uint32(limit)
	if requested == 0 || requested > max {
		return max, nil
	}
	return requested, nil
}

func clampExecBytes(requested uint64, limit int64, role, policy string) (uint64, error) {
	if limit <= 0 {
		return 0, status.Errorf(codes.PermissionDenied, "policy %q role %q maxExecBytes must be > 0", policy, role)
	}
	max := uint64(limit)
	if requested == 0 || requested > max {
		return max, nil
	}
	return requested, nil
}

// AuthorizeLogs validates that the provided log request complies with policy and
// returns the enforced limits plus metadata for downstream dispatch.
func (e *Evaluator) AuthorizeLogs(ctx context.Context, claims *auth.Claims, req LogsRequest) (*LogsAuthorization, error) {
	machineID := strings.TrimSpace(req.MachineID)
	if machineID == "" {
		return nil, status.Error(codes.InvalidArgument, "machine_id is required")
	}

	// Validate that exactly one source is provided
	hasFile := strings.TrimSpace(req.FilePath) != ""
	hasJournal := strings.TrimSpace(req.JournalUnit) != ""
	if !hasFile && !hasJournal {
		return nil, status.Error(codes.InvalidArgument, "either file_path or journal_unit must be specified")
	}
	if hasFile && hasJournal {
		return nil, status.Error(codes.InvalidArgument, "file_path and journal_unit are mutually exclusive")
	}

	policy, err := e.PolicyForMachine(ctx, machineID)
	if err != nil {
		return nil, err
	}
	if policy == nil {
		return nil, status.Errorf(codes.PermissionDenied, "no policy found for machine %q", machineID)
	}
	policyRev := strings.TrimSpace(policy.Spec.Revision)
	if policyRev == "" {
		policyRev = "unknown"
	}

	actor := unknownActor
	if claims != nil {
		if trimmed := strings.TrimSpace(claims.Actor()); trimmed != "" {
			actor = trimmed
		}
	}

	authz := &LogsAuthorization{
		Actor:          actor,
		PolicyRevision: policyRev,
	}

	if policy.Spec.EmergencyLockdown {
		return authz, status.Error(codes.PermissionDenied, "policy is in emergency lockdown")
	}

	roleName, err := resolveRoleName(policy, claims)
	if err != nil {
		return authz, err
	}

	role := roleByName(policy.Spec.Roles, roleName)
	if role == nil {
		return authz, status.Errorf(codes.PermissionDenied, "role %q is not defined in policy %q", roleName, policy.Name)
	}
	authz.Role = role.Name

	// Check log source permissions
	if hasFile {
		if !logPathAllowed(req.FilePath, role.Logs.AllowPaths) {
			return authz, status.Errorf(codes.PermissionDenied, "file path %q is not permitted for role %q", req.FilePath, role.Name)
		}
	} else {
		if !journalUnitAllowed(req.JournalUnit, role.Logs.AllowJournalUnits) {
			return authz, status.Errorf(codes.PermissionDenied, "journal unit %q is not permitted for role %q", req.JournalUnit, role.Name)
		}
	}

	// Clamp resource limits
	maxBytes, err := clampLogBytes(req.MaxBytes, role.Limits.MaxLogBytes, role.Name, policy.Name)
	if err != nil {
		return authz, err
	}

	maxRateBytes, err := clampLogRateBytes(req.MaxRateBytesPerSec, role.Limits.MaxLogRateBytesPerSec, role.Name, policy.Name)
	if err != nil {
		return authz, err
	}

	authz.MaxBytes = maxBytes
	authz.MaxRateBytesPerSec = maxRateBytes
	authz.MaxDurationS = req.MaxDurationS

	return authz, nil
}

// logPathAllowed checks if the file path matches any of the allowed patterns.
// Supports wildcards: "/**" matches any path recursively, "/*" matches one level.
func logPathAllowed(path string, patterns []string) bool {
	if len(patterns) == 0 {
		return false
	}

	path = strings.TrimSpace(path)
	if path == "" {
		return false
	}

	for _, pattern := range patterns {
		pattern = strings.TrimSpace(pattern)
		if pattern == "" {
			continue
		}

		// Exact match
		if pattern == path {
			return true
		}

		// Wildcard patterns
		matched, err := filepath.Match(pattern, path)
		if err == nil && matched {
			return true
		}

		// Handle "/**" recursive wildcard
		if strings.HasSuffix(pattern, "/**") {
			prefix := strings.TrimSuffix(pattern, "/**")
			if strings.HasPrefix(path, prefix) {
				return true
			}
		}

		// Handle "*" at the end (any suffix)
		if strings.HasSuffix(pattern, "/*") {
			prefix := strings.TrimSuffix(pattern, "/*")
			dir := filepath.Dir(path)
			if dir == prefix {
				return true
			}
		}
	}

	return false
}

// journalUnitAllowed checks if the journal unit matches any of the allowed patterns.
func journalUnitAllowed(unit string, patterns []string) bool {
	if len(patterns) == 0 {
		return false
	}

	unit = strings.TrimSpace(unit)
	if unit == "" {
		return false
	}

	for _, pattern := range patterns {
		pattern = strings.TrimSpace(pattern)
		if pattern == "" {
			continue
		}

		// Wildcard match
		if pattern == "*" {
			return true
		}

		// Exact match (case-insensitive for systemd units)
		if strings.EqualFold(unit, pattern) {
			return true
		}

		// Glob pattern match
		matched, err := filepath.Match(pattern, unit)
		if err == nil && matched {
			return true
		}
	}

	return false
}

func clampLogBytes(requested uint64, limit int64, role, policy string) (uint64, error) {
	if limit <= 0 {
		return 0, status.Errorf(codes.PermissionDenied, "policy %q role %q maxLogBytes must be > 0", policy, role)
	}
	max := uint64(limit)
	if requested == 0 || requested > max {
		return max, nil
	}
	return requested, nil
}

func clampLogRateBytes(requested uint64, limit int64, role, policy string) (uint64, error) {
	if limit <= 0 {
		return 0, status.Errorf(codes.PermissionDenied, "policy %q role %q maxLogRateBytesPerSec must be > 0", policy, role)
	}
	max := uint64(limit)
	if requested == 0 || requested > max {
		return max, nil
	}
	return requested, nil
}
