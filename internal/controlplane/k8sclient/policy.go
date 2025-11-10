package k8sclient

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

var (
	policyGVR = schema.GroupVersionResource{
		Group:    "debugcontrol.io",
		Version:  "v1",
		Resource: "policies",
	}
)

// Policy represents an authorization policy CRD.
type Policy struct {
	Name      string
	Spec      PolicySpec
	CreatedAt time.Time
}

// PolicySpec captures role definitions and bindings.
type PolicySpec struct {
	Revision          string              `json:"revision"`
	Roles             []PolicyRole        `json:"roles"`
	RoleBindings      []PolicyRoleBinding `json:"roleBindings"`
	DefaultRole       string              `json:"defaultRole"`
	EmergencyLockdown bool                `json:"emergencyLockdown"`
}

// PolicyRole defines command/log permissions for a role.
type PolicyRole struct {
	Name        string             `json:"name"`
	Description string             `json:"description"`
	Commands    PolicyCommandRules `json:"commands"`
	Logs        PolicyLogRules     `json:"logs"`
	Limits      PolicyLimits       `json:"limits"`
}

// PolicyCommandRules captures allow/deny lists.
type PolicyCommandRules struct {
	Allow []string `json:"allow"`
	Deny  []string `json:"deny"`
}

// PolicyLogRules captures log access allow lists.
type PolicyLogRules struct {
	AllowPaths        []string `json:"allowPaths"`
	AllowJournalUnits []string `json:"allowJournalUnits"`
}

// PolicyLimits defines per-role resource limits.
type PolicyLimits struct {
	MaxExecSec            int32 `json:"maxExecSec"`
	MaxExecBytes          int64 `json:"maxExecBytes"`
	MaxLogBytes           int64 `json:"maxLogBytes"`
	MaxLogRateBytesPerSec int64 `json:"maxLogRateBytesPerSec"`
}

// PolicyRoleBinding maps identities to roles.
type PolicyRoleBinding struct {
	Role     string          `json:"role"`
	Subjects []PolicySubject `json:"subjects"`
}

// PolicySubject describes a user/group binding.
type PolicySubject struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// PolicyList contains a list of policies and pagination info.
type PolicyList struct {
	Items    []Policy
	Continue string
}

// PolicyClient provides read operations for Policy CRDs.
type PolicyClient interface {
	List(ctx context.Context, opts ListOptions) (*PolicyList, error)
	Get(ctx context.Context, name string) (*Policy, error)
}

type policyClient struct {
	dynamicClient dynamic.Interface
	logger        *slog.Logger
}

// List returns all policies matching the provided list options.
func (c *policyClient) List(ctx context.Context, opts ListOptions) (*PolicyList, error) {
	listOpts := buildListOptions(opts)

	unstructuredList, err := c.dynamicClient.Resource(policyGVR).List(ctx, listOpts)
	if err != nil {
		return nil, fmt.Errorf("failed to list policies: %w", err)
	}

	policies := make([]Policy, 0, len(unstructuredList.Items))
	for _, item := range unstructuredList.Items {
		policy, err := policyFromUnstructured(&item)
		if err != nil {
			c.logger.Warn("failed to convert policy", "name", item.GetName(), "error", err)
			continue
		}
		policies = append(policies, *policy)
	}

	return &PolicyList{
		Items:    policies,
		Continue: unstructuredList.GetContinue(),
	}, nil
}

// Get returns a single policy by name.
func (c *policyClient) Get(ctx context.Context, name string) (*Policy, error) {
	if name == "" {
		return nil, fmt.Errorf("policy name is required")
	}

	unstructuredPolicy, err := c.dynamicClient.Resource(policyGVR).Get(ctx, name, buildGetOptions())
	if err != nil {
		return nil, fmt.Errorf("failed to get policy %q: %w", name, err)
	}

	policy, err := policyFromUnstructured(unstructuredPolicy)
	if err != nil {
		return nil, fmt.Errorf("failed to convert policy %q: %w", name, err)
	}
	return policy, nil
}

func policyFromUnstructured(obj *unstructured.Unstructured) (*Policy, error) {
	if obj == nil {
		return nil, fmt.Errorf("unstructured policy is nil")
	}

	specMap, found, err := unstructured.NestedMap(obj.Object, "spec")
	if err != nil {
		return nil, fmt.Errorf("failed to access policy spec: %w", err)
	}
	if !found {
		return nil, fmt.Errorf("policy spec missing")
	}

	var spec PolicySpec
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(specMap, &spec); err != nil {
		return nil, fmt.Errorf("failed to convert policy spec: %w", err)
	}

	return &Policy{
		Name:      obj.GetName(),
		Spec:      spec,
		CreatedAt: obj.GetCreationTimestamp().Time,
	}, nil
}

func buildListOptions(opts ListOptions) metav1.ListOptions {
	return metav1.ListOptions{
		LabelSelector: opts.LabelSelector,
		Limit:         opts.Limit,
		Continue:      opts.Continue,
	}
}

func buildGetOptions() metav1.GetOptions {
	return metav1.GetOptions{}
}
