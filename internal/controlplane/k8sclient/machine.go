package k8sclient

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

var (
	// machineGVR is the GroupVersionResource for Machine CRD
	machineGVR = schema.GroupVersionResource{
		Group:    "debugcontrol.io",
		Version:  "v1",
		Resource: "machines",
	}
)

// MachineClient provides operations on Machine CRDs.
type MachineClient interface {
	List(ctx context.Context, opts ListOptions) (*MachineList, error)
	Get(ctx context.Context, name string) (*Machine, error)
	Create(ctx context.Context, machine *Machine) (*Machine, error)
	UpdateStatus(ctx context.Context, name string, status MachineStatus) error
}

// ListOptions contains filtering options for listing machines.
type ListOptions struct {
	// LabelSelector filters machines by labels (e.g., "env=prod,region=us-west")
	LabelSelector string

	// Limit is the maximum number of results to return
	Limit int64

	// Continue is the pagination token from a previous response
	Continue string
}

// Machine represents a Machine CRD instance.
type Machine struct {
	Name      string
	Labels    map[string]string
	Spec      MachineSpec
	Status    MachineStatus
	CreatedAt time.Time
}

// MachineSpec defines the desired state of a Machine.
type MachineSpec struct {
	// PolicyRef references the Policy CR for this machine
	PolicyRef string

	// BootstrapTokenRef references the bootstrap token used for registration
	BootstrapTokenRef string
}

// MachineStatus defines the observed state of a Machine.
type MachineStatus struct {
	// Phase is the current lifecycle state
	Phase string

	// LastHeartbeat is when the agent last sent a heartbeat
	LastHeartbeat time.Time

	// AgentVersion is the installed agent version
	AgentVersion string

	// Uptime is the agent uptime in seconds
	Uptime uint32

	// AuditQueueDepth is the number of queued audit records
	AuditQueueDepth uint32

	// Conditions contains detailed status conditions
	Conditions []Condition
}

// Condition represents a status condition.
type Condition struct {
	Type               string
	Status             string
	LastTransitionTime time.Time
	Reason             string
	Message            string
}

// MachineList contains a list of machines and pagination info.
type MachineList struct {
	Items    []Machine
	Continue string
}

// machineClient implements MachineClient using dynamic client.
type machineClient struct {
	dynamicClient dynamic.Interface
	logger        *slog.Logger
}

// List returns machines matching the given options.
func (c *machineClient) List(ctx context.Context, opts ListOptions) (*MachineList, error) {
	listOpts := metav1.ListOptions{
		Limit:    opts.Limit,
		Continue: opts.Continue,
	}

	// Parse label selector if provided
	if opts.LabelSelector != "" {
		selector, err := labels.Parse(opts.LabelSelector)
		if err != nil {
			return nil, fmt.Errorf("invalid label selector %q: %w", opts.LabelSelector, err)
		}
		listOpts.LabelSelector = selector.String()
	}

	unstructuredList, err := c.dynamicClient.Resource(machineGVR).List(ctx, listOpts)
	if err != nil {
		return nil, fmt.Errorf("failed to list machines: %w", err)
	}

	machines := make([]Machine, 0, len(unstructuredList.Items))
	for _, item := range unstructuredList.Items {
		machine, err := fromUnstructured(&item)
		if err != nil {
			c.logger.Warn("failed to convert machine", "name", item.GetName(), "error", err)
			continue
		}
		machines = append(machines, *machine)
	}

	return &MachineList{
		Items:    machines,
		Continue: unstructuredList.GetContinue(),
	}, nil
}

// Get returns a single machine by name.
func (c *machineClient) Get(ctx context.Context, name string) (*Machine, error) {
	if name == "" {
		return nil, fmt.Errorf("machine name is required")
	}

	unstructuredMachine, err := c.dynamicClient.Resource(machineGVR).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to get machine %q: %w", name, err)
	}

	machine, err := fromUnstructured(unstructuredMachine)
	if err != nil {
		return nil, fmt.Errorf("failed to convert machine %q: %w", name, err)
	}

	return machine, nil
}

// Create creates a new machine.
func (c *machineClient) Create(ctx context.Context, machine *Machine) (*Machine, error) {
	if machine.Name == "" {
		return nil, fmt.Errorf("machine name is required")
	}

	unstructuredMachine := toUnstructured(machine)

	created, err := c.dynamicClient.Resource(machineGVR).Create(ctx, unstructuredMachine, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to create machine %q: %w", machine.Name, err)
	}

	result, err := fromUnstructured(created)
	if err != nil {
		return nil, fmt.Errorf("failed to convert created machine %q: %w", machine.Name, err)
	}

	return result, nil
}

// UpdateStatus updates the status subresource of a machine.
func (c *machineClient) UpdateStatus(ctx context.Context, name string, status MachineStatus) error {
	if name == "" {
		return fmt.Errorf("machine name is required")
	}

	unstructuredMachine, err := c.getOrCreateMachine(ctx, name)
	if err != nil {
		return err
	}

	// Update status field
	statusMap := statusToMap(status)
	if err := unstructured.SetNestedMap(unstructuredMachine.Object, statusMap, "status"); err != nil {
		return fmt.Errorf("failed to set status: %w", err)
	}

	// Update status subresource
	_, err = c.dynamicClient.Resource(machineGVR).UpdateStatus(ctx, unstructuredMachine, metav1.UpdateOptions{})
	if err != nil {
		return fmt.Errorf("failed to update machine %q status: %w", name, err)
	}

	c.logger.Debug("updated machine status", "name", name, "phase", status.Phase)
	return nil
}

// getOrCreateMachine fetches the Machine or creates a placeholder if it does not exist.
func (c *machineClient) getOrCreateMachine(ctx context.Context, name string) (*unstructured.Unstructured, error) {
	resource := c.dynamicClient.Resource(machineGVR)

	unstructuredMachine, err := resource.Get(ctx, name, metav1.GetOptions{})
	if err == nil {
		return unstructuredMachine, nil
	}

	if !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("failed to get machine %q: %w", name, err)
	}

	c.logger.Info("machine missing in k8s, creating placeholder", "name", name)

	placeholder := &Machine{Name: name}
	if _, createErr := c.Create(ctx, placeholder); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
		return nil, fmt.Errorf("failed to create machine %q: %w", name, createErr)
	}

	unstructuredMachine, err = resource.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to get machine %q after create: %w", name, err)
	}

	return unstructuredMachine, nil
}
