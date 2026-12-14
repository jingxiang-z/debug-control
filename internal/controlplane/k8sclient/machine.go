package k8sclient

import (
	"context"
	"fmt"

	srev1 "github.com/jingxiang-z/sreplane/api/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/client-go/gentype"
	"k8s.io/client-go/rest"
)

// MachineClient provides inventory reads and heartbeat status updates.
type MachineClient interface {
	List(context.Context, metav1.ListOptions) (*srev1.MachineList, error)
	Get(context.Context, string) (*srev1.Machine, error)
	UpdateStatus(context.Context, string, srev1.MachineStatus) error
}

type machineClient struct {
	machines *gentype.ClientWithList[*srev1.Machine, *srev1.MachineList]
}

func newMachineClient(config *rest.Config) (*machineClient, error) {
	scheme := runtime.NewScheme()
	if err := srev1.AddToScheme(scheme); err != nil {
		return nil, err
	}

	cfg := rest.CopyConfig(config)
	cfg.APIPath = "/apis"
	cfg.GroupVersion = &srev1.GroupVersion
	cfg.NegotiatedSerializer = serializer.NewCodecFactory(scheme).WithoutConversion()
	client, err := rest.RESTClientFor(cfg)
	if err != nil {
		return nil, err
	}

	return &machineClient{machines: gentype.NewClientWithList(
		"machines", client, runtime.NewParameterCodec(scheme), "",
		func() *srev1.Machine { return &srev1.Machine{} },
		func() *srev1.MachineList { return &srev1.MachineList{} },
	)}, nil
}

func (c *machineClient) List(ctx context.Context, opts metav1.ListOptions) (*srev1.MachineList, error) {
	if _, err := labels.Parse(opts.LabelSelector); err != nil {
		return nil, fmt.Errorf("invalid label selector %q: %w", opts.LabelSelector, err)
	}
	return c.machines.List(ctx, opts)
}

func (c *machineClient) Get(ctx context.Context, name string) (*srev1.Machine, error) {
	if name == "" {
		return nil, fmt.Errorf("machine name is required")
	}
	return c.machines.Get(ctx, name, metav1.GetOptions{})
}

// UpdateStatus creates the inventory entry on first contact and writes only
// through the status subresource, using the server's resource version.
func (c *machineClient) UpdateStatus(ctx context.Context, name string, status srev1.MachineStatus) error {
	machine, err := c.Get(ctx, name)
	if apierrors.IsNotFound(err) {
		machine, err = c.machines.Create(ctx, &srev1.Machine{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			// Another server registered the same machine between GET and POST.
			machine, err = c.Get(ctx, name)
		}
	}
	if err != nil {
		return fmt.Errorf("get or create machine %q: %w", name, err)
	}
	machine.Status = status
	_, err = c.machines.UpdateStatus(ctx, machine, metav1.UpdateOptions{})
	if err != nil {
		return fmt.Errorf("update machine %q status: %w", name, err)
	}
	return nil
}
