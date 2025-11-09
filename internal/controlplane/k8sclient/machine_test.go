package k8sclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
)

func TestUpdateStatusCreatesMachineWhenMissing(t *testing.T) {
	t.Parallel()

	dyn := newFakeDynamicClient()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	client := &machineClient{
		dynamicClient: dyn,
		logger:        logger,
	}

	ctx := context.Background()
	status := MachineStatus{Phase: "Healthy"}

	if err := client.UpdateStatus(ctx, "machine-1", status); err != nil {
		t.Fatalf("UpdateStatus returned error: %v", err)
	}

	obj, err := dyn.Resource(machineGVR).Get(ctx, "machine-1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to fetch machine: %v", err)
	}

	phase, found, err := unstructured.NestedString(obj.Object, "status", "phase")
	if err != nil {
		t.Fatalf("failed to read phase: %v", err)
	}
	if !found {
		t.Fatalf("phase not set on status")
	}
	if phase != "Healthy" {
		t.Fatalf("expected phase Healthy, got %s", phase)
	}
}

// newFakeDynamicClient returns a minimal dynamic.Interface implementation for tests.
func newFakeDynamicClient() dynamic.Interface {
	return &fakeDynamicClient{
		store: make(map[string]*unstructured.Unstructured),
	}
}

type fakeDynamicClient struct {
	store map[string]*unstructured.Unstructured
	mu    sync.Mutex
}

func (f *fakeDynamicClient) Resource(schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return &fakeResourceClient{client: f}
}

type fakeResourceClient struct {
	client    *fakeDynamicClient
	namespace string
}

func (f *fakeResourceClient) Namespace(ns string) dynamic.ResourceInterface {
	return &fakeResourceClient{
		client:    f.client,
		namespace: ns,
	}
}

func (f *fakeResourceClient) Create(ctx context.Context, obj *unstructured.Unstructured, opts metav1.CreateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	name := obj.GetName()
	if name == "" {
		return nil, errors.New("name required")
	}

	f.client.mu.Lock()
	defer f.client.mu.Unlock()

	if _, exists := f.client.store[name]; exists {
		return nil, apierrors.NewAlreadyExists(machineGVR.GroupResource(), name)
	}

	f.client.store[name] = obj.DeepCopy()
	return f.client.store[name].DeepCopy(), nil
}

func (f *fakeResourceClient) Update(ctx context.Context, obj *unstructured.Unstructured, opts metav1.UpdateOptions, subresources ...string) (*unstructured.Unstructured, error) {
	return nil, fmt.Errorf("not implemented")
}

func (f *fakeResourceClient) UpdateStatus(ctx context.Context, obj *unstructured.Unstructured, opts metav1.UpdateOptions) (*unstructured.Unstructured, error) {
	name := obj.GetName()
	f.client.mu.Lock()
	defer f.client.mu.Unlock()

	existing, ok := f.client.store[name]
	if !ok {
		return nil, apierrors.NewNotFound(machineGVR.GroupResource(), name)
	}

	status, _, err := unstructured.NestedMap(obj.Object, "status")
	if err != nil {
		return nil, err
	}

	if err := unstructured.SetNestedMap(existing.Object, status, "status"); err != nil {
		return nil, err
	}

	return existing.DeepCopy(), nil
}

func (f *fakeResourceClient) Delete(ctx context.Context, name string, opts metav1.DeleteOptions, subresources ...string) error {
	return fmt.Errorf("not implemented")
}

func (f *fakeResourceClient) DeleteCollection(ctx context.Context, opts metav1.DeleteOptions, listOpts metav1.ListOptions) error {
	return fmt.Errorf("not implemented")
}

func (f *fakeResourceClient) Get(ctx context.Context, name string, opts metav1.GetOptions, subresources ...string) (*unstructured.Unstructured, error) {
	f.client.mu.Lock()
	defer f.client.mu.Unlock()

	obj, ok := f.client.store[name]
	if !ok {
		return nil, apierrors.NewNotFound(machineGVR.GroupResource(), name)
	}

	return obj.DeepCopy(), nil
}

func (f *fakeResourceClient) List(ctx context.Context, opts metav1.ListOptions) (*unstructured.UnstructuredList, error) {
	return nil, fmt.Errorf("not implemented")
}

func (f *fakeResourceClient) Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	return nil, fmt.Errorf("not implemented")
}

func (f *fakeResourceClient) Patch(ctx context.Context, name string, pt types.PatchType, data []byte, opts metav1.PatchOptions, subresources ...string) (*unstructured.Unstructured, error) {
	return nil, fmt.Errorf("not implemented")
}

func (f *fakeResourceClient) Apply(ctx context.Context, name string, obj *unstructured.Unstructured, opts metav1.ApplyOptions, subresources ...string) (*unstructured.Unstructured, error) {
	return nil, fmt.Errorf("not implemented")
}

func (f *fakeResourceClient) ApplyStatus(ctx context.Context, name string, obj *unstructured.Unstructured, opts metav1.ApplyOptions) (*unstructured.Unstructured, error) {
	return nil, fmt.Errorf("not implemented")
}
