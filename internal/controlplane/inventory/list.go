// Package inventory implements the machine listing semantics shared by REST and gRPC.
package inventory

import (
	"context"
	"strings"

	srev1 "github.com/jingxiang-z/sreplane/api/v1"
	"github.com/jingxiang-z/sreplane/internal/controlplane/k8sclient"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// List applies the free-text filter to one Kubernetes page. Even an empty
// filtered page may carry a continuation token.
func List(ctx context.Context, client k8sclient.MachineClient, selector, token string, size uint32, query string) (*srev1.MachineList, error) {
	if size == 0 {
		size = 50
	}
	page, err := client.List(ctx, metav1.ListOptions{LabelSelector: selector, Continue: token, Limit: int64(min(size, 1000))})
	if err != nil || query == "" {
		return page, err
	}
	query = strings.ToLower(query)
	var matches []srev1.Machine
	for _, m := range page.Items {
		if strings.Contains(strings.ToLower(m.Name), query) {
			matches = append(matches, m)
			continue
		}
		for _, value := range m.Labels {
			if strings.Contains(strings.ToLower(value), query) {
				matches = append(matches, m)
				break
			}
		}
	}
	page.Items = matches
	return page, nil
}
