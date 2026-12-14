package k8sclient

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	srev1 "github.com/jingxiang-z/sreplane/api/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

const machinesPath = "/apis/sreplane.io/v1/machines"

func testMachines(t *testing.T, handler http.HandlerFunc) MachineClient {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		handler(w, r)
	}))
	t.Cleanup(server.Close)
	client, err := newMachineClient(&rest.Config{Host: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestListMachines(t *testing.T) {
	client := testMachines(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method != "GET" || r.URL.Path != machinesPath ||
			q.Get("labelSelector") != "env=prod" || q.Get("limit") != "10" || q.Get("continue") != "page+1" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		w.Write([]byte(`{"apiVersion":"sreplane.io/v1","kind":"MachineList","metadata":{"continue":"page2"},"items":[
 {"metadata":{"name":"node","labels":{"env":"prod"}},"spec":{"bootstrapTokenRef":"token"},
 "status":{"phase":"Healthy","lastHeartbeat":"2025-10-23T10:00:00Z","agentVersion":"1.0","uptime":123,"auditQueueDepth":4,
 "conditions":[{"type":"Ready","status":"True","lastTransitionTime":"2025-10-23T09:00:00Z"}]}}]}`))
	})
	list, err := client.List(t.Context(), metav1.ListOptions{LabelSelector: "env=prod", Continue: "page+1", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if list.Continue != "page2" || len(list.Items) != 1 {
		t.Fatalf("unexpected list: %+v", list)
	}
	m := list.Items[0]
	if m.Name != "node" || m.Labels["env"] != "prod" || m.Spec.BootstrapTokenRef != "token" ||
		m.Status.Phase != "Healthy" || m.Status.LastHeartbeat.IsZero() || m.Status.Uptime != 123 || m.Status.AuditQueueDepth != 4 ||
		len(m.Status.Conditions) != 1 || m.Status.Conditions[0].LastTransitionTime.IsZero() {
		t.Fatalf("unexpected machine: %+v", m)
	}
	if _, err := client.List(t.Context(), metav1.ListOptions{LabelSelector: "env in ("}); err == nil {
		t.Fatal("accepted invalid selector")
	}
}

func TestUpdateMachineStatus(t *testing.T) {
	for _, tc := range []struct {
		name           string
		missing, raced bool
	}{
		{"existing", false, false},
		{"first heartbeat", true, false},
		{"concurrent registration", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			heartbeat := metav1.NewTime(time.Unix(1700000000, 0))
			status := srev1.MachineStatus{
				Phase:           "Healthy",
				LastHeartbeat:   &heartbeat,
				Uptime:          123,
				AuditQueueDepth: 4,
				Conditions:      []srev1.MachineCondition{{Type: "Ready", Status: "True"}},
			}
			var calls []string
			client := testMachines(t, func(w http.ResponseWriter, r *http.Request) {
				calls = append(calls, r.Method)
				switch r.Method + " " + r.URL.Path {
				case "GET " + machinesPath + "/node":
					if tc.missing && len(calls) == 1 {
						w.WriteHeader(http.StatusNotFound)
						w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`))
						return
					}
				case "POST " + machinesPath:
					var m srev1.Machine
					if err := json.NewDecoder(r.Body).Decode(&m); err != nil ||
						m.Name != "node" || m.Kind != "Machine" || m.APIVersion != "sreplane.io/v1" || m.Status.Phase != "" {
						t.Errorf("invalid registration: %+v, %v", m, err)
					}
					if tc.raced {
						w.WriteHeader(http.StatusConflict)
						w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"AlreadyExists","code":409}`))
						return
					}
					w.WriteHeader(http.StatusCreated)
				case "PUT " + machinesPath + "/node/status":
					var m srev1.Machine
					if err := json.NewDecoder(r.Body).Decode(&m); err != nil ||
						m.ResourceVersion != "42" || m.Spec.BootstrapTokenRef != "token" ||
						!equality.Semantic.DeepEqual(m.Status, status) {
						t.Errorf("invalid status update: %+v, %v", m, err)
					}
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
				}
				w.Write([]byte(`{"kind":"Machine","apiVersion":"sreplane.io/v1","metadata":{"name":"node","resourceVersion":"42"},"spec":{"bootstrapTokenRef":"token"}}`))
			})
			if err := client.UpdateStatus(t.Context(), "node", status); err != nil {
				t.Fatal(err)
			}
			want := []string{"GET", "PUT"}
			if tc.missing {
				want = []string{"GET", "POST", "PUT"}
			}
			if tc.raced {
				want = []string{"GET", "POST", "GET", "PUT"}
			}
			if !slices.Equal(calls, want) {
				t.Fatalf("calls %v, want %v", calls, want)
			}
		})
	}
}

func TestUpdateStatusPropagatesReadErrors(t *testing.T) {
	client := testMachines(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Errorf("unexpected %s", r.Method)
		}
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403}`))
	})
	if err := client.UpdateStatus(t.Context(), "node", srev1.MachineStatus{}); !apierrors.IsForbidden(err) {
		t.Fatalf("expected forbidden, got %v", err)
	}
}
