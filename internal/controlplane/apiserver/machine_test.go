package apiserver

import (
	"testing"
	"time"

	srev1 "github.com/jingxiang-z/sreplane/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestMachineToProto(t *testing.T) {
	m := srev1.Machine{ObjectMeta: metav1.ObjectMeta{Name: "node", Labels: map[string]string{"env": "prod"}}}
	if got := machineToProto(&m); got.LastSeen != nil {
		t.Fatalf("missing heartbeat rendered as %v", got.LastSeen)
	}
	heartbeat := metav1.NewTime(time.Unix(1700000000, 0))
	m.Status = srev1.MachineStatus{LastHeartbeat: &heartbeat, Phase: "Healthy", Uptime: 123, AgentVersion: "1.0"}
	got := machinesToProto([]srev1.Machine{m})[0]
	if got.Name != "node" || got.Labels["env"] != "prod" || got.Status != "Healthy" ||
		got.UptimeS != 123 || got.AgentVersion != "1.0" || !got.LastSeen.AsTime().Equal(heartbeat.Time) {
		t.Fatalf("unexpected inventory: %v", got)
	}
}
