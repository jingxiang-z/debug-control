package agentserver

import (
	"math"
	"testing"
	"time"

	agentv1 "github.com/jingxiang-z/sreplane/pkg/proto/agent/v1"
)

func TestNewPendingMachineStatus(t *testing.T) {
	status := newPendingMachineStatus()

	if status.Phase != "Pending" {
		t.Fatalf("expected phase Pending, got %q", status.Phase)
	}
	if !status.LastHeartbeat.IsZero() {
		t.Fatalf("expected zero LastHeartbeat, got %v", status.LastHeartbeat)
	}
}

func TestNewOfflineMachineStatusCopiesFields(t *testing.T) {
	lastHeartbeat := time.Now().Add(-1 * time.Minute)
	lastStatus := &agentv1.Status{
		AgentVersion: "1.2.3",
		UptimeS:      90,
		AuditQ:       5,
	}

	status := newOfflineMachineStatus(lastStatus, lastHeartbeat)

	if status.Phase != "Offline" {
		t.Fatalf("expected phase Offline, got %q", status.Phase)
	}
	if status.LastHeartbeat == nil || !status.LastHeartbeat.Time.Equal(lastHeartbeat) {
		t.Fatalf("expected LastHeartbeat %v, got %v", lastHeartbeat, status.LastHeartbeat)
	}
	if status.AgentVersion != lastStatus.AgentVersion {
		t.Fatalf("expected AgentVersion %q, got %q", lastStatus.AgentVersion, status.AgentVersion)
	}
	if uint32(status.Uptime) != lastStatus.UptimeS {
		t.Fatalf("expected Uptime %d, got %d", lastStatus.UptimeS, status.Uptime)
	}
	if uint32(status.AuditQueueDepth) != lastStatus.AuditQ {
		t.Fatalf("expected AuditQueueDepth %d, got %d", lastStatus.AuditQ, status.AuditQueueDepth)
	}
}

func TestNewOfflineMachineStatusGeneratesHeartbeatWhenMissing(t *testing.T) {
	status := newOfflineMachineStatus(nil, time.Time{})

	if status.LastHeartbeat.IsZero() {
		t.Fatalf("expected LastHeartbeat to be populated")
	}
}

func TestMachineStatusBoundsUnsignedCounters(t *testing.T) {
	msg := &agentv1.Status{UptimeS: math.MaxUint32, AuditQ: math.MaxUint32}
	status := machineStatus(msg, "Healthy", time.Now())
	if status.Uptime != math.MaxInt32 || status.AuditQueueDepth != math.MaxInt32 {
		t.Fatalf("overflowed status: %+v", status)
	}
}
