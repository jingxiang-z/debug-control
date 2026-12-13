package auditlog

import (
	"testing"
	"time"
)

func TestUnconfiguredStoreRejectsWrites(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name  string
		store *Store
	}{
		{"nil", nil},
		{"uninitialized", &Store{}},
	} {
		t.Run(tc.name+"/exec", func(t *testing.T) {
			err := tc.store.RecordExec(t.Context(), ExecRecord{
				Actor: "alice", Machine: "node", PolicyRevision: "v1", Result: "ok",
				Command: "ps", RequestID: "exec-1", StartTime: now, EndTime: now, RecordedAt: now,
			})
			if err == nil {
				t.Fatal("expected an error writing to an unconfigured store")
			}
		})
		t.Run(tc.name+"/log", func(t *testing.T) {
			err := tc.store.RecordLog(t.Context(), LogRecord{
				Actor: "alice", Machine: "node", PolicyRevision: "v1", Result: "ok",
				Source: "journal:app", RequestID: "log-1", StartTime: now, EndTime: now, RecordedAt: now,
			})
			if err == nil {
				t.Fatal("expected an error writing to an unconfigured store")
			}
		})
	}
}
