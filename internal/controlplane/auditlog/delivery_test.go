package auditlog

import (
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
)

// Use one connection so the test only writes to session-local temporary tables.
func TestPostgresAuditDelivery(t *testing.T) {
	dsn := os.Getenv("SREPLANE_TEST_AUDIT_DSN")
	if dsn == "" {
		t.Skip("set SREPLANE_TEST_AUDIT_DSN to test against a migrated PostgreSQL database")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, "CREATE TEMP TABLE pending_audits (LIKE public.pending_audits INCLUDING ALL); CREATE TEMP TABLE audit_records (LIKE public.audit_records INCLUDING ALL); SET search_path=pg_temp"); err != nil {
		t.Fatal(err)
	}
	s := &Store{db: db}
	p := Pending{ID: uuid.NewString(), Machine: "machine", RequestID: "reused", Actor: "original", Action: "exec", Command: "printf", Args: []string{"hello"}}
	if err := s.BeginAudit(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkCanceled(ctx, p.ID, "operator"); err != nil {
		t.Fatal(err)
	}
	o := Outcome{ID: p.ID, Machine: "other", RequestID: p.RequestID, Action: p.Action, Result: "canceled_graceful", Start: time.Now(), End: time.Now()}
	if err := s.CompleteAudit(ctx, o); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("wrong machine accepted: %v", err)
	}
	o.Machine = p.Machine
	for range 2 {
		if err := s.CompleteAudit(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	o.RequestID = "unrelated"
	if err := s.CompleteAudit(ctx, o); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("wrong operation acknowledged: %v", err)
	}
	row, err := s.Get(ctx, p.ID)
	if err != nil || row.Actor != p.Actor || row.RequestID != p.RequestID || row.CancellationActor != "operator" || row.OriginalActor != p.Actor || row.TimeToKillMs == nil || row.Command != p.Command {
		t.Fatalf("unexpected record %+v, %v", row, err)
	}
	var pending, completed int
	if err := db.QueryRowContext(ctx, "SELECT (SELECT COUNT(*) FROM pending_audits),(SELECT COUNT(*) FROM audit_records)").Scan(&pending, &completed); err != nil || pending != 0 || completed != 1 {
		t.Fatalf("pending %d, completed %d, err %v", pending, completed, err)
	}
}
