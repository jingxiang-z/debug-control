package auditlog

import (
	"context"
	"database/sql"
	"time"

	"github.com/lib/pq"
)

// Pending holds backend-verified metadata for exactly one dispatch.
type Pending struct {
	ID, Machine, RequestID, Actor, Action, Command, Source string
	Args                                                   []string
}

// Outcome contains only result metadata, never output or a caller identity.
type Outcome struct {
	ID, Machine, RequestID, Action, Result string
	ExitCode                               *int32
	Bytes                                  int64
	Start, End                             time.Time
}

func (s *Store) BeginAudit(ctx context.Context, p Pending) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO pending_audits
 (id,machine,request_id,actor,action,command,args,source)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`, p.ID, p.Machine, p.RequestID, p.Actor, p.Action, sqlNullString(p.Command), pq.Array(p.Args), sqlNullString(p.Source))
	return err
}

// DiscardAudit removes metadata only when dispatch itself failed.
func (s *Store) DiscardAudit(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM pending_audits WHERE id=$1", id)
	return err
}

func (s *Store) MarkCanceled(ctx context.Context, id, actor string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE pending_audits SET cancellation_actor=$2,canceled_at=NOW() WHERE id=$1 AND canceled_at IS NULL`, id, actor)
	return err
}

// CompleteAudit moves a matching pending row to the immutable table atomically.
// A retry racing a commit sees the committed row on the next SQL statement.
func (s *Store) CompleteAudit(ctx context.Context, o Outcome) error {
	res, err := s.db.ExecContext(ctx, `WITH pending AS (
 DELETE FROM pending_audits WHERE id=$1 AND machine=$2 AND request_id=$3 AND action=$4 RETURNING *
 )
 INSERT INTO audit_records (id,actor,machine,action,command,args,source,result,exit_code,
 bytes_transferred,start_ts,end_ts,request_id,cancellation_actor,original_actor,time_to_kill_ms)
 SELECT id,actor,machine,action,command,args,source,$5,$6,$7,$8,$9::timestamptz,request_id,cancellation_actor,
 CASE WHEN cancellation_actor IS NOT NULL THEN actor END,
 CASE WHEN canceled_at IS NOT NULL THEN
 LEAST(2147483647,GREATEST(0,EXTRACT(EPOCH FROM ($9::timestamptz-canceled_at))*1000))::integer END
 FROM pending`, o.ID, o.Machine, o.RequestID, o.Action, o.Result, o.ExitCode, o.Bytes, o.Start, o.End)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil || n == 1 {
		return err
	}
	var exists bool
	err = s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM audit_records WHERE id=$1 AND machine=$2 AND request_id=$3 AND action=$4)`, o.ID, o.Machine, o.RequestID, o.Action).Scan(&exists)
	if err != nil {
		return err
	}
	if !exists {
		return sql.ErrNoRows
	}
	return nil
}
