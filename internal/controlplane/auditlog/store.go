package auditlog

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/lib/pq"
)

// Config defines how to connect to the audit database.
type Config struct {
	DSN             string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
}

// Store persists audit records to PostgreSQL.
type Store struct {
	db *sql.DB
}

// ExecRecord captures the fields needed to persist an exec audit entry.
type ExecRecord struct {
	Actor            string
	Machine          string
	Command          string
	Args             []string
	PolicyRevision   string
	Result           string
	ExitCode         int32
	BytesTransferred int64
	StartTime        time.Time
	EndTime          time.Time
	RecordedAt       time.Time
	RequestID        string
	// Optional cancellation metadata
	CancellationActor string
	OriginalActor     string
	TimeToKillMs      int
}

// LogRecord captures the fields needed to persist a log audit entry.
type LogRecord struct {
	Actor             string
	Machine           string
	Source            string
	PolicyRevision    string
	Result            string
	BytesTransferred  int64
	StartTime         time.Time
	EndTime           time.Time
	RecordedAt        time.Time
	RequestID         string
	CancellationActor string
	OriginalActor     string
	TimeToKillMs      int
}

// NewPostgresStore opens a PostgreSQL-backed audit store.
func NewPostgresStore(ctx context.Context, cfg Config) (*Store, error) {
	if cfg.DSN == "" {
		return nil, fmt.Errorf("audit DSN is required")
	}

	db, err := sql.Open("postgres", cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}

	if cfg.MaxOpenConns > 0 {
		db.SetMaxOpenConns(cfg.MaxOpenConns)
	}
	if cfg.MaxIdleConns > 0 {
		db.SetMaxIdleConns(cfg.MaxIdleConns)
	}
	if cfg.ConnMaxLifetime > 0 {
		db.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	}

	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	return &Store{db: db}, nil
}

// Close releases database resources.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// RecordExec inserts an exec audit row.
func (s *Store) RecordExec(ctx context.Context, rec ExecRecord) error {
	if err := s.validateCommon(rec.Actor, rec.Machine, rec.PolicyRevision, rec.Result, rec.StartTime, rec.EndTime, rec.RecordedAt, rec.RequestID); err != nil {
		return err
	}

	_, err := s.db.ExecContext(ctx, insertAuditSQL,
		rec.Actor,
		rec.Machine,
		"exec",
		sqlNullString(rec.Command),
		pq.Array(rec.Args),
		sqlNullString(""),
		rec.PolicyRevision,
		rec.Result,
		sql.NullInt32{Int32: rec.ExitCode, Valid: true},
		rec.BytesTransferred,
		rec.StartTime,
		rec.EndTime,
		rec.RecordedAt,
		rec.RequestID,
		sqlNullString(rec.CancellationActor),
		sqlNullString(rec.OriginalActor),
		nullInt32FromInt(rec.TimeToKillMs),
	)
	return err
}

// RecordLog inserts a log audit row.
func (s *Store) RecordLog(ctx context.Context, rec LogRecord) error {
	if err := s.validateCommon(rec.Actor, rec.Machine, rec.PolicyRevision, rec.Result, rec.StartTime, rec.EndTime, rec.RecordedAt, rec.RequestID); err != nil {
		return err
	}

	_, err := s.db.ExecContext(ctx, insertAuditSQL,
		rec.Actor,
		rec.Machine,
		"logs",
		sqlNullString(""),
		pq.Array([]string(nil)),
		sqlNullString(rec.Source),
		rec.PolicyRevision,
		rec.Result,
		sql.NullInt32{},
		rec.BytesTransferred,
		rec.StartTime,
		rec.EndTime,
		rec.RecordedAt,
		rec.RequestID,
		sqlNullString(rec.CancellationActor),
		sqlNullString(rec.OriginalActor),
		nullInt32FromInt(rec.TimeToKillMs),
	)
	return err
}

func (s *Store) validateCommon(actor, machine, policyRev, result string, start, end, recorded time.Time, requestID string) error {
	if actor == "" || machine == "" || policyRev == "" || result == "" || requestID == "" {
		return fmt.Errorf("missing required audit fields")
	}
	if start.IsZero() {
		return fmt.Errorf("start time required")
	}
	if end.IsZero() {
		return fmt.Errorf("end time required")
	}
	if recorded.IsZero() {
		return fmt.Errorf("recorded time required")
	}
	return nil
}

const insertAuditSQL = `
INSERT INTO audit_records (
  actor,
  machine,
  action,
  command,
  args,
  source,
  policy_rev,
  result,
  exit_code,
  bytes_transferred,
  start_ts,
  end_ts,
  recorded_ts,
  request_id,
  cancellation_actor,
  original_actor,
  time_to_kill_ms
) VALUES (
  $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17
)`

func sqlNullString(val string) sql.NullString {
	if val == "" {
		return sql.NullString{}
	}
	return sql.NullString{String: val, Valid: true}
}

func nullInt32FromInt(val int) sql.NullInt32 {
	if val == 0 {
		return sql.NullInt32{}
	}
	return sql.NullInt32{Int32: int32(val), Valid: true}
}
