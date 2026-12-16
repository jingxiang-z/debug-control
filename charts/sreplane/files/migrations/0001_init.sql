-- Initial schema for SRE Plane audit records
-- This table is designed to be append-only with immutability enforced
-- at both application and database layers.

CREATE TABLE audit_records (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  actor VARCHAR(255) NOT NULL,
  machine VARCHAR(255) NOT NULL,
  action VARCHAR(50) NOT NULL,      -- 'exec' or 'logs'
  command VARCHAR(255),              -- for exec
  args TEXT[],                       -- for exec
  source VARCHAR(512),               -- for logs
  result VARCHAR(50) NOT NULL,       -- 'ok', 'timeout', 'canceled_graceful', 'canceled_forced', 'denied', etc.
  exit_code INTEGER,                 -- for exec only
  bytes_transferred BIGINT,
  start_ts TIMESTAMP NOT NULL,
  end_ts TIMESTAMP NOT NULL,
  recorded_ts TIMESTAMP NOT NULL DEFAULT NOW(),
  request_id VARCHAR(255) NOT NULL,
  
  -- Cancellation tracking
  cancellation_actor VARCHAR(255),   -- who issued the cancel (NULL if not canceled)
  original_actor VARCHAR(255),       -- who started the request (for canceled operations)
  time_to_kill_ms INTEGER,           -- milliseconds from cancel to termination
  
  -- Prevent modifications
  CONSTRAINT no_updates CHECK (recorded_ts = recorded_ts)
);

-- Only the backend supplies identity and request metadata. A dispatch UUID
-- survives operation ID reuse and becomes the immutable audit record's ID.
CREATE TABLE pending_audits (
  id UUID PRIMARY KEY,
  machine VARCHAR(255) NOT NULL,
  request_id VARCHAR(255) NOT NULL,
  actor VARCHAR(255) NOT NULL,
  action VARCHAR(50) NOT NULL,
  command VARCHAR(255),
  args TEXT[],
  source VARCHAR(512),
  cancellation_actor VARCHAR(255),
  canceled_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for common query patterns
CREATE INDEX idx_audit_actor ON audit_records(actor, recorded_ts DESC);
CREATE INDEX idx_audit_machine ON audit_records(machine, recorded_ts DESC);
CREATE INDEX idx_audit_recorded ON audit_records(recorded_ts DESC);
CREATE INDEX idx_audit_request ON audit_records(request_id);
CREATE INDEX idx_audit_action ON audit_records(action, recorded_ts DESC);

-- Trigger to prevent updates/deletes
CREATE OR REPLACE FUNCTION prevent_audit_modification()
RETURNS TRIGGER AS $$
BEGIN
  RAISE EXCEPTION 'Audit records are immutable';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER audit_no_update
  BEFORE UPDATE ON audit_records
  FOR EACH ROW EXECUTE FUNCTION prevent_audit_modification();

CREATE TRIGGER audit_no_delete
  BEFORE DELETE ON audit_records
  FOR EACH ROW EXECUTE FUNCTION prevent_audit_modification();

-- Comments for documentation
COMMENT ON TABLE audit_records IS 'Immutable audit trail for all SRE Plane operations';
COMMENT ON COLUMN audit_records.actor IS 'User or service account that initiated the request';
COMMENT ON COLUMN audit_records.machine IS 'Target machine where the operation was executed';
COMMENT ON COLUMN audit_records.action IS 'Type of operation: exec or logs';
COMMENT ON COLUMN audit_records.result IS 'Outcome: ok, timeout, canceled_graceful, canceled_forced, denied, cap_hit';
COMMENT ON COLUMN audit_records.cancellation_actor IS 'User who canceled the request (NULL if not canceled)';
COMMENT ON COLUMN audit_records.original_actor IS 'User who originally started the request';
COMMENT ON COLUMN audit_records.time_to_kill_ms IS 'Milliseconds from cancel request to process termination';
