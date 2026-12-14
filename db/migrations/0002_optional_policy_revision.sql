-- Preserve historical revisions while allowing new RBAC-authorized records.
ALTER TABLE audit_records ALTER COLUMN policy_rev DROP NOT NULL;
