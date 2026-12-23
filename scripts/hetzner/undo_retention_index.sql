-- Run outside a transaction before undo_retention.sql. Never block writer DML.
CREATE INDEX CONCURRENTLY IF NOT EXISTS undo_retirement_maturity
 ON shadow_v2.completions(completed_at) INCLUDE(sequence,undo_end);
