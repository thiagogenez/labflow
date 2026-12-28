-- +goose NO TRANSACTION
-- +goose Up
-- Validating a constraint and building an index concurrently let payments be
-- written meanwhile, and neither can run in the transaction that changed the
-- table. The index is dropped first, to replace one left invalid by an
-- interrupted build, which goose then runs again.
ALTER TABLE payments VALIDATE CONSTRAINT payments_status_check;
ALTER TABLE payments VALIDATE CONSTRAINT payments_details_check;
DROP INDEX CONCURRENTLY IF EXISTS payments_late_check;
CREATE INDEX CONCURRENTLY payments_late_check ON payments (late_check_at) WHERE late_check_at IS NOT NULL;

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS payments_late_check;
