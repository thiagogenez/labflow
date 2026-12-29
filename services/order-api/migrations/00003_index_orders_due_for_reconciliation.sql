-- +goose NO TRANSACTION
-- +goose Up
-- Built concurrently, so orders are written meanwhile, which cannot run in
-- the transaction that changed the table. The index is dropped first, to
-- replace one left invalid by an interrupted build, which goose then runs
-- again.
DROP INDEX CONCURRENTLY IF EXISTS orders_reconcile_due;
CREATE INDEX CONCURRENTLY orders_reconcile_due ON orders (reconcile_at) WHERE status = 'pending_payment';

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS orders_reconcile_due;
