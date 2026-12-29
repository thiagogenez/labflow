-- +goose Up
-- The reconciler follows each pending order to an end (D51). reconcile_at is
-- when its payment is next read, reconciliations counts the reads so far and
-- sets the wait before the next, and checkout_traceparent is the trace
-- context of the checkout that created the order, so the event of an order
-- settled later continues that trace (D61). The default gives every pending
-- order a due time, also those an earlier binary inserts during a rollout or
-- after a rollback; now() is not volatile, so adding the column rewrites
-- nothing. The earlier binary ignores these columns, so a release is rolled
-- back by running it.
ALTER TABLE orders
    ADD COLUMN reconcile_at         timestamptz NOT NULL DEFAULT now() + interval '15 seconds',
    ADD COLUMN reconciliations      integer     NOT NULL DEFAULT 0,
    ADD COLUMN checkout_traceparent text;

-- +goose Down
ALTER TABLE orders
    DROP COLUMN checkout_traceparent,
    DROP COLUMN reconciliations,
    DROP COLUMN reconcile_at;
