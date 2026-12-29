-- +goose Up
-- A provider can charge an order after confirming that its payment was
-- cancelled; payment-api refunds that charge, and order-api records the
-- refund on the order it failed (D50, D51): the amount and when payment-api
-- learnt of it. Both are NULL for an order without such a refund and set
-- together by the one statement that records it. Nullable columns without a
-- default rewrite nothing, and the earlier binary, which names its columns,
-- ignores them, so a release is rolled back by running it.
ALTER TABLE orders
    ADD COLUMN late_charge_refund_amount bigint,
    ADD COLUMN late_charge_refunded_at   timestamptz;

-- +goose Down
ALTER TABLE orders
    DROP COLUMN late_charge_refunded_at,
    DROP COLUMN late_charge_refund_amount;
